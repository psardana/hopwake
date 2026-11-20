package alert

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

func sample(n int) Group {
	g := Group{Event: "stopped", Project: "energy-storage", Channel: "measurements", State: "stopped",
		StopsAt: "hook:lvc.stored", Service: "measurements-service", Since: time.Date(2026, 11, 20, 12, 41, 0, 0, time.UTC),
		URL: "https://hopwake.example.org/p/energy-storage/"}
	for i := 0; i < n; i++ {
		g.Devices = append(g.Devices, "EMS00000"+string(rune('a'+i%26))+string(rune('0'+i/26)))
	}
	return g
}

// receiver is a stand-in webhook endpoint that keeps what it was sent.
func receiver(t *testing.T, fail int) (*httptest.Server, func() [][]byte) {
	var mu sync.Mutex
	var got [][]byte
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls <= fail {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type %q", r.Header.Get("Content-Type"))
		}
		b, _ := io.ReadAll(r.Body)
		got = append(got, b)
	}))
	t.Cleanup(srv.Close)
	return srv, func() [][]byte { mu.Lock(); defer mu.Unlock(); return got }
}

func TestTitles(t *testing.T) {
	g := sample(1)
	if got := g.Title(); got != "energy-storage: EMS00000a0 stops at measurements-service (measurements)" {
		t.Errorf("one: %q", got)
	}
	g = sample(3)
	if got := g.Title(); got != "energy-storage: 3 devices stop at measurements-service (measurements)" {
		t.Errorf("three: %q", got)
	}
	g.Event = "resolved"
	if got := g.Title(); got != "energy-storage: 3 devices are back (measurements)" {
		t.Errorf("back: %q", got)
	}
	g = Group{Event: "stopped", Project: "azure", Channel: "all", State: "silent", Devices: []string{"dev-00007"}}
	if got := g.Title(); got != "azure: dev-00007 is silent" {
		t.Errorf("silent: %q", got)
	}
	long := sample(25).Text()
	if !strings.Contains(long, "and 5 more") || strings.Count(long, "EMS") != 20 {
		t.Errorf("long list: %s", long)
	}
}

func TestWebhookSendsTheGroupAsJSON(t *testing.T) {
	srv, got := receiver(t, 0)
	ss, err := Senders([]journey.AlertChannel{{Kind: "webhook", URLEnv: "HOOK"}}, func(string) string { return srv.URL })
	if err != nil {
		t.Fatal(err)
	}
	if n := Deliver(context.Background(), ss, sample(2)); n != 1 {
		t.Fatalf("sent %d", n)
	}
	var g Group
	if err := json.Unmarshal(got()[0], &g); err != nil {
		t.Fatal(err)
	}
	if g.Event != "stopped" || g.Project != "energy-storage" || len(g.Devices) != 2 || g.Service != "measurements-service" {
		t.Errorf("body: %+v", g)
	}
}

func TestSlackAndTeamsFormats(t *testing.T) {
	srv, got := receiver(t, 0)
	ss, err := Senders([]journey.AlertChannel{{Kind: "slack", URLEnv: "S"}, {Kind: "teams", URLEnv: "T"}}, func(string) string { return srv.URL })
	if err != nil {
		t.Fatal(err)
	}
	Deliver(context.Background(), ss, sample(1))
	var slack struct{ Text string }
	if err := json.Unmarshal(got()[0], &slack); err != nil || !strings.HasPrefix(slack.Text, "*energy-storage: EMS00000a0 stops") ||
		!strings.Contains(slack.Text, "|Open in Hopwake>") {
		t.Errorf("slack: %s", got()[0])
	}
	var teams struct {
		Type        string
		Attachments []struct {
			ContentType string
			Content     struct {
				Type    string
				Body    []struct{ Text string }
				Actions []struct{ URL string }
			}
		}
	}
	if err := json.Unmarshal(got()[1], &teams); err != nil || teams.Type != "message" || len(teams.Attachments) != 1 ||
		teams.Attachments[0].ContentType != "application/vnd.microsoft.card.adaptive" || teams.Attachments[0].Content.Type != "AdaptiveCard" ||
		!strings.HasPrefix(teams.Attachments[0].Content.Body[0].Text, "energy-storage: EMS00000a0") ||
		teams.Attachments[0].Content.Actions[0].URL == "" {
		t.Errorf("teams: %s", got()[1])
	}
}

func TestDeliverRetriesAndNeverLeaksTheURL(t *testing.T) {
	srv, got := receiver(t, 2)
	ss, _ := Senders([]journey.AlertChannel{{Kind: "webhook", URLEnv: "H"}}, func(string) string { return srv.URL })
	if n := Deliver(context.Background(), ss, sample(1)); n != 1 || len(got()) != 1 {
		t.Fatalf("after two failures: sent %d, received %d", n, len(got()))
	}
	secret := "http://127.0.0.1:1/hooks/SECRET-TOKEN"
	ss, _ = Senders([]journey.AlertChannel{{Kind: "webhook", URLEnv: "H"}}, func(string) string { return secret })
	if err := ss[0].Send(context.Background(), sample(1)); err == nil || strings.Contains(err.Error(), "SECRET-TOKEN") {
		t.Errorf("error %v", err)
	}
}

func TestSendersRefuseMissingSecrets(t *testing.T) {
	for _, ch := range []journey.AlertChannel{{Kind: "slack", URLEnv: "NOPE"}, {Kind: "email", To: []string{"a@example.org"}, From: "b@example.org", SMTPEnv: "NOPE"}} {
		if _, err := Senders([]journey.AlertChannel{ch}, func(string) string { return "" }); err == nil {
			t.Errorf("%s with an empty variable accepted", ch.Kind)
		}
	}
	if _, err := Senders([]journey.AlertChannel{{Kind: "webhook", URLEnv: "H"}}, func(string) string { return "ftp://x" }); err == nil {
		t.Error("an ftp URL accepted")
	}
}

// smtpStandIn is a minimal SMTP server on this machine: it takes one
// message, with AUTH PLAIN, and keeps it.
func smtpStandIn(t *testing.T) (addr string, mail func() string) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var mu sync.Mutex
	var data strings.Builder
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r, w := bufio.NewReader(c), bufio.NewWriter(c)
		say := func(s string) { w.WriteString(s + "\r\n"); w.Flush() }
		say("220 stand-in")
		inData := false
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimRight(line, "\r\n")
			if inData {
				if line == "." {
					inData = false
					say("250 queued")
					continue
				}
				mu.Lock()
				data.WriteString(line + "\n")
				mu.Unlock()
				continue
			}
			switch cmd := strings.ToUpper(strings.SplitN(line, " ", 2)[0]); cmd {
			case "EHLO", "HELO":
				say("250-stand-in")
				say("250 AUTH PLAIN")
			case "AUTH":
				say("235 ok")
			case "MAIL", "RCPT":
				say("250 ok")
			case "DATA":
				inData = true
				say("354 go on")
			case "QUIT":
				say("221 bye")
				return
			default:
				say("250 ok")
			}
		}
	}()
	return ln.Addr().String(), func() string { mu.Lock(); defer mu.Unlock(); return data.String() }
}

func TestEmailToAStandInServer(t *testing.T) {
	addr, mail := smtpStandIn(t)
	host, port, _ := net.SplitHostPort(addr)
	_ = host
	ss, err := Senders([]journey.AlertChannel{{Kind: "email", To: []string{"ops@example.org"}, From: "hopwake@example.org", SMTPEnv: "SMTP"}},
		func(string) string { return "smtp://alerts:pw@localhost:" + port })
	if err != nil {
		t.Fatal(err)
	}
	if err := ss[0].Send(context.Background(), sample(2)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	m := mail()
	for _, want := range []string{"Subject: Hopwake: energy-storage: 2 devices stop at measurements-service", "To: ops@example.org", "Devices: "} {
		if !strings.Contains(m, want) {
			t.Errorf("mail lacks %q:\n%s", want, m)
		}
	}
}

func TestEmailRefusesClearTextToAnotherHost(t *testing.T) {
	addr, _ := smtpStandIn(t)
	_, port, _ := net.SplitHostPort(addr)
	m, err := newMailer("smtp://u:p@mail.example.org:"+port, "a@example.org", []string{"b@example.org"})
	if err != nil {
		t.Fatal(err)
	}
	m.dial = func(string) (net.Conn, error) { return net.Dial("tcp", addr) } // the stand-in offers no STARTTLS
	if err := m.Send(context.Background(), sample(1)); err == nil || !strings.Contains(err.Error(), "STARTTLS") {
		t.Errorf("clear text to a remote server: %v", err)
	}
}
