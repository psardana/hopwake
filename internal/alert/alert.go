// Package alert sends Hopwake's alerts: a group of devices whose
// readings stopped, or recovered, to a generic webhook, a Slack or Teams
// incoming webhook, or by e-mail. Judging and grouping happen in the journey
// service; this package only formats and delivers.
package alert

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/psardana/hopwake/internal/journey"
)

// Group is one alert: the devices of one project whose readings on one
// channel stopped at the same place, or recovered from it.
type Group struct {
	Event    string    `json:"event"`             // "stopped" or "resolved"
	Project  string    `json:"project"`           // the tenant
	Channel  string    `json:"channel,omitempty"` // the route the readings follow
	State    string    `json:"state"`             // "stopped" or "silent"
	StopsAt  string    `json:"stops_at,omitempty"`
	Service  string    `json:"service,omitempty"` // the service after the last hop reached
	Reason   string    `json:"reason,omitempty"`  // a schema break or a rejection, when known
	Devices  []string  `json:"devices"`
	Since    time.Time `json:"since"`
	URL      string    `json:"url,omitempty"` // the device page, or the fleet for several
	Gateways []string  `json:"gateways,omitempty"`
	// Group is set when the devices are most of one group that fails
	// together, such as a plant: its name:value and how many devices it has.
	Group     string `json:"group,omitempty"`
	GroupSize int    `json:"group_size,omitempty"`
}

// listed is how many devices a message names before "and N more".
const listed = 20

// Title is the group in one line.
func (g Group) Title() string {
	if g.State == "blind" {
		// About Hopwake itself: a hop its tap is not fully watching.
		if g.Event == "resolved" {
			return fmt.Sprintf("%s: Hopwake is watching %s again", g.Project, g.StopsAt)
		}
		return fmt.Sprintf("%s: Hopwake is not fully watching %s", g.Project, g.StopsAt)
	}
	n := len(g.Devices)
	who := g.Devices[0]
	if n > 1 {
		who = fmt.Sprintf("%d devices", n)
	}
	if g.Group != "" {
		// One group failing together: say the group first.
		name, value, _ := strings.Cut(g.Group, ":")
		of := fmt.Sprintf("%d devices", n)
		if g.GroupSize > 0 {
			of = fmt.Sprintf("%d of its %d devices", n, g.GroupSize)
		}
		who = fmt.Sprintf("%s %s, %s,", name, value, of)
		n = 2 // plural verbs
	}
	where := ""
	switch {
	case g.Service != "":
		where = " at " + g.Service
	case g.StopsAt != "":
		where = " after " + g.StopsAt
	}
	channel := ""
	if g.Channel != "" && g.Channel != "all" {
		channel = " (" + g.Channel + ")"
	}
	verb := map[string]string{"stopped": "stop", "silent": "are silent", "wrong": "send wrong values"}[g.State]
	if n == 1 {
		verb = map[string]string{"stopped": "stops", "silent": "is silent", "wrong": "sends wrong values"}[g.State]
	}
	if g.State == "silent" {
		where = ""
	}
	if g.Event == "resolved" {
		if g.State == "wrong" {
			return fmt.Sprintf("%s: %s values right again%s", g.Project, who, channel)
		}
		if n == 1 {
			return fmt.Sprintf("%s: %s is back%s", g.Project, who, channel)
		}
		return fmt.Sprintf("%s: %s are back%s", g.Project, who, channel)
	}
	return fmt.Sprintf("%s: %s %s%s%s", g.Project, who, verb, where, channel)
}

// Text is the group in a few plain lines, for Slack, Teams and e-mail.
func (g Group) Text() string {
	var b strings.Builder
	b.WriteString(g.Title())
	b.WriteString("\n")
	if g.State == "blind" {
		if g.Event == "stopped" {
			b.WriteString("The tap is not fully watching this hop: " + g.Reason + ". Until it is, stops there are reported as waiting for the tap, not blamed on the pipeline. Since " + g.Since.UTC().Format("2006-01-02 15:04 UTC") + ".\n")
		}
		if g.URL != "" {
			b.WriteString(g.URL + "\n")
		}
		return b.String()
	}
	if g.Event == "stopped" {
		switch {
		case g.State == "silent":
			b.WriteString("No readings at any hop.")
		case g.State == "wrong":
			b.WriteString("Readings arrive, but at " + g.StopsAt + " their values break what the mapping there says.")
		case g.StopsAt != "":
			b.WriteString("Readings reach " + g.StopsAt + " and go no further.")
		}
		if g.Reason != "" {
			b.WriteString(" " + g.Reason + ".")
		}
		b.WriteString(" Since " + g.Since.UTC().Format("2006-01-02 15:04 UTC") + ".\n")
	}
	ds := g.Devices
	more := 0
	if len(ds) > listed {
		ds, more = ds[:listed], len(ds)-listed
	}
	b.WriteString("Devices: " + strings.Join(ds, ", "))
	if more > 0 {
		b.WriteString(fmt.Sprintf(" and %d more", more))
	}
	b.WriteString("\n")
	if g.URL != "" {
		b.WriteString(g.URL + "\n")
	}
	return b.String()
}

// Sender delivers groups to one place.
type Sender interface {
	Name() string
	Send(ctx context.Context, g Group) error
}

// Senders builds a sender per channel; getenv reads the secrets the
// channels name.
func Senders(chs []journey.AlertChannel, getenv func(string) string) ([]Sender, error) {
	var out []Sender
	for _, ch := range chs {
		switch ch.Kind {
		case "webhook", "slack", "teams":
			u := getenv(ch.URLEnv)
			if u == "" {
				return nil, fmt.Errorf("%s: %s is empty", ch.Kind, ch.URLEnv)
			}
			if pu, err := url.Parse(u); err != nil || (pu.Scheme != "https" && pu.Scheme != "http") || pu.Host == "" {
				return nil, fmt.Errorf("%s: %s holds no http(s) URL", ch.Kind, ch.URLEnv)
			}
			out = append(out, &hook{kind: ch.Kind, url: u, client: &http.Client{Timeout: 10 * time.Second}})
		case "email":
			raw := getenv(ch.SMTPEnv)
			if raw == "" {
				return nil, fmt.Errorf("email: %s is empty", ch.SMTPEnv)
			}
			m, err := newMailer(raw, ch.From, ch.To)
			if err != nil {
				return nil, fmt.Errorf("email: %s: %w", ch.SMTPEnv, err)
			}
			out = append(out, m)
		default:
			return nil, fmt.Errorf("unknown alert channel %q", ch.Kind)
		}
	}
	return out, nil
}

// Deliver sends g to every sender, each tried three times (2, 4 and 8
// seconds apart); failures are logged, never returned, so judging goes on.
func Deliver(ctx context.Context, senders []Sender, g Group) (sent int) {
	for _, s := range senders {
		var err error
		for attempt, wait := 0, 2*time.Second; attempt < 4; attempt, wait = attempt+1, wait*2 {
			if err = s.Send(ctx, g); err == nil {
				sent++
				break
			}
			if attempt == 3 || ctx.Err() != nil {
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
		}
		if err != nil {
			log.Printf("alert %q to %s: %v", g.Title(), s.Name(), err)
		}
	}
	return sent
}

// hook posts to a webhook: the group as JSON (webhook), a Slack message
// (slack) or an Adaptive Card for a Teams workflow (teams).
type hook struct {
	kind   string
	url    string
	client *http.Client
}

func (h *hook) Name() string { return h.kind }

func (h *hook) Send(ctx context.Context, g Group) error {
	var body any
	switch h.kind {
	case "webhook":
		body = g
	case "slack":
		body = slackMessage(g)
	case "teams":
		body = teamsMessage(g)
	}
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hopwake-alerts")
	resp, err := h.client.Do(req)
	if err != nil {
		// The URL holds the secret: never in a log line.
		var ue *url.Error
		if errors.As(err, &ue) {
			return fmt.Errorf("post: %v", ue.Err)
		}
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("answered %s", resp.Status)
	}
	return nil
}

// slackMessage is a Slack incoming-webhook message: the text, with the
// title in bold and the link as a link.
func slackMessage(g Group) map[string]any {
	lines := strings.Split(strings.TrimRight(g.Text(), "\n"), "\n")
	lines[0] = "*" + lines[0] + "*"
	if g.URL != "" && lines[len(lines)-1] == g.URL {
		lines[len(lines)-1] = "<" + g.URL + "|Open in Hopwake>"
	}
	return map[string]any{"text": strings.Join(lines, "\n")}
}

// teamsMessage is a message for a Teams workflow webhook ("When a Teams
// webhook request is received"): one Adaptive Card.
func teamsMessage(g Group) map[string]any {
	lines := strings.Split(strings.TrimRight(g.Text(), "\n"), "\n")
	body := []any{map[string]any{"type": "TextBlock", "text": lines[0], "weight": "Bolder", "size": "Medium", "wrap": true}}
	for _, l := range lines[1:] {
		if l == g.URL {
			continue
		}
		body = append(body, map[string]any{"type": "TextBlock", "text": l, "wrap": true})
	}
	card := map[string]any{"type": "AdaptiveCard", "$schema": "http://adaptivecards.io/schemas/adaptive-card.json", "version": "1.4", "body": body}
	if g.URL != "" {
		card["actions"] = []any{map[string]any{"type": "Action.OpenUrl", "title": "Open in Hopwake", "url": g.URL}}
	}
	return map[string]any{"type": "message", "attachments": []any{map[string]any{
		"contentType": "application/vnd.microsoft.card.adaptive", "content": card}}}
}

// mailer sends plain-text mail over SMTP, with STARTTLS when the server
// offers it (and always, when it is not on this machine).
type mailer struct {
	host, port string
	auth       smtp.Auth
	from       string
	to         []string
	dial       func(addr string) (net.Conn, error)
}

func newMailer(raw, from string, to []string) (*mailer, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "smtp" || u.Hostname() == "" {
		return nil, errors.New("want smtp://user:password@host:port")
	}
	port := u.Port()
	if port == "" {
		port = "587"
	}
	if _, err := strconv.Atoi(port); err != nil {
		return nil, errors.New("bad port")
	}
	m := &mailer{host: u.Hostname(), port: port, from: from, to: to,
		dial: func(addr string) (net.Conn, error) { return net.DialTimeout("tcp", addr, 10*time.Second) }}
	if u.User != nil {
		pw, _ := u.User.Password()
		m.auth = smtp.PlainAuth("", u.User.Username(), pw, m.host)
	}
	return m, nil
}

func (m *mailer) Name() string { return "email" }

func (m *mailer) Send(ctx context.Context, g Group) error {
	conn, err := m.dial(net.JoinHostPort(m.host, m.port))
	if err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(d)
	} else {
		_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	}
	c, err := smtp.NewClient(conn, m.host)
	if err != nil {
		conn.Close()
		return err
	}
	defer c.Close()
	local := m.host == "localhost" || m.host == "127.0.0.1"
	if ok, _ := c.Extension("STARTTLS"); ok {
		if err := c.StartTLS(&tls.Config{ServerName: m.host, MinVersion: tls.VersionTLS12}); err != nil {
			return err
		}
	} else if !local {
		return errors.New("the server offers no STARTTLS; refusing to send in clear text")
	}
	if m.auth != nil {
		if err := c.Auth(m.auth); err != nil {
			return err
		}
	}
	if err := c.Mail(m.from); err != nil {
		return err
	}
	for _, t := range m.to {
		if err := c.Rcpt(t); err != nil {
			return err
		}
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	msg := "From: " + m.from + "\r\nTo: " + strings.Join(m.to, ", ") + "\r\nSubject: Hopwake: " + g.Title() +
		"\r\nDate: " + time.Now().UTC().Format(time.RFC1123Z) + "\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n" +
		strings.ReplaceAll(g.Text(), "\n", "\r\n")
	if _, err := w.Write([]byte(msg)); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}
