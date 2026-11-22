// Command ingestsvc is the ingest service of the HTTP and CoAP pipeline:
// devices post readings to it over HTTP (POST /v1/readings, with a bearer
// token) or over CoAP (POST /readings, up to 512 bytes), and it forwards each
// reading it accepts to the MQTT broker, on readings/<device>.
//
// It marks every reading with the Hopwake hook at hook:ingest.accepted:
// receive when it accepted it, drop with the reason when it refused it. The
// hook works beside the request, never in its way: a mark returns at once.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	coap "github.com/plgd-dev/go-coap/v3"
	"github.com/plgd-dev/go-coap/v3/message"
	"github.com/plgd-dev/go-coap/v3/message/codes"
	"github.com/plgd-dev/go-coap/v3/mux"

	"github.com/psardana/hopwake/pkg/hook"
)

// coapLimit is the largest CoAP payload the service takes.
const coapLimit = 512

type reading struct {
	Device string `json:"device"`
	Seq    uint64 `json:"seq"`
}

type service struct {
	ctx    context.Context
	broker mqtt.Client
	hk     *hook.Hook
}

func main() {
	broker := flag.String("broker", env("INGEST_BROKER", "tcp://mosquitto:1883"), "the MQTT broker readings go on to")
	httpAddr := flag.String("http", env("INGEST_HTTP", ":8080"), "HTTP address")
	coapAddr := flag.String("coap", env("INGEST_COAP", ":5683"), "CoAP address (UDP)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s := &service{ctx: ctx}
	if os.Getenv("HOPWAKE_OTLP_ENDPOINT") != "" {
		var err error
		if s.hk, err = hook.New(ctx, hook.Config{Hop: "hook:ingest.accepted", Service: "ingest"}); err != nil {
			log.Fatal(err)
		}
		defer s.hk.Close(context.Background())
	}
	s.broker = mqtt.NewClient(mqtt.NewClientOptions().AddBroker(*broker).SetClientID("ingest").
		SetAutoReconnect(true).SetConnectRetry(true))
	s.broker.Connect()

	http.HandleFunc("POST /v1/readings", s.httpReading)
	go func() { log.Fatal(http.ListenAndServe(*httpAddr, nil)) }()
	r := mux.NewRouter()
	if err := r.Handle("/readings", mux.HandlerFunc(s.coapReading)); err != nil {
		log.Fatal(err)
	}
	go func() { log.Fatal(coap.ListenAndServe("udp", *coapAddr, r)) }()
	log.Printf("ingest: HTTP on %s, CoAP on %s, forwarding to %s", *httpAddr, *coapAddr, *broker)
	<-ctx.Done()
}

// httpReading takes one reading over HTTP: 202 when accepted, 401 when the
// device's token is not this year's, 400 when it is not a reading.
func (s *service) httpReading(w http.ResponseWriter, req *http.Request) {
	body, err := io.ReadAll(io.LimitReader(req.Body, 64<<10))
	if err != nil {
		http.Error(w, "cannot read the body", http.StatusBadRequest)
		return
	}
	var r reading
	if json.Unmarshal(body, &r) != nil || r.Device == "" {
		http.Error(w, "not a reading", http.StatusBadRequest)
		return
	}
	token := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer ")
	if token != tokenFor(r.Device) {
		s.refused(r, "401: the device's token has expired")
		http.Error(w, "the token has expired", http.StatusUnauthorized)
		return
	}
	if err := s.forward(r, body); err != nil {
		http.Error(w, "try again", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

// coapReading takes one reading over CoAP: 2.04 Changed when accepted, 4.13
// when the payload is over the limit, 4.00 when it is not a reading.
func (s *service) coapReading(w mux.ResponseWriter, req *mux.Message) {
	if req.Code() != codes.POST {
		_ = w.SetResponse(codes.MethodNotAllowed, message.TextPlain, nil)
		return
	}
	body, err := req.ReadBody()
	var r reading
	if err != nil || json.Unmarshal(body, &r) != nil || r.Device == "" {
		_ = w.SetResponse(codes.BadRequest, message.TextPlain, bytes.NewReader([]byte("not a reading")))
		return
	}
	if len(body) > coapLimit {
		s.refused(r, fmt.Sprintf("4.13: a payload of %d bytes is over the %d-byte limit", len(body), coapLimit))
		_ = w.SetResponse(codes.RequestEntityTooLarge, message.TextPlain, nil)
		return
	}
	if err := s.forward(r, body); err != nil {
		_ = w.SetResponse(codes.ServiceUnavailable, message.TextPlain, nil)
		return
	}
	_ = w.SetResponse(codes.Changed, message.TextPlain, nil)
}

// forward hands an accepted reading on to the broker and marks it received.
func (s *service) forward(r reading, body []byte) error {
	t := s.broker.Publish("readings/"+r.Device, 1, false, body)
	if !t.WaitTimeout(5*time.Second) || t.Error() != nil {
		return errors.Join(errors.New("the broker did not take it"), t.Error())
	}
	if s.hk != nil {
		_ = s.hk.Mark(s.ctx, hook.Receive, r.Device, r.Seq, hook.WithPayload(body))
	}
	return nil
}

// refused marks a reading the service turned away, with why.
func (s *service) refused(r reading, why string) {
	if s.hk != nil {
		_ = s.hk.Mark(s.ctx, hook.Drop, r.Device, r.Seq, hook.WithReason(why))
	}
}

// tokenFor is the token a device is given this year, in this scenario.
func tokenFor(device string) string { return "token-" + device + "-2026" }

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
