package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitReader reads RabbitMQ exchanges beside the pipeline's own consumers,
// from now on. RabbitMQ hands a message only to queues, so the tap binds a
// queue of its own to each exchange it watches: exclusive to its connection,
// deleted when it goes, and named hopwake.tap.<host>.<pid>.<n>, so its rights
// can stay on queues named hopwake.*: configure, write and read there, and
// read on the watched exchanges, nothing else.
//
// The tap's queue holds at most queueMax messages; past that the broker drops
// the oldest of them (x-overflow drop-head), which affects only the tap: never
// reject-publish, which could refuse the pipeline's own publishers.
type rabbitReader struct {
	url      string
	sources  []rabbitSource
	queueMax int
	// observe hands on one message: exchange, body, its headers, its routing
	// key, how long since it was published (when the publisher stamped it).
	observe func(exchange string, body []byte, header func(string) string, key []byte, delay time.Duration)
	up      *atomic.Bool
}

type rabbitSource struct {
	exchange, binding string
}

// run keeps a session open, reconnecting after a pause when it drops.
func (r *rabbitReader) run(ctx context.Context) {
	for ctx.Err() == nil {
		err := r.session(ctx)
		r.up.Store(false)
		if ctx.Err() != nil {
			return
		}
		log.Printf("rabbitmq: %v; connecting again", err)
		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
		}
	}
}

func (r *rabbitReader) session(ctx context.Context) error {
	conn, err := amqp.DialConfig(r.url, amqp.Config{Properties: amqp.Table{"connection_name": "hopwake-tap"}})
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := ch.Qos(1000, 0, false); err != nil {
		return err
	}
	host, _ := os.Hostname()
	var names []string
	for i, s := range r.sources {
		name := fmt.Sprintf("hopwake.tap.%s.%d.%d", host, os.Getpid(), i)
		q, err := ch.QueueDeclare(name, false, true, true, false,
			amqp.Table{"x-max-length": int32(r.queueMax), "x-overflow": "drop-head"})
		if err != nil {
			return fmt.Errorf("declaring its queue %s: %w; check the tap's configure right on hopwake.*", name, err)
		}
		if err := ch.QueueBind(q.Name, s.binding, s.exchange, false, nil); err != nil {
			return fmt.Errorf("binding to exchange %s with %q: %w; check the tap's read right on it", s.exchange, s.binding, err)
		}
		d, err := ch.Consume(q.Name, "", true, true, false, false, nil)
		if err != nil {
			return err
		}
		names = append(names, s.exchange+" ("+s.binding+")")
		go func(exchange string, d <-chan amqp.Delivery) {
			for m := range d {
				r.handle(exchange, m)
			}
		}(s.exchange, d)
	}
	r.up.Store(true)
	log.Printf("rabbitmq: watching %s through queues of its own", strings.Join(names, ", "))
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	select {
	case <-ctx.Done():
		return nil
	case e := <-closed:
		if e == nil {
			return fmt.Errorf("connection closed")
		}
		return e
	}
}

func (r *rabbitReader) handle(exchange string, m amqp.Delivery) {
	var delay time.Duration
	if !m.Timestamp.IsZero() {
		delay = time.Since(m.Timestamp)
	}
	header := func(name string) string {
		if v, ok := m.Headers[name]; ok {
			return headerText(v)
		}
		return ""
	}
	r.observe(exchange, m.Body, header, []byte(m.RoutingKey), delay)
}

// headerText renders an AMQP header value as text.
func headerText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}
