package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestPublish(t *testing.T) {
	url := os.Getenv("TEST_AMQP_URL")
	if url == "" {
		t.Skip("TEST_AMQP_URL is not set")
	}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("test-mcp-%d", time.Now().UnixNano())
	bound, unbound := name+"-bound", name+"-unbound"
	for _, exchange := range []string{bound, unbound} {
		if err := ch.ExchangeDeclare(exchange, "topic", false, false, false, false, nil); err != nil {
			t.Fatal(err)
		}
		defer ch.ExchangeDelete(exchange, false, false)
	}
	q, err := ch.QueueDeclare(name, false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ch.QueueDelete(q.Name, false, false, false)
	if err := ch.QueueBind(q.Name, "whatsapp", bound, false, nil); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if err := newPublisher(url, bound)(ctx, []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	d, ok, err := ch.Get(q.Name, true)
	if err != nil || !ok || string(d.Body) != `{"a":1}` || d.DeliveryMode != amqp.Persistent || d.ContentType != "application/json" {
		t.Fatalf("got %q mode %d %v %v", d.Body, d.DeliveryMode, ok, err)
	}
	// certainly not queued: an error that is not errUnknown
	notQueued := func(why string, err error) {
		t.Helper()
		if err == nil || errors.Is(err, errUnknown) {
			t.Errorf("%s: %v", why, err)
		}
	}
	notQueued("no queue is bound", newPublisher(url, unbound)(ctx, []byte(`{}`)))
	notQueued("no such exchange", newPublisher(url, name+"-missing")(ctx, []byte(`{}`)))
	// an internal exchange takes nothing from a client: the broker answers 403, as for a user who may not write
	if err := ch.ExchangeDeclare(name+"-internal", "topic", false, false, true, false, nil); err != nil {
		t.Fatal(err)
	}
	defer ch.ExchangeDelete(name+"-internal", false, false)
	notQueued("access refused", newPublisher(url, name+"-internal")(ctx, []byte(`{}`)))
	// a full queue that refuses more makes the broker nack
	full, err := ch.QueueDeclare(name+"-full", false, true, true, false, amqp.Table{"x-max-length": 0, "x-overflow": "reject-publish"})
	if err != nil {
		t.Fatal(err)
	}
	defer ch.QueueDelete(full.Name, false, false, false)
	if err := ch.QueueBind(full.Name, "whatsapp", unbound, false, nil); err != nil {
		t.Fatal(err)
	}
	notQueued("nack", newPublisher(url, unbound)(ctx, []byte(`{}`)))

	// the broker takes the message, and its confirm never arrives
	for what, cut := range map[string]bool{"the confirm is late": false, "the connection is lost": true} {
		limited, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := newPublisher(deafProxy(t, url, cut), bound)(limited, []byte(marker))
		cancel()
		if !errors.Is(err, errUnknown) {
			t.Errorf("%s: %v", what, err)
		}
		time.Sleep(200 * time.Millisecond)
		if d, ok, err := ch.Get(q.Name, true); err != nil || !ok || string(d.Body) != marker {
			t.Errorf("%s: the message did not reach the queue (%v %v)", what, ok, err)
		}
	}
	// it was not declared on the way
	probe, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := probe.ExchangeDeclarePassive(name+"-missing", "topic", false, false, false, false, nil); err == nil {
		t.Error("the publisher declared the exchange")
	}
}

// A broker that takes the connection and never answers must not hold the call.
func TestPublishEndsAtTheLimit(t *testing.T) {
	silent := listen(t)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	began := time.Now()
	if err := newPublisher("amqp://x:x@"+silent, "x")(ctx, nil); err == nil || time.Since(began) > 3*time.Second {
		t.Fatalf("%v after %s", err, time.Since(began))
	}
}

// listen is an address where the system takes a connection and nothing ever answers.
func listen(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l.Addr().String()
}

const marker = "LOSE-THE-CONFIRM"

// deafProxy stands in front of the broker and passes nothing back once the marker has gone to it; with cut it then
// closes the client's side.
func deafProxy(t *testing.T, url string, cut bool) string {
	uri, err := amqp.ParseURI(url)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		client, err := l.Accept()
		if err != nil {
			return
		}
		broker, err := net.Dial("tcp", net.JoinHostPort(uri.Host, fmt.Sprint(uri.Port)))
		if err != nil {
			client.Close()
			return
		}
		var deaf atomic.Bool
		go func() {
			buf := make([]byte, 64<<10)
			for {
				n, err := broker.Read(buf)
				if err != nil {
					return
				}
				if !deaf.Load() {
					client.Write(buf[:n])
				}
			}
		}()
		defer broker.Close()
		defer client.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := client.Read(buf)
			if err != nil {
				return
			}
			if bytes.Contains(buf[:n], []byte(marker)) {
				deaf.Store(true)
				broker.Write(buf[:n])
				if cut {
					time.Sleep(200 * time.Millisecond) // the broker reads it before either side goes
					client.Close()
					time.Sleep(200 * time.Millisecond)
					return
				}
				continue
			}
			if _, err := broker.Write(buf[:n]); err != nil {
				return
			}
		}
	}()
	return fmt.Sprintf("amqp://%s:%s@%s/", uri.Username, uri.Password, l.Addr())
}
