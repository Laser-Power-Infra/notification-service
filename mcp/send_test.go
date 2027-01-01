package main

import (
	"context"
	"fmt"
	"net"
	"os"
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
	if err := newPublisher(url, unbound)(ctx, []byte(`{}`)); err == nil {
		t.Error("no queue is bound, and it was queued")
	}
	if err := newPublisher(url, name+"-missing")(ctx, []byte(`{}`)); err == nil {
		t.Error("there is no such exchange, and it was queued")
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
