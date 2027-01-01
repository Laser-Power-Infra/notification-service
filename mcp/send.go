package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	amqp "github.com/rabbitmq/amqp091-go"
)

// The one number this service sends from: not a tool input and not a setting.
const sender = "md_sir_ai"

var recipient = regexp.MustCompile(`^(\+?[0-9]{8,15}|[0-9]+@g\.us)$`)

// SendInput is what send_message takes.
type SendInput struct {
	To   string `json:"to" jsonschema:"phone number with country code, digits only (a leading + is fine), or a group id ending @g.us"`
	Text string `json:"text" jsonschema:"the message"`
}

type sendOutput struct {
	ID     string `json:"id"`
	Status string `json:"status"`
}

// send publishes the text as the envelope notifier/envelope.py reads.
func send(ctx context.Context, publish publishFunc, in SendInput) (sendOutput, error) {
	if !recipient.MatchString(in.To) {
		return sendOutput{}, badInput("to must be a phone number with country code (8 to 15 digits) or a group id like 1203...@g.us")
	}
	if strings.TrimSpace(in.Text) == "" || utf8.RuneCountInString(in.Text) > 65536 {
		return sendOutput{}, badInput("text must not be blank and at most 65536 characters")
	}
	id := uuid4()
	body, err := json.Marshal(map[string]any{
		"id": id, "version": 1, "notification_platform": "whatsapp", "type": "whatsapp_text", "sender": sender,
		"recipient": map[string]string{"to": in.To}, "text": in.Text,
	})
	if err != nil {
		return sendOutput{}, err
	}
	if err := publish(ctx, body); err != nil {
		return sendOutput{}, err
	}
	return sendOutput{ID: id, Status: "queued"}, nil
}

// newPublisher publishes one body to the notifier's exchange, which it never declares, and returns nil only when the
// broker has confirmed it and put it in a queue. Each call has its own connection and 10 s in all.
func newPublisher(url, exchange string) publishFunc {
	return func(ctx context.Context, body []byte) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		conn, err := amqp.DialConfig(url, amqp.Config{Dial: func(network, address string) (net.Conn, error) {
			c, err := (&net.Dialer{}).DialContext(ctx, network, address)
			if err == nil {
				// amqp091 takes no context after the dial: closing the socket is what ends a wait
				context.AfterFunc(ctx, func() { c.Close() })
			}
			return c, err
		}})
		if err != nil {
			return err
		}
		defer conn.Close()
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		if err := ch.Confirm(false); err != nil {
			return err
		}
		returned := ch.NotifyReturn(make(chan amqp.Return, 1))
		// mandatory: a message that no queue takes comes back instead of being dropped
		confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, "whatsapp", true, false,
			amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent, Body: body})
		if err != nil {
			return err
		}
		ack, err := confirm.WaitContext(ctx)
		if err != nil {
			return err
		}
		if !ack {
			return errors.New("the broker refused the message")
		}
		select {
		case <-returned: // a return comes before its confirm
			return errors.New("no queue took the message")
		default:
			return nil
		}
	}
}

func uuid4() string {
	var b [16]byte
	rand.Read(b[:]) // never fails
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
