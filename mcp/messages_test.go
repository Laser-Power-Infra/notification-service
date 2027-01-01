package main

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// store gives a reader on the throwaway Postgres and a way to put rows in it. Every message id starts with a tag of
// this run, and only those rows are read back and removed.
func store(t *testing.T) (readFunc, func(instance, chat, id, sender, text, sentAt string), func(ReadInput) []string) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	db, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	// the webhook service's table (webhook/src/store.rs)
	exec(`CREATE TABLE IF NOT EXISTS whatsapp_messages (
	  instance text NOT NULL, chat_id text NOT NULL, message_id text NOT NULL,
	  is_group boolean NOT NULL, from_me boolean NOT NULL,
	  sender text, sender_name text, type text, text text, file_name text,
	  sent_at timestamptz NOT NULL, saved_at timestamptz NOT NULL DEFAULT now(),
	  PRIMARY KEY (instance, chat_id, message_id)
	)`)
	exec(`CREATE INDEX IF NOT EXISTS whatsapp_messages_sent ON whatsapp_messages (instance, sent_at DESC)`)
	tag := fmt.Sprintf("t%d-", time.Now().UnixNano())
	t.Cleanup(func() {
		exec(`DELETE FROM whatsapp_messages WHERE starts_with(message_id, $1)`, tag)
		db.Close(ctx)
	})
	read := newReader(url, "", "")
	add := func(instance, chat, id, sender, text, sentAt string) {
		t.Helper()
		exec(`INSERT INTO whatsapp_messages (instance, chat_id, message_id, is_group, from_me, sender, text, sent_at)
		      VALUES ($1, $2, $3, $4, false, NULLIF($5, ''), NULLIF($6, ''), $7::timestamptz)`,
			instance, chat, tag+id, strings.HasSuffix(chat, "@g.us"), sender, text, sentAt)
	}
	ids := func(in ReadInput) []string {
		t.Helper()
		messages, err := read(ctx, in)
		if err != nil {
			t.Fatalf("%+v: %v", in, err)
		}
		got := []string{}
		for _, m := range messages {
			if id, ours := strings.CutPrefix(m.MessageID, tag); ours {
				got = append(got, id)
			}
		}
		return got
	}
	return read, add, ids
}

func TestReadOnlyMDAI(t *testing.T) {
	read, add, ids := store(t)
	chat := "919000000102@s.whatsapp.net"
	add("MD Sir AI", chat, "old", chat, "first", "2027-01-01T04:30:00Z")
	add("hr", chat, "hr", chat, "not ours", "2027-01-01T05:00:00Z")
	add("MD Sir AI", chat, "new", "", "", "2027-01-01T06:00:00Z")
	if got := ids(ReadInput{Chat: "919000000102"}); !slices.Equal(got, []string{"new", "old"}) {
		t.Fatalf("got %v", got)
	}
	// empty columns are read, and the time is India's
	messages, err := read(context.Background(), ReadInput{Chat: chat, Limit: 1})
	if err != nil || len(messages) != 1 || messages[0].SentAt != "2027-01-01T11:30:00+05:30" || messages[0].Sender != "" || messages[0].Text != "" {
		t.Fatalf("%+v %v", messages, err)
	}
}

func TestReadFilters(t *testing.T) {
	read, add, ids := store(t)
	phone, group, lid := "919000000101@s.whatsapp.net", "120363000000000101@g.us", "919000000101@lid"
	add("MD Sir AI", phone, "paid", phone, `50% paid`, "2026-12-31T23:59:00+05:30")
	add("MD Sir AI", group, "group", phone, `500 paid, a_b c\d`, "2027-01-01T00:00:00+05:30")
	add("MD Sir AI", group, "other", "919000000103@s.whatsapp.net", `axb`, "2027-01-01T23:59:59+05:30")
	add("MD Sir AI", lid, "lid", lid, "", "2027-01-02T00:00:00+05:30")
	for _, c := range []struct {
		in   ReadInput
		want []string
	}{
		{ReadInput{Chat: "919000000101"}, []string{"paid"}},
		{ReadInput{Chat: "+91 90000 00101"}, []string{"paid"}},
		{ReadInput{Chat: "9000000101"}, []string{"paid"}},
		{ReadInput{Chat: group}, []string{"other", "group"}},
		{ReadInput{Chat: lid}, []string{"lid"}},
		{ReadInput{Sender: "+91 90000 00101"}, []string{"group", "paid"}},
		{ReadInput{Text: "50%"}, []string{"paid"}},
		{ReadInput{Text: "A_B"}, []string{"group"}},
		{ReadInput{Text: `c\d`}, []string{"group"}},
		{ReadInput{From: "2027-01-01", To: "2027-01-01"}, []string{"other", "group"}},
		{ReadInput{To: "2026-12-31"}, []string{"paid"}},
		{ReadInput{From: "2027-01-01T18:29:59Z"}, []string{"lid", "other"}},
		{ReadInput{Chat: group, Sender: "919000000103", Text: "x", From: "2027-01-01"}, []string{"other"}},
		{ReadInput{Text: "'; DROP TABLE whatsapp_messages; --"}, []string{}},
	} {
		if got := ids(c.in); !slices.Equal(got, c.want) {
			t.Errorf("%+v: got %v, want %v", c.in, got, c.want)
		}
	}
	for _, in := range []ReadInput{{Chat: "Puja"}, {Sender: "%"}, {From: "yesterday"}, {To: "soon"}} {
		if _, err := read(context.Background(), in); err == nil || public(err, "database") != err {
			t.Errorf("%+v: %v is not a bad input", in, err)
		}
	}
	for i := range 201 {
		add("MD Sir AI", "919000000104@s.whatsapp.net", fmt.Sprint("many", i), "", "", "2027-01-01T00:00:00Z")
	}
	for limit, want := range map[int]int{0: 50, -1: 50, 7: 7, 1000: 200} {
		if got := ids(ReadInput{Chat: "919000000104", Limit: limit}); len(got) != want {
			t.Errorf("limit %d: %d messages, want %d", limit, len(got), want)
		}
	}
}
