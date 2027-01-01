package main

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The one instance whose messages are read: not a tool input and not a setting.
const instance = "MD Sir AI"

var india = time.FixedZone("IST", 5*60*60+30*60)

// ReadInput is what read_messages takes; everything may be left out.
type ReadInput struct {
	Chat   string `json:"chat,omitempty" jsonschema:"only this chat: a phone number with country code, or a group id ending @g.us"`
	Sender string `json:"sender,omitempty" jsonschema:"only messages written by this phone number"`
	Text   string `json:"text,omitempty" jsonschema:"only messages whose text contains this, in any case"`
	From   string `json:"from,omitempty" jsonschema:"sent at or after: YYYY-MM-DD or RFC 3339; India time when no offset is given"`
	To     string `json:"to,omitempty" jsonschema:"sent at or before, as from; a date takes in the whole day"`
	Limit  int    `json:"limit,omitempty" jsonschema:"how many at most: 50 when left out, never more than 200"`
}

// Message is a saved message; sent_at is in India time.
type Message struct {
	ChatID     string `json:"chat_id"`
	MessageID  string `json:"message_id"`
	IsGroup    bool   `json:"is_group"`
	FromMe     bool   `json:"from_me"`
	Sender     string `json:"sender,omitempty"`
	SenderName string `json:"sender_name,omitempty"`
	Type       string `json:"type,omitempty"`
	Text       string `json:"text,omitempty"`
	FileName   string `json:"file_name,omitempty"`
	SentAt     string `json:"sent_at"`
}

// parseTime reads from (end false) or to (end true).
func parseTime(s string, end bool) (time.Time, error) {
	if t, err := time.ParseInLocation(time.DateOnly, s, india); err == nil {
		if end {
			t = t.Add(24*time.Hour - time.Microsecond) // Postgres keeps microseconds
		}
		return t, nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	if t, err := time.ParseInLocation("2006-01-02T15:04:05", s, india); err == nil {
		return t, nil
	}
	return time.Time{}, badInput("from and to must be a date (YYYY-MM-DD) or an RFC 3339 time")
}

// Every filter is a parameter; an empty one lets everything through. The columns may be NULL.
const query = `
	SELECT chat_id, message_id, is_group, from_me, coalesce(sender, ''), coalesce(sender_name, ''),
	       coalesce(type, ''), coalesce(text, ''), coalesce(file_name, ''), sent_at
	FROM whatsapp_messages
	WHERE instance = $1
	  AND ($2 = '' OR chat_id LIKE $2)
	  AND ($3 = '' OR sender LIKE $3)
	  AND ($4 = '' OR text ILIKE $4)
	  AND ($5::timestamptz IS NULL OR sent_at >= $5)
	  AND ($6::timestamptz IS NULL OR sent_at <= $6)
	ORDER BY sent_at DESC, saved_at DESC
	LIMIT $7`

// like makes LIKE take s as the characters it is made of.
var like = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// idPattern is the LIKE pattern for a chat or a sender: a whole id as it is, or a phone number by its last 10 digits.
func idPattern(s string) (string, error) {
	if s == "" || strings.Contains(s, "@") {
		return like.Replace(s), nil
	}
	digits := strings.NewReplacer("+", "", " ", "", "-", "", "(", "", ")", "").Replace(s)
	if digits == "" || strings.Trim(digits, "0123456789") != "" {
		return "", badInput("chat and sender must be a phone number or a WhatsApp id like 1203...@g.us")
	}
	if len(digits) >= 10 {
		digits = "%" + digits[len(digits)-10:]
	}
	return digits + "@s.whatsapp.net", nil
}

// newReader reads the table the webhook service writes. It never makes or changes it.
func newReader(url, cloudInstance, cloudCredentials string) readFunc {
	config, err := pgxpool.ParseConfig(url)
	dial, cloudErr := cloudSQL(cloudInstance, cloudCredentials)
	var pool *pgxpool.Pool
	if err == nil && url != "" && cloudErr == nil {
		if dial != nil {
			through(config, dial)
		}
		config.MaxConns = 3
		// no prepared statements, so that a pooled (pgbouncer) URL also works
		config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
		pool, err = pgxpool.NewWithConfig(context.Background(), config) // connects when first asked
	}
	if cloudErr != nil {
		log.Print("CLOUD_SQL_INSTANCE and GOOGLE_CREDENTIALS_JSON must both be set, and the second must be a service account's key file: no message can be read")
	} else if pool == nil {
		log.Print("MESSAGES_DATABASE_URL is missing or cannot be read: no message can be read")
	}
	return func(ctx context.Context, in ReadInput) ([]Message, error) {
		chat, err := idPattern(in.Chat)
		if err != nil {
			return nil, err
		}
		from, err := idPattern(in.Sender)
		if err != nil {
			return nil, err
		}
		text := in.Text
		if text != "" {
			text = "%" + like.Replace(text) + "%"
		}
		var since, until *time.Time
		for _, d := range []struct {
			in  string
			end bool
			out **time.Time
		}{{in.From, false, &since}, {in.To, true, &until}} {
			if d.in != "" {
				t, err := parseTime(d.in, d.end)
				if err != nil {
					return nil, err
				}
				*d.out = &t
			}
		}
		limit := in.Limit
		if limit <= 0 {
			limit = 50
		}
		if pool == nil {
			return nil, errors.New("no database")
		}
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		rows, err := pool.Query(ctx, query, instance, chat, from, text, since, until, min(limit, 200))
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Message, error) {
			var m Message
			var sent time.Time
			err := row.Scan(&m.ChatID, &m.MessageID, &m.IsGroup, &m.FromMe, &m.Sender, &m.SenderName, &m.Type, &m.Text, &m.FileName, &sent)
			m.SentAt = sent.In(india).Format(time.RFC3339)
			return m, err
		})
	}
}
