package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// serviceAccount is a well-formed key file of an account that does not exist.
func serviceAccount(t *testing.T) string {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	file, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "p", "private_key_id": "1", "client_email": "x@p.iam.gserviceaccount.com",
		"client_id": "1", "token_uri": "https://oauth2.googleapis.com/token",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(file)
}

func TestCloudSQLSettings(t *testing.T) {
	if dial, err := cloudSQL("", ""); dial != nil || err != nil {
		t.Errorf("none set: %v, want the plain address", err)
	}
	if dial, err := cloudSQL("p:r:i", serviceAccount(t)); dial == nil || err != nil {
		t.Errorf("both set: %v", err)
	}
	for name, s := range map[string][2]string{"no key": {"p:r:i", ""}, "no instance": {"", "{}"}, "not a key": {"p:r:i", "s3cret"}} {
		if dial, err := cloudSQL(s[0], s[1]); dial != nil || err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// Wrong Cloud SQL settings must not fall back to the plain address, and the log must not show them.
func TestWrongCloudSQLSettingsReadNothing(t *testing.T) {
	var out bytes.Buffer
	log.SetOutput(&out)
	defer log.SetOutput(os.Stderr)
	read := newReader("postgres://u:pa55@127.0.0.1:1/x", "p:r:i", "s3cret")
	if _, err := read(context.Background(), ReadInput{}); err == nil || err.Error() != "no database" {
		t.Errorf("got %v", err)
	}
	if s := out.String(); !strings.Contains(s, "CLOUD_SQL_INSTANCE") || strings.Contains(s, "s3cret") || strings.Contains(s, "pa55") {
		t.Errorf("log: %s", s)
	}
}

// The host need not exist and sslmode=require must not add a second TLS inside the connector's.
func TestThrough(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	real, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	at := net.JoinHostPort(real.ConnConfig.Host, strconv.Itoa(int(real.ConnConfig.Port)))
	config, err := pgxpool.ParseConfig("postgres://" + real.ConnConfig.User + ":" + real.ConnConfig.Password + "@cloudsql.invalid/" + real.ConnConfig.Database + "?sslmode=require")
	if err != nil {
		t.Fatal(err)
	}
	through(config, func(ctx context.Context) (net.Conn, error) { return (&net.Dialer{}).DialContext(ctx, "tcp", at) })
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatal(err)
	}
}
