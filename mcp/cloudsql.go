package main

import (
	"context"
	"errors"
	"net"

	"cloud.google.com/go/cloudsqlconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type dialFunc func(context.Context) (net.Conn, error)

// cloudSQL connects to a Cloud SQL instance ("project:region:name") as a Google service account, so Vercel's changing
// addresses need no place in the instance's authorized networks. Both settings empty: nil, the database address is used as it is.
func cloudSQL(instance, credentials string) (dialFunc, error) {
	if instance == "" && credentials == "" {
		return nil, nil
	}
	if instance == "" || credentials == "" {
		return nil, errors.New("only one of the two Cloud SQL settings is set")
	}
	// Lazy: Vercel stops the program between calls, so nothing can be renewed in the background.
	dialer, err := cloudsqlconn.NewDialer(context.Background(), cloudsqlconn.WithCredentialsJSON([]byte(credentials)),
		cloudsqlconn.WithLazyRefresh(), cloudsqlconn.WithBuiltInMetrics(false))
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (net.Conn, error) { return dialer.Dial(ctx, instance) }, nil
}

// through makes the pool connect with dial, whatever host and sslmode its address has: dial's connection is encrypted already.
func through(config *pgxpool.Config, dial dialFunc) {
	c := config.ConnConfig
	c.TLSConfig, c.Fallbacks = nil, nil
	c.LookupFunc = func(_ context.Context, host string) ([]string, error) { return []string{host}, nil }
	c.DialFunc = func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) }
}
