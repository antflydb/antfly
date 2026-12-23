// Package pgxauth refreshes short-lived credentials at PostgreSQL connection
// boundaries. Use one pool per issuer, account and database destination.
package pgxauth

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Source returns the user, password and absolute session deadline for one
// physical login. The password may have a shorter admission window.
type Source func(context.Context) (string, string, time.Time, error)

const deadlineKey = "antfly.identity.sessionEnd"

func live(conn *pgx.Conn) bool {
	deadline, ok := conn.PgConn().CustomData()[deadlineKey].(time.Time)
	return ok && deadline.After(time.Now().Add(5*time.Second))
}

// Configure installs hooks before pgxpool.NewWithConfig. A borrowed connection
// stays subject to the server deadline. Transactions are never replayed.
func Configure(cfg *pgxpool.Config, source Source) error {
	if cfg == nil || cfg.ConnConfig == nil || source == nil {
		return errors.New("pool configuration and credential source required")
	}
	before, prepare, acquire, release := cfg.BeforeConnect, cfg.PrepareConn, cfg.BeforeAcquire, cfg.AfterRelease
	cfg.BeforeConnect = func(ctx context.Context, c *pgx.ConnConfig) error {
		if before != nil {
			if err := before(ctx, c); err != nil {
				return err
			}
		}
		if c.TLSConfig == nil || c.TLSConfig.InsecureSkipVerify || c.TLSConfig.ServerName == "" || len(c.Fallbacks) > 0 {
			return errors.New("use one verified TLS host with sslmode=verify-full")
		}
		user, password, until, err := source(ctx)
		if err != nil {
			return err
		}
		if user == "" || password == "" || !until.After(time.Now().Add(5*time.Second)) {
			return errors.New("missing or expiring database login")
		}
		c.User, c.Password = user, password
		after := c.Config.AfterConnect
		c.Config.AfterConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
			if after != nil {
				if err := after(ctx, conn); err != nil {
					return err
				}
			}
			conn.CustomData()[deadlineKey] = until
			return nil
		}
		return nil
	}
	cfg.PrepareConn = func(ctx context.Context, conn *pgx.Conn) (bool, error) {
		if !live(conn) {
			return false, nil
		}
		if prepare != nil {
			return prepare(ctx, conn)
		}
		return acquire == nil || acquire(ctx, conn), nil
	}
	cfg.AfterRelease = func(conn *pgx.Conn) bool { return live(conn) && (release == nil || release(conn)) }
	return nil
}
