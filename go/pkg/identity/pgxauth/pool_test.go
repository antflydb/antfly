package pgxauth

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/identity/internal/reauth"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestPoolRetiresExpiredLogin(t *testing.T) {
	testPoolLogin(t, false)
}
func TestPoolRetriesOnlyStaleAdmission(t *testing.T) {
	testPoolLogin(t, true)
}
func testPoolLogin(t *testing.T, stale bool) {
	user := "account"
	if stale {
		user = "__antfly_oauth__"
	}
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	defer func() { listener.Close(); wg.Wait() }()
	wg.Go(func() {
		for i := 1; i <= 2; i++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			n := i
			wg.Go(func() {
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(10 * time.Second))
				if _, err := io.ReadFull(conn, make([]byte, 8)); err != nil {
					return
				}
				conn.Write([]byte("S"))
				tc := tls.Server(conn, cert.TLS)
				backend := pgproto3.NewBackend(tc, tc)
				start, err := backend.ReceiveStartupMessage()
				if err != nil || start.(*pgproto3.StartupMessage).Parameters["user"] != user {
					t.Error("wrong pool account")
					return
				}
				backend.Send(&pgproto3.AuthenticationCleartextPassword{})
				backend.Flush()
				backend.SetAuthType(pgproto3.AuthTypeCleartextPassword)
				msg, err := backend.Receive()
				if err != nil || msg.(*pgproto3.PasswordMessage).Password != fmt.Sprint(n) {
					t.Error("wrong connection credential")
					return
				}
				if stale && n == 1 {
					backend.Send(&pgproto3.ErrorResponse{Severity: "ERROR", Code: StaleAuthorization, Message: "stale"})
					backend.Flush()
					return
				}
				backend.Send(&pgproto3.AuthenticationOk{})
				backend.Send(&pgproto3.BackendKeyData{ProcessID: uint32(n), SecretKey: make([]byte, 4)})
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				backend.Flush()
				io.Copy(io.Discard, tc)
			})
		}
	})
	cfg, err := pgxpool.ParseConfig("postgres://" + listener.Addr().String() + "/default?sslmode=verify-full")
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.TLSConfig.RootCAs = x509.NewCertPool()
	cfg.ConnConfig.TLSConfig.RootCAs.AddCert(cert.Certificate())
	cfg.ShouldPing = func(context.Context, pgxpool.ShouldPingParams) bool { return false }
	var count, checkout atomic.Int32
	cfg.PrepareConn = func(context.Context, *pgx.Conn) (bool, error) { checkout.Add(1); return true, nil }
	if err := Configure(cfg, func(ctx context.Context) (string, string, time.Time, error) {
		n := count.Add(1)
		if stale && n == 2 && reauth.Rejected(ctx) != reauth.Of("1") {
			t.Error("failed to identify stale login")
		}
		return user, fmt.Sprint(n), time.Now().Add(time.Minute), nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if stale {
		conn, err := Acquire(ctx, pool)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		if conn.Conn().PgConn().PID() != 2 || count.Load() != 2 || checkout.Load() != 1 {
			t.Fatal("wrong number of login attempts")
		}
		return
	}
	for i, want := range []uint32{1, 1, 2} {
		c, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		pid := c.Conn().PgConn().PID()
		if i == 1 {
			c.Conn().PgConn().CustomData()[deadlineKey] = time.Now().Add(-time.Second)
		}
		c.Release()
		if pid != want {
			t.Fatalf("wrong connection %d, want %d", pid, want)
		}
	}
	if count.Load() != 2 || checkout.Load() != 3 {
		t.Fatal("incorrect pool hook counts")
	}
}

func TestNoCredentialsWithoutTLS(t *testing.T) {
	for _, mode := range []string{"disable", "require", "prefer"} {
		cfg, err := pgxpool.ParseConfig("postgres://localhost/db?sslmode=" + mode)
		if err != nil {
			t.Fatal(err)
		}
		err = Configure(cfg, func(context.Context) (string, string, time.Time, error) {
			t.Fatal("credential requested")
			panic("unreachable")
		})
		if err != nil || cfg.BeforeConnect(t.Context(), cfg.ConnConfig) == nil {
			t.Fatal(mode)
		}
	}
}
