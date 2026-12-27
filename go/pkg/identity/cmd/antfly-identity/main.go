// Command antfly-identity serves one organization's login and provisioning endpoints.
package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/identity"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return errors.New("use serve, login, logout, token or psql")
	}
	f := flag.NewFlagSet(os.Args[1], flag.ContinueOnError)
	config := f.String("config", "identity.json", "service configuration")
	listen := f.String("listen", "127.0.0.1:8090", "loopback listener behind HTTPS termination")
	issuer := f.String("issuer", "", "HTTPS identity service URL")
	sessionFile := f.String("session-file", "", "private login file (defaults to an issuer-specific file)")
	metrics := f.String("metrics-listen", "", "optional loopback address for /metrics")
	host := f.String("host", "", "PostgreSQL TLS endpoint")
	port := f.String("port", "5432", "PostgreSQL port")
	if err := f.Parse(os.Args[2:]); err != nil {
		return err
	}
	switch os.Args[1] {
	case "serve":
		ip, _, err := net.SplitHostPort(*listen)
		if err != nil || !net.ParseIP(ip).IsLoopback() {
			return errors.New("identity listener requires loopback")
		}
		data, err := os.ReadFile(*config)
		if err != nil {
			return err
		}
		var c identity.Config
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if dec.Decode(&c) != nil || dec.Decode(&struct{}{}) != io.EOF {
			return errors.New("invalid identity config")
		}
		if c.Native != nil {
			c.Native.ServiceToken = os.Getenv("ANTFLY_IDENTITY_SERVICE_TOKEN")
			c.Native.EncryptionKey = os.Getenv("ANTFLY_IDENTITY_ENCRYPTION_KEY")
		}
		keyFile, err := os.Open(c.SigningKeyFile)
		if err != nil {
			return err
		}
		keyData, err := io.ReadAll(io.LimitReader(keyFile, 65537))
		_ = keyFile.Close()
		if err != nil {
			return err
		}
		block, rest := pem.Decode(keyData)
		if len(keyData) > 65536 || block == nil || block.Type != "PRIVATE KEY" || len(bytes.TrimSpace(rest)) != 0 {
			return errors.New("expected PEM signing key")
		}
		raw, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return err
		}
		key, ok := raw.(*rsa.PrivateKey)
		if !ok {
			return errors.New("expected RSA key")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		service, err := identity.New(ctx, c, identity.Issuer{Key: key}, os.Getenv("ANTFLY_SCIM_TOKEN"), os.Getenv("ANTFLY_OIDC_CLIENT_SECRET"))
		if err != nil {
			return err
		}
		defer service.Close()
		server := http.Server{Addr: *listen, Handler: service, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
		if *metrics != "" {
			ip, _, err := net.SplitHostPort(*metrics)
			if err != nil || !net.ParseIP(ip).IsLoopback() {
				return errors.New("metrics require loopback")
			}
			listener, err := net.Listen("tcp", *metrics)
			if err != nil {
				return err
			}
			m := &http.Server{Handler: service.MetricsHandler(), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
			defer m.Close()
			go func() {
				if err := m.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
					log.Print(err)
				}
			}()
		}
		return server.ListenAndServe()
	case "login", "logout", "token", "psql":
		if !strings.HasPrefix(*issuer, "https://") {
			return errors.New("set --issuer to the HTTPS identity service")
		}
		if os.Args[1] == "psql" && (*host == "" || strings.ContainsAny(*host, "/ ,=")) {
			return errors.New("pass one TLS hostname with --host")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		session := identity.Session{Issuer: *issuer, File: *sessionFile}
		switch os.Args[1] {
		case "login":
			_, err := session.Authorize(ctx, os.Stderr, true)
			return err
		case "logout":
			return session.Logout(ctx)
		}
		token, err := session.Token(ctx)
		if errors.Is(err, identity.ErrNoSession) {
			token, err = session.Authorize(ctx, os.Stderr, false)
		}
		if err != nil {
			return err
		}
		if os.Args[1] == "token" {
			_, err := fmt.Println(token)
			return err
		}
		child := exec.Command("psql", "-X", "-w", "-U", "__antfly_oauth__", "-d", "default", "-h", *host, "-p", *port)
		for _, setting := range os.Environ() {
			if !strings.HasPrefix(setting, "PGSERVICE=") && !strings.HasPrefix(setting, "PGHOSTADDR=") {
				child.Env = append(child.Env, setting)
			}
		}
		child.Env = append(child.Env, "PGPASSWORD="+token, "PGSSLMODE=verify-full", "PGGSSENCMODE=disable")
		child.Stdin = os.Stdin
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		return child.Run()
	default:
		return errors.New("use serve, login, logout, token or psql")
	}
}
