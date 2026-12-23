// Command antfly-identity serves one organization's login and provisioning endpoints.
package main

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/antflydb/antfly/go/pkg/identity"
	"golang.org/x/oauth2"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
func run() error {
	if len(os.Args) < 2 {
		return errors.New("use serve, token or psql")
	}
	f := flag.NewFlagSet(os.Args[1], flag.ContinueOnError)
	config := f.String("config", "identity.json", "service configuration")
	listen := f.String("listen", "127.0.0.1:8090", "loopback listener behind HTTPS termination")
	issuer := f.String("issuer", "", "HTTPS identity service URL")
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
		if err := json.Unmarshal(data, &c); err != nil {
			return err
		}
		keyData, err := os.ReadFile(c.SigningKeyFile)
		if err != nil {
			return err
		}
		block, _ := pem.Decode(keyData)
		if block == nil {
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
		return server.ListenAndServe()
	case "token", "psql":
		if !strings.HasPrefix(*issuer, "https://") {
			return errors.New("set --issuer to the HTTPS identity service")
		}
		if os.Args[1] == "psql" && (*host == "" || strings.ContainsAny(*host, "/ ,=")) {
			return errors.New("pass one TLS hostname with --host")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		config := &oauth2.Config{ClientID: "antfly-cli", Endpoint: oauth2.Endpoint{DeviceAuthURL: *issuer + "/device", TokenURL: *issuer + "/token", AuthStyle: oauth2.AuthStyleInParams}}
		code, err := config.DeviceAuth(ctx)
		if err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "Visit %s and enter %s\n", code.VerificationURI, code.UserCode)
		token, err := config.DeviceAccessToken(ctx, code)
		if err != nil {
			return err
		}
		if os.Args[1] == "token" {
			fmt.Println(token.AccessToken)
			return nil
		}
		child := exec.Command("psql", "-X", "-w", "-U", "__antfly_oauth__", "-d", "postgres", "-h", *host, "-p", *port)
		for _, setting := range os.Environ() {
			if !strings.HasPrefix(setting, "PGSERVICE=") && !strings.HasPrefix(setting, "PGHOSTADDR=") {
				child.Env = append(child.Env, setting)
			}
		}
		child.Env = append(child.Env, "PGPASSWORD="+token.AccessToken, "PGSSLMODE=verify-full", "PGGSSENCMODE=disable")
		child.Stdin = os.Stdin
		child.Stdout = os.Stdout
		child.Stderr = os.Stderr
		return child.Run()
	default:
		return errors.New("use serve, token or psql")
	}
}
