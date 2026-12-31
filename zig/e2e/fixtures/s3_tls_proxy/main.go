// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The qualification proxy forwards loopback S3, GCS, KMS and OAuth requests without changing their
// signed Host or request target and records the negotiated TLS key exchange.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"flag"
	"fmt"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Generate short-lived localhost identities under a shared test CA.
// Never persist the CA signing key or replace an existing identity.
func generateIdentity(dir string) error {
	issuer, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		return err
	}
	leaf, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		return err
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "Antfly loopback test CA"},
		NotBefore:    now.Add(-time.Minute), NotAfter: now.Add(time.Hour),
		BasicConstraintsValid: true, IsCA: true,
		KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, issuer.Public(), issuer)
	if err != nil {
		return err
	}
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "localhost"},
		DNSNames:     []string{"localhost"},
		NotBefore:    ca.NotBefore, NotAfter: ca.NotAfter,
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, server, ca, leaf.Public(), issuer)
	if err != nil {
		return err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leaf)
	if err != nil {
		return err
	}
	// Keep issuer, DNS name and validity identical for the classical
	// authentication control. Only the leaf key and serial differ.
	classical, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		return err
	}
	server.SerialNumber = big.NewInt(3)
	classicalDER, err := x509.CreateCertificate(rand.Reader, server, ca, classical.Public(), issuer)
	if err != nil {
		return err
	}
	classicalKey, err := x509.MarshalPKCS8PrivateKey(classical)
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for name, block := range map[string]*pem.Block{
		"classical-cert.pem": {Type: "CERTIFICATE", Bytes: classicalDER},
		"classical-key.pem":  {Type: "PRIVATE KEY", Bytes: classicalKey},
		"ca.pem":             {Type: "CERTIFICATE", Bytes: caDER},
		"cert.pem":           {Type: "CERTIFICATE", Bytes: certDER},
		"key.pem":            {Type: "PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(block), 0600); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	identity := flag.String("generate-test-identity", "", "Create a new directory with an ML-DSA-87 localhost certificate, key and CA, then exit")
	upstream := flag.String("upstream", "", "Loopback HTTP URL")
	cert := flag.String("cert", "", "TLS server certificate PEM")
	key := flag.String("key", "", "TLS private key PEM")
	classical := flag.Bool("classical", false, "Offer only classical P-384 key exchange")
	weakerHybrid := flag.Bool("mlkem768", false, "Offer only X25519MLKEM768 key exchange")
	issuer := flag.Bool("issuer", false, "Record TLS parameters for the test issuer's two fixed GET routes")
	s3 := flag.Bool("s3", false, "Record TLS parameters and HTTP methods for the loopback S3 drill")
	gcs := flag.Bool("gcs", false, "Record TLS parameters and operation kinds for the loopback GCS drill")
	flag.Parse()
	if (*s3 && *gcs) || (*issuer && (*s3 || *gcs)) {
		log.Fatal("select only one trace format")
	}
	if *s3 || *gcs {
		log.SetFlags(0)
	}
	if *weakerHybrid && *classical {
		log.Fatal("select only one key exchange control")
	}
	if *identity != "" {
		if err := generateIdentity(*identity); err != nil {
			log.Fatal(err)
		}
		return
	}
	target, err := url.Parse(*upstream)
	if err != nil || target.Scheme != "http" || target.Hostname() != "127.0.0.1" || target.Port() == "" {
		log.Fatal("expected an HTTP upstream on 127.0.0.1 with a port")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()
	curve := tls.SecP384r1MLKEM1024
	if *classical {
		curve = tls.CurveP384
	} else if *weakerHybrid {
		curve = tls.X25519MLKEM768
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	server := http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if *issuer {
				// Never log a request URI, headers or body.
				route := "unexpected"
				switch r.URL.Path {
				case "/.well-known/openid-configuration":
					route = "discovery"
				case "/jwks":
					route = "jwks"
				}
				log.Printf("issuer %s %s %s %s %s", r.Method, route, tls.VersionName(r.TLS.Version), r.TLS.CurveID, tls.CipherSuiteName(r.TLS.CipherSuite))
			} else if *gcs {
				// A listing alone cannot attest a restore. Never record the
				// bucket, generation, upload session or authorization header.
				kind := "metadata"
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
					kind = "media"
				} else if strings.HasPrefix(r.URL.Path, "/upload/") {
					kind = "upload"
				}
				log.Printf("gcs %s %s %s %s %s", r.Method, kind, tls.VersionName(r.TLS.Version), r.TLS.CurveID, tls.CipherSuiteName(r.TLS.CipherSuite))
			} else if *s3 {
				// Object keys, request URLs and signing headers stay out of the trace.
				log.Printf("s3 %s %s %s %s", r.Method, tls.VersionName(r.TLS.Version), r.TLS.CurveID, tls.CipherSuiteName(r.TLS.CipherSuite))
			} else {
				log.Printf("%s %s", r.Method, r.TLS.CurveID)
			}
			proxy.ServeHTTP(w, r)
		}),
		TLSConfig: &tls.Config{
			GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				log.Printf("ClientHello for %s", curve)
				return nil, nil
			},
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{curve},
		},
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Printf("https://localhost:%d\n", listener.Addr().(*net.TCPAddr).Port)
	log.Fatal(server.ServeTLS(listener, *cert, *key))
}
