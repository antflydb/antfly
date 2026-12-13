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

// The qualification proxy forwards loopback S3 requests without changing their
// signed Host or request target and records the negotiated TLS key exchange.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"
)

func main() {
	upstream := flag.String("upstream", "", "Loopback MinIO URL")
	cert := flag.String("cert", "", "TLS server certificate PEM")
	key := flag.String("key", "", "TLS private key PEM")
	classical := flag.Bool("classical", false, "Offer only classical P-384 key exchange")
	flag.Parse()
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
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	server := http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			log.Printf("%s %s", r.Method, r.TLS.CurveID)
			proxy.ServeHTTP(w, r)
		}),
		TLSConfig: &tls.Config{
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: []tls.CurveID{curve},
		},
		ReadHeaderTimeout: 10 * time.Second,
	}
	fmt.Printf("https://localhost:%d\n", listener.Addr().(*net.TCPAddr).Port)
	log.Fatal(server.ServeTLS(listener, *cert, *key))
}
