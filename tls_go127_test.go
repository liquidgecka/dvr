// Copyright 2014 Orchestrate, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build go1.27

package dvr

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/liquidgecka/testlib"
)

func TestTLSLocalCertificateRecordAndReplay(t *testing.T) {
	T := testlib.NewT(t)
	defer T.Finish()

	privKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	T.ExpectSuccess(err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "dvr-test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &privKey.PublicKey, privKey)
	T.ExpectSuccess(err)

	clientCert := tls.Certificate{
		Certificate: [][]byte{certDER},
		PrivateKey:  privKey,
	}

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("mtls-ok"))
	}))
	server.TLS = &tls.Config{
		ClientAuth: tls.RequestClientCert,
	}
	server.StartTLS()
	defer server.Close()

	baseTransport, ok := server.Client().Transport.(*http.Transport)
	T.Equal(ok, true)
	mtlsTransport := baseTransport.Clone()
	mtlsTransport.TLSClientConfig = baseTransport.TLSClientConfig.Clone()
	mtlsTransport.TLSClientConfig.Certificates = []tls.Certificate{clientCert}

	archivePath := filepath.Join(T.TempDir(), "mtls.dvr")
	ctx := t.Context()

	rec, err := New(
		WithMode(ModeRecord),
		WithFile(archivePath),
		WithTransport(mtlsTransport),
	)
	T.ExpectSuccess(err)

	req1, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/mtls", nil)
	T.ExpectSuccess(err)
	resp1, err := rec.Client().Do(req1)
	T.ExpectSuccess(err)
	body1, err := io.ReadAll(resp1.Body)
	T.ExpectSuccess(err)
	T.ExpectSuccess(resp1.Body.Close())
	T.ExpectSuccess(rec.Close())

	T.Equal(resp1.StatusCode, http.StatusOK)
	T.Equal(string(body1), "mtls-ok")
	T.NotEqual(resp1.TLS, nil)
	T.Equal(len(resp1.TLS.LocalCertificate), 1)
	T.Equal(resp1.TLS.LocalCertificate[0], certDER)

	server.Close()

	rep, err := New(
		WithMode(ModeReplay),
		WithFile(archivePath),
	)
	T.ExpectSuccess(err)
	defer func() {
		T.ExpectSuccess(rep.Close())
	}()

	req2, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/mtls", nil)
	T.ExpectSuccess(err)
	resp2, err := rep.Client().Do(req2)
	T.ExpectSuccess(err)
	body2, err := io.ReadAll(resp2.Body)
	T.ExpectSuccess(err)
	T.ExpectSuccess(resp2.Body.Close())

	T.Equal(resp2.StatusCode, http.StatusOK)
	T.Equal(body2, body1)
	T.NotEqual(resp2.TLS, nil)
	T.Equal(resp2.TLS.LocalCertificate, [][]byte{certDER})
}
