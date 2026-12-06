/*
Copyright AppsCode Inc. and Contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package mariadb

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"testing"
	"time"

	dbapi "kubedb.dev/apimachinery/apis/kubedb/v1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestConnectionStringOptions(t *testing.T) {
	db := &dbapi.MariaDB{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: "demo"}}
	tests := []struct {
		name  string
		build func() *KubeDBClientBuilder
		want  string
	}{
		{"credentials only", func() *KubeDBClientBuilder {
			return NewKubeDBClientBuilder(nil, db).WithURL("h").WithCredentials("u", "p")
		}, "u:p@tcp(h:3306)/mysql?"},
		{"timeouts", func() *KubeDBClientBuilder {
			return NewKubeDBClientBuilder(nil, db).WithURL("h").WithCredentials("u", "p").WithTimeouts(10*time.Second, 30*time.Second, 20*time.Second)
		}, "u:p@tcp(h:3306)/mysql?timeout=10s&readTimeout=30s&writeTimeout=20s"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.build().getConnectionString()
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestTLSConfigName(t *testing.T) {
	o := NewKubeDBClientBuilder(nil, &dbapi.MariaDB{})
	if got := o.tlsConfigName("base", "ns", "db"); got != "base" {
		t.Fatalf("default name changed: %q", got)
	}
	if got := o.WithoutHostnameVerification().tlsConfigName("base", "ns", "db"); got != "base-chain-only-ns-db" {
		t.Fatalf("chain-only name: %q", got)
	}
}

func newCert(t *testing.T, tmpl, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	if parent == nil {
		parent, parentKey = tmpl, key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, parentKey)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return c, key
}

func TestVerifyChainOnly(t *testing.T) {
	ca := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "ca"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caCert, caKey := newCert(t, ca, nil, nil)
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "pod"}, DNSNames: []string{"*.db-pods.demo.svc"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	srvCert, _ := newCert(t, server, caCert, caKey)
	otherCA := &x509.Certificate{
		SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "other"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	otherCert, _ := newCert(t, otherCA, nil, nil)

	roots := x509.NewCertPool()
	roots.AddCert(caCert)
	verify := verifyChainOnly(roots)
	if err := verify([][]byte{srvCert.Raw}, nil); err != nil {
		t.Fatalf("a certificate of the CA must pass whatever host is dialled: %v", err)
	}
	other := x509.NewCertPool()
	other.AddCert(otherCert)
	if err := verifyChainOnly(other)([][]byte{srvCert.Raw}, nil); err == nil {
		t.Fatal("a certificate of another CA must be rejected")
	}
	if err := verify(nil, nil); err == nil {
		t.Fatal("no certificate must be rejected")
	}
}
