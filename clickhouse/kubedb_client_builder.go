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

package clickhouse

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"errors"
	"fmt"
	"net/url"

	"kubedb.dev/apimachinery/apis/kubedb"
	olddbapi "kubedb.dev/apimachinery/apis/kubedb/v1alpha2"
	secret_lib "kubedb.dev/apimachinery/pkg/secret"

	"github.com/ClickHouse/clickhouse-go/v2"
	core "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type KubeDBClientBuilder struct {
	kc       client.Client
	db       *olddbapi.ClickHouse
	url      string
	podName  string
	port     *int
	ctx      context.Context
	username *string
	password *string
}

func NewKubeDBClientBuilder(kc client.Client, db *olddbapi.ClickHouse) *KubeDBClientBuilder {
	return &KubeDBClientBuilder{
		kc: kc,
		db: db,
	}
}

func (o *KubeDBClientBuilder) WithURL(url string) *KubeDBClientBuilder {
	o.url = url
	return o
}

func (o *KubeDBClientBuilder) WithPod(podName string) *KubeDBClientBuilder {
	o.podName = podName
	return o
}

func (o *KubeDBClientBuilder) WithPort(port *int) *KubeDBClientBuilder {
	o.port = port
	return o
}

func (o *KubeDBClientBuilder) WithContext(ctx context.Context) *KubeDBClientBuilder {
	o.ctx = ctx
	return o
}

// WithCredentials connects as the given user instead of the one in the auth secret.
func (o *KubeDBClientBuilder) WithCredentials(username, password string) *KubeDBClientBuilder {
	o.username = &username
	o.password = &password
	return o
}

func (o *KubeDBClientBuilder) GetClickHouseClient() (*Client, error) {
	if o.ctx == nil {
		o.ctx = context.Background()
	}

	connector, err := o.getConnectionString()
	if err != nil {
		return nil, err
	}
	// connect to database
	var db *sql.DB
	if o.tlsEnabled() {
		opts, err := clickhouse.ParseDSN(connector)
		if err != nil {
			return nil, err
		}
		if opts.TLS, err = o.getTLSConfig(); err != nil {
			return nil, err
		}
		db = clickhouse.OpenDB(opts)
	} else {
		db, err = sql.Open("clickhouse", connector)
		if err != nil {
			return nil, err
		}
	}
	// ping to database to check the connection
	if err := db.PingContext(o.ctx); err != nil {
		closeErr := db.Close() // nolint:errcheck
		if closeErr != nil {
			klog.Errorf("Failed to close client. error: %v", closeErr)
		}
		return nil, err
	}
	return &Client{db}, nil
}

func (o *KubeDBClientBuilder) getURL() string {
	return fmt.Sprintf("%s.%s.%s.svc", o.podName, o.db.GoverningServiceName(), o.db.Namespace)
}

func (o *KubeDBClientBuilder) getPort() *int {
	chPort := kubedb.ClickHouseNativeTCP
	if o.tlsEnabled() {
		chPort = kubedb.ClickHouseNativeTLS
	}
	return &chPort
}

// tlsEnabled: the ClickHouse serves TLS (spec.tls with an issuer). The client then always uses the secure
// native port, whether the plain one is open or not (spec.requireSSL), so the credentials and queries never
// cross the network in clear text. spec.tls with only clientCaCertificateRefs gives the server no certificate.
func (o *KubeDBClientBuilder) tlsEnabled() bool {
	return o.db.Spec.TLS != nil && o.db.Spec.TLS.IssuerRef != nil
}

// getTLSConfig builds the TLS config from the client certificate secret of the ClickHouse: its CA and the
// client certificate, which the server asks for with sslVerificationMode strict. Like the ClickHouse servers
// among themselves (openSSL client config, verificationMode relaxed or strict), the client checks the
// certificate chain of the server against the CA but not the host name: it connects to the pods by names the
// certificate does not carry (<pod>.<governing service>.<namespace>.svc, DC-DR slice names). With
// sslVerificationMode none, the server certificate is not checked.
func (o *KubeDBClientBuilder) getTLSConfig() (*tls.Config, error) {
	secret := &core.Secret{}
	key := client.ObjectKey{Namespace: o.db.Namespace, Name: o.db.GetCertSecretName(olddbapi.ClickHouseClientCert)}
	if err := o.kc.Get(o.ctx, key, secret); err != nil {
		return nil, fmt.Errorf("failed to get the client certificate secret %s: %w", key, err)
	}
	caPEM := secret.Data[kubedb.ClickHouseCACertKey]
	certPEM := secret.Data[kubedb.ClickHouseClientCertKey]
	keyPEM := secret.Data[kubedb.ClickHouseClientKey]
	if len(caPEM) == 0 || len(certPEM) == 0 || len(keyPEM) == 0 {
		return nil, fmt.Errorf("the client certificate secret %s needs %s, %s and %s", key, kubedb.ClickHouseCACertKey, kubedb.ClickHouseClientCertKey, kubedb.ClickHouseClientKey)
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("failed to load the client certificate from secret %s: %w", key, err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("failed to parse %s of secret %s", kubedb.ClickHouseCACertKey, key)
	}

	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      roots,
		MinVersion:   tls.VersionTLS12,
		// The default verification also checks the host name; the chain is checked in VerifyConnection.
		InsecureSkipVerify: true, // nolint:gosec
	}
	if o.db.Spec.SSLVerificationMode == olddbapi.SSLVerificationModeNone {
		return cfg, nil
	}
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return errors.New("the ClickHouse server sent no certificate")
		}
		intermediates := x509.NewCertPool()
		for _, c := range cs.PeerCertificates[1:] {
			intermediates.AddCert(c)
		}
		_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: intermediates,
			KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		if err != nil {
			return fmt.Errorf("failed to verify the certificate of the ClickHouse server: %w", err)
		}
		return nil
	}
	return cfg, nil
}

func (o *KubeDBClientBuilder) getClickHouseRootCredentials() (string, string, error) {
	db := o.db
	var secretName string
	if !db.Spec.DisableSecurity {
		secretName = db.GetAuthSecretName()
	} else {
		return kubedb.ClickHouseDefaultUser, "", nil
	}
	isVirtual := olddbapi.IsVirtualAuthSecretReferred(db.Spec.AuthSecret)
	data, err := secret_lib.GetData(o.ctx, o.kc, db.Namespace, secretName, isVirtual)
	if err != nil {
		return "", "", err
	}
	user, ok := data[core.BasicAuthUsernameKey]
	if !ok {
		return "", "", fmt.Errorf("DB root user is not set")
	}
	pass, ok := data[core.BasicAuthPasswordKey]
	if !ok {
		return "", "", fmt.Errorf("DB root password is not set")
	}
	return string(user), string(pass), nil
}

func (o *KubeDBClientBuilder) getConnectionString() (string, error) {
	var user, pass string
	if o.username != nil {
		user, pass = *o.username, *o.password
	} else {
		var err error
		if user, pass, err = o.getClickHouseRootCredentials(); err != nil {
			return "", err
		}
	}

	if o.podName != "" {
		o.url = o.getURL()
	}

	if o.port == nil {
		o.port = o.getPort()
	}
	query := url.Values{}
	query.Set("username", user)
	query.Set("password", pass)
	return fmt.Sprintf("clickhouse://%s:%d?%s", o.url, *o.port, query.Encode()), nil
}
