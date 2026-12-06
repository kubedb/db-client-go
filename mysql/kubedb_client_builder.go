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

package mysql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"kubedb.dev/apimachinery/apis/kubedb"
	dbapi "kubedb.dev/apimachinery/apis/kubedb/v1"
	secret_lib "kubedb.dev/apimachinery/pkg/secret"

	sql_driver "github.com/go-sql-driver/mysql"
	core "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"xorm.io/xorm"
)

type KubeDBClientBuilder struct {
	kc                client.Client
	db                *dbapi.MySQL
	url               string
	podName           string
	ctx               context.Context
	user, password    string
	connectTimeout    time.Duration
	readTimeout       time.Duration
	writeTimeout      time.Duration
	skipHostnameCheck bool
}

func NewKubeDBClientBuilder(kc client.Client, db *dbapi.MySQL) *KubeDBClientBuilder {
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

func (o *KubeDBClientBuilder) WithContext(ctx context.Context) *KubeDBClientBuilder {
	o.ctx = ctx
	return o
}

// WithCredentials logs in as the given user instead of the root user of the database's auth secret.
// A caller that changes the password uses it to log in with whichever password is valid right now.
func (o *KubeDBClientBuilder) WithCredentials(user, password string) *KubeDBClientBuilder {
	o.user, o.password = user, password
	return o
}

// WithTimeouts bounds the connection attempt and each read and write of the connection. A zero value
// keeps the driver's default (no limit).
func (o *KubeDBClientBuilder) WithTimeouts(connect, read, write time.Duration) *KubeDBClientBuilder {
	o.connectTimeout, o.readTimeout, o.writeTimeout = connect, read, write
	return o
}

// WithoutHostnameVerification keeps verifying the server certificate against the database's CA but
// does not match its names against the host. It is for callers that reach a server by an address the
// certificate does not carry, such as an IP address or a cross cluster service name.
func (o *KubeDBClientBuilder) WithoutHostnameVerification() *KubeDBClientBuilder {
	o.skipHostnameCheck = true
	return o
}

func (o *KubeDBClientBuilder) GetMySQLClient() (*Client, error) {
	if o.ctx == nil {
		o.ctx = context.Background()
	}

	connector, err := o.getConnectionString()
	if err != nil {
		return nil, err
	}

	// connect to database
	db, err := sql.Open("mysql", connector)
	if err != nil {
		return nil, err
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

func (o *KubeDBClientBuilder) GetMySQLXormClient() (*XormClient, error) {
	if o.ctx == nil {
		o.ctx = context.Background()
	}
	connector, err := o.getConnectionString()
	if err != nil {
		return nil, err
	}
	engine, err := xorm.NewEngine("mysql", connector)
	if err != nil {
		return nil, err
	}
	_, err = engine.Query("SELECT 1")
	if err != nil {
		return nil, err
	}

	engine.SetDefaultContext(o.ctx)
	return &XormClient{
		engine,
	}, nil
}

func (o *KubeDBClientBuilder) getURL() string {
	return fmt.Sprintf("%s.%s.%s.svc", o.podName, o.db.GoverningServiceName(), o.db.Namespace)
}

func (o *KubeDBClientBuilder) getMySQLRootCredentials() (string, string, error) {
	if o.user != "" {
		return o.user, o.password, nil
	}
	db := o.db
	var secretName string
	if db.Spec.AuthSecret != nil {
		secretName = db.GetAuthSecretName()
	}
	isVirtual := dbapi.IsVirtualAuthSecretReferred(db.Spec.AuthSecret)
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
	user, pass, err := o.getMySQLRootCredentials()
	if err != nil {
		return "", err
	}

	if o.podName != "" {
		o.url = o.getURL()
	}

	tlsConfig := ""
	if o.db.Spec.RequireSSL && o.db.Spec.TLS != nil {
		// get client-secret
		var clientSecret core.Secret
		err := o.kc.Get(o.ctx, client.ObjectKey{Namespace: o.db.GetNamespace(), Name: o.db.GetCertSecretName(dbapi.MySQLClientCert)}, &clientSecret)
		if err != nil {
			return "", err
		}
		cacrt := clientSecret.Data["ca.crt"]
		certPool := x509.NewCertPool()
		certPool.AppendCertsFromPEM(cacrt)

		crt := clientSecret.Data["tls.crt"]
		key := clientSecret.Data["tls.key"]
		cert, err := tls.X509KeyPair(crt, key)
		if err != nil {
			return "", err
		}
		var clientCert []tls.Certificate
		clientCert = append(clientCert, cert)

		// tls custom setup
		if o.db.Spec.RequireSSL {
			tlsCfg := &tls.Config{
				RootCAs:      certPool,
				Certificates: clientCert,
				// MinVersion:   tls.VersionTLS11,
				// MaxVersion:   tls.VersionTLS12,
				// in go version 1.22, some ciperSuits are removed, thats why tls for mysql 5.7.44 or less won't work,
				// we need to add these ciperSuits to make working tls mysql 5.7.x
				// ref: https://www.skeema.io/blog/2025/02/06/mysql57-golang-ssl
				CipherSuites: []uint16{
					// These 4 use RSA key exchange and were removed from the Go 1.22+ default list
					tls.TLS_RSA_WITH_AES_128_GCM_SHA256,
					tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
					tls.TLS_RSA_WITH_AES_128_CBC_SHA,
					tls.TLS_RSA_WITH_AES_256_CBC_SHA,
				},
			}
			o.applyHostnameCheck(tlsCfg, certPool)
			tlsName := o.tlsConfigName(kubedb.MySQLTLSConfigCustom, o.db.Namespace, o.db.Name)
			err = sql_driver.RegisterTLSConfig(tlsName, tlsCfg)
			if err != nil {
				return "", err
			}
			tlsConfig = fmt.Sprintf("tls=%s", tlsName)
		} else {
			tlsConfig = fmt.Sprintf("tls=%s", kubedb.MySQLTLSConfigSkipVerify)
		}
	}

	connector := fmt.Sprintf("%v:%v@tcp(%s:%d)/%s?%s", user, pass, o.url, 3306, "mysql", o.connParams(tlsConfig))
	return connector, nil
}

// connParams are the DSN parameters: the TLS config and, when set, the timeouts.
func (o *KubeDBClientBuilder) connParams(tlsConfig string) string {
	var params []string
	if tlsConfig != "" {
		params = append(params, tlsConfig)
	}
	if o.connectTimeout > 0 {
		params = append(params, "timeout="+o.connectTimeout.String())
	}
	if o.readTimeout > 0 {
		params = append(params, "readTimeout="+o.readTimeout.String())
	}
	if o.writeTimeout > 0 {
		params = append(params, "writeTimeout="+o.writeTimeout.String())
	}
	return strings.Join(params, "&")
}

// tlsConfigName is the go-sql-driver name the builder registers its TLS config under. Chain-only
// configs are per database, so clients of different databases do not replace each other's.
func (o *KubeDBClientBuilder) tlsConfigName(base, namespace, name string) string {
	if !o.skipHostnameCheck {
		return base
	}
	return fmt.Sprintf("%s-chain-only-%s-%s", base, namespace, name)
}

// applyHostnameCheck turns cfg into a chain-only verifier when requested.
func (o *KubeDBClientBuilder) applyHostnameCheck(cfg *tls.Config, roots *x509.CertPool) {
	if !o.skipHostnameCheck {
		return
	}
	cfg.RootCAs = nil
	cfg.InsecureSkipVerify = true //nolint:gosec // the chain is verified by VerifyPeerCertificate
	cfg.VerifyPeerCertificate = verifyChainOnly(roots)
}
