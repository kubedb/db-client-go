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
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"fmt"
	"os"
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

const (
	rootCAKey = "ca.crt"
)

type KubeDBClientBuilder struct {
	kc                client.Client
	db                *dbapi.MariaDB
	url               string
	podName           string
	ctx               context.Context
	user, password    string
	connectTimeout    time.Duration
	readTimeout       time.Duration
	writeTimeout      time.Duration
	skipHostnameCheck bool
}

func NewKubeDBClientBuilder(kc client.Client, db *dbapi.MariaDB) *KubeDBClientBuilder {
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

func (o *KubeDBClientBuilder) GetMariaDBClient() (*Client, error) {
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

func (o *KubeDBClientBuilder) GetMariaDBXormClient() (*XormClient, error) {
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

func (o *KubeDBClientBuilder) getMariaDBBasicAuth() (string, string, error) {
	if o.user != "" {
		return o.user, o.password, nil
	}
	var secretName string
	if o.db.Spec.AuthSecret != nil {
		secretName = o.db.GetAuthSecretName()
	}
	isVirtual := dbapi.IsVirtualAuthSecretReferred(o.db.Spec.AuthSecret)
	data, err := secret_lib.GetData(o.ctx, o.kc, o.db.Namespace, secretName, isVirtual)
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

func (o *KubeDBClientBuilder) SSLEnabledMariaDB() bool {
	if o.db == nil {
		return os.Getenv("REQUIRE_SSL") == "TRUE" || os.Getenv("REQUIRE_SSL") == "ON"
	}
	return o.db.Spec.TLS != nil && o.db.Spec.RequireSSL
}

func (o *KubeDBClientBuilder) getURL() string {
	if o.db == nil {
		if o.url != "" {
			return o.url
		} else {
			return os.Getenv("GOVERNING_SERVICE_NAME")
		}
	} else {
		if o.db.Spec.Distributed {
			return fmt.Sprintf("%s.%s.%s.svc.%s", o.podName, o.db.GoverningServiceName(), o.db.Namespace, kubedb.KubeSliceDomainSuffix)
		} else {
			return fmt.Sprintf("%s.%s.%s.svc", o.podName, o.db.GoverningServiceName(), o.db.Namespace)
		}
	}
}

func (o *KubeDBClientBuilder) getConnectionString() (string, error) {
	var user, pass string
	var err error
	if o.db == nil {
		user, pass = getMariaDBBasicAuth()
	} else {
		user, pass, err = o.getMariaDBBasicAuth()
		if err != nil {
			return "", err
		}
	}

	if o.podName != "" {
		o.url = o.getURL()
	}

	tlsConfig := ""
	if o.SSLEnabledMariaDB() {
		// get client-secret

		var secretName string
		if o.db == nil {
			secretName = os.Getenv("TLS_SECRET_NAME")
		} else {
			secretName = o.db.GetCertSecretName(dbapi.MariaDBClientCert)
		}

		var clientSecret core.Secret
		err := o.kc.Get(o.ctx, client.ObjectKey{Namespace: o.db.Namespace, Name: secretName}, &clientSecret)
		if err != nil {
			return "", err
		}

		value, exists := clientSecret.Data[rootCAKey]
		if !exists {
			return "", fmt.Errorf("%v in not present in client secret", rootCAKey)
		}

		cacrt := value
		certPool := x509.NewCertPool()
		certPool.AppendCertsFromPEM(cacrt)

		value, exists = clientSecret.Data[core.TLSCertKey]
		if !exists {
			return "", fmt.Errorf("%v in not present in client secret", core.TLSCertKey)
		}
		crt := value

		value, exists = clientSecret.Data[core.TLSPrivateKeyKey]
		if !exists {
			return "", fmt.Errorf("%v in not present in client secret", core.TLSPrivateKeyKey)
		}
		key := value

		cert, err := tls.X509KeyPair(crt, key)
		if err != nil {
			return "", err
		}
		var clientCert []tls.Certificate
		clientCert = append(clientCert, cert)
		tlsCfg := &tls.Config{
			RootCAs:      certPool,
			Certificates: clientCert,
		}
		o.applyHostnameCheck(tlsCfg, certPool)
		tlsName := o.tlsConfigName(kubedb.MariaDBTLSConfigCustom, o.db.Namespace, o.db.Name)
		err = sql_driver.RegisterTLSConfig(tlsName, tlsCfg)
		if err != nil {
			return "", err
		}
		tlsConfig = fmt.Sprintf("tls=%s", tlsName)
	}
	connector := fmt.Sprintf("%v:%v@tcp(%s:%d)/%s?%s", user, pass, o.url, 3306, "mysql", o.connParams(tlsConfig))
	return connector, nil
}

func getMariaDBBasicAuth() (string, string) {
	return os.Getenv("MYSQL_ROOT_USERNAME"), os.Getenv("MYSQL_ROOT_PASSWORD")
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
