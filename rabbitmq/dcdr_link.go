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

package rabbitmq

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/url"
	"time"

	rmqhttp "github.com/michaelklishin/rabbit-hole/v3"
)

// LinkTLS makes the cross-DC link verify the remote data center over TLS.
type LinkTLS struct {
	// CAFile is the CA bundle as the broker sees it: a shovel runs inside the broker, so the
	// path is resolved there, not where the URI is built.
	CAFile string
}

// ShovelSourceURI is the URI a DC-DR shovel consumes the remote data center from; hostPort is the
// remote AMQP endpoint. With tls the shovel connects over amqps and verifies the remote
// certificate chain and hostname. The hub and the coordinator both declare shovels and compare
// them by URI, so both must build them here.
func ShovelSourceURI(user, password, hostPort, vhost string, tls *LinkTLS) string {
	u := amqpURL(user, password, hostPort, vhost)
	if tls != nil {
		host, _, err := net.SplitHostPort(hostPort)
		if err != nil {
			host = hostPort
		}
		u.Scheme = "amqps"
		u.RawQuery = url.Values{
			"cacertfile":             {tls.CAFile},
			"verify":                 {"verify_peer"},
			"server_name_indication": {host},
		}.Encode()
	}
	return u.String()
}

// ShovelLocalURI is the URI a DC-DR shovel publishes into its own cluster with, over loopback.
func ShovelLocalURI(user, password, vhost string) string {
	u := amqpURL(user, password, "localhost:5672", vhost)
	return u.String()
}

func amqpURL(user, password, hostPort, vhost string) *url.URL {
	// url.URL escapes "/" in a path only through RawPath.
	return &url.URL{
		Scheme:  "amqp",
		User:    url.UserPassword(user, password),
		Host:    hostPort,
		Path:    "/" + vhost,
		RawPath: "/" + url.PathEscape(vhost),
	}
}

// ManagementTLSTransport returns a transport that verifies the management API against caPEM.
func ManagementTLSTransport(caPEM []byte) (*http.Transport, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("no CA certificate in the given PEM")
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	return tr, nil
}

// NewManagementTLSClient is NewManagementClient over https, verifying the server against caPEM.
func NewManagementTLSClient(endpoint, username, password string, timeout time.Duration, caPEM []byte) (*ManagementClient, error) {
	tr, err := ManagementTLSTransport(caPEM)
	if err != nil {
		return nil, err
	}
	c, err := rmqhttp.NewTLSClient(endpoint, username, password, tr)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = ManagementDefaultTimeout
	}
	c.SetTimeout(timeout)
	return &ManagementClient{Client: c}, nil
}
