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

import "testing"

func TestShovelSourceURI(t *testing.T) {
	host := "rmq-spoke-1.demo.svc.slice.local"
	for name, tc := range map[string]struct {
		hostPort, vhost string
		tls             *LinkTLS
		want            string
	}{
		"plaintext": {
			hostPort: host + ":5672", vhost: "/",
			want: "amqp://kubedb-dcdr-link:p%40ss@" + host + ":5672/%2F",
		},
		"tls": {
			hostPort: host + ":5671", vhost: "orders",
			tls:  &LinkTLS{CAFile: "/var/private/ssl/ca.crt"},
			want: "amqps://kubedb-dcdr-link:p%40ss@" + host + ":5671/orders?cacertfile=%2Fvar%2Fprivate%2Fssl%2Fca.crt&server_name_indication=" + host + "&verify=verify_peer",
		},
	} {
		if got := ShovelSourceURI("kubedb-dcdr-link", "p@ss", tc.hostPort, tc.vhost, tc.tls); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", name, got, tc.want)
		}
	}
}

func TestShovelLocalURI(t *testing.T) {
	if got, want := ShovelLocalURI("u", "p", "/"), "amqp://u:p@localhost:5672/%2F"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

func TestManagementTLSTransportRejectsEmptyCA(t *testing.T) {
	if _, err := ManagementTLSTransport([]byte("not a pem")); err == nil {
		t.Fatal("want an error for a PEM without a certificate")
	}
}
