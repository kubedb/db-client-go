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

package dcdr

// RestClient is a minimal authenticated REST transport to one Elasticsearch or OpenSearch
// cluster, shared by the hub DC-DR orchestrator and the spoke fence agent. It deliberately
// avoids the version-specific go-elasticsearch clients: the CCR and index-admin APIs used here
// are the same on 7.x, 8.x and 9.x. It satisfies Performer, so it also backs the CCRClient.

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// dialTimeout bounds the TCP connect to a cluster.
const dialTimeout = 5 * time.Second

// DefaultRequestTimeout bounds one REST request to a DC's cluster. It is generous: a promotion
// detaches unreachable leaders first, so no single call legitimately runs longer, while a DC that
// black-holes traffic now fails a call instead of holding it until the pass deadline.
const DefaultRequestTimeout = 60 * time.Second

// Distribution names the engine behind a RestClient, as in ElasticsearchVersion.spec.distribution
// for the two engines DC-DR supports.
type Distribution string

const (
	DistributionElasticStack Distribution = "ElasticStack"
	DistributionOpenSearch   Distribution = "OpenSearch"
)

// RestClient talks to one Elasticsearch or OpenSearch cluster with basic auth.
type RestClient struct {
	base     *url.URL
	mu       sync.RWMutex // guards username and password, which SetCredentials replaces
	username string
	password string
	hc       *http.Client
	distro   Distribution
	osRoles  OpenSearchReplicationOptions
}

// RestOptions configures a RestClient.
type RestOptions struct {
	// Endpoint is scheme://host:port of the cluster's REST listener.
	Endpoint string
	Username string
	Password string
	// CACert, when set, is the PEM CA bundle that signed the cluster's HTTP certificate.
	CACert []byte
	// InsecureSkipVerify disables TLS verification (test environments only).
	InsecureSkipVerify bool
	// Timeout bounds each request; zero relies on the request context.
	Timeout time.Duration
	// Distribution selects the replication API; empty means Elastic Stack.
	Distribution Distribution
	// OpenSearchReplication sets the use_roles of OpenSearch replication; leave it empty when
	// the security plugin is disabled.
	OpenSearchReplication OpenSearchReplicationOptions
}

// NewRestClient builds a RestClient.
func NewRestClient(o RestOptions) (*RestClient, error) {
	u, err := url.Parse(strings.TrimRight(o.Endpoint, "/"))
	if err != nil {
		return nil, fmt.Errorf("invalid Elasticsearch endpoint %q: %w", o.Endpoint, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("invalid Elasticsearch endpoint %q: scheme must be http or https", o.Endpoint)
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// A partitioned DC drops packets instead of refusing connections, so the default 30s dial
	// timeout made every hub pass wait 30s on it and delayed failover by several passes.
	tr.DialContext = (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext
	if u.Scheme == "https" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: o.InsecureSkipVerify} // nolint:gosec
		if len(o.CACert) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(o.CACert) {
				return nil, fmt.Errorf("invalid CA certificate for %s", o.Endpoint)
			}
			cfg.RootCAs = pool
		}
		tr.TLSClientConfig = cfg
	}
	// Timeout caps each request; context deadlines still apply below it.
	return &RestClient{
		base: u, username: o.Username, password: o.Password,
		hc:     &http.Client{Transport: tr, Timeout: o.Timeout},
		distro: o.Distribution, osRoles: o.OpenSearchReplication,
	}, nil
}

// Endpoint returns the cluster endpoint.
func (c *RestClient) Endpoint() string { return c.base.String() }

// Perform sends req to the cluster, resolving its path against the endpoint. It satisfies
// Performer, so a RestClient also backs the CCRClient.
func (c *RestClient) Perform(req *http.Request) (*http.Response, error) {
	u := *c.base
	u.Path = strings.TrimRight(c.base.Path, "/") + req.URL.Path
	u.RawQuery = req.URL.RawQuery
	req.URL = &u
	req.Host = u.Host
	if user, pass := c.credentials(); user != "" {
		req.SetBasicAuth(user, pass)
	}
	return c.hc.Do(req)
}

// SetCredentials replaces the basic-auth credentials of later requests, for a long-running client
// whose password is rotated.
func (c *RestClient) SetCredentials(username, password string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.username, c.password = username, password
}

func (c *RestClient) credentials() (string, string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.username, c.password
}

// CCR returns the cross-cluster replication client for this cluster: Elastic CCR, or the
// OpenSearch replication plugin.
func (c *RestClient) CCR() CCRClient {
	if c.distro == DistributionOpenSearch {
		return NewOpenSearchReplicationClient(c, c.osRoles)
	}
	return NewCCRClient(c)
}

// Distribution returns the engine this client was built for.
func (c *RestClient) Distribution() Distribution {
	if c.distro == "" {
		return DistributionElasticStack
	}
	return c.distro
}

// DetectDistribution asks the cluster which engine it runs (GET /, version.distribution).
func (c *RestClient) DetectDistribution(ctx context.Context) (Distribution, error) {
	var out struct {
		Version struct {
			Distribution string `json:"distribution"`
		} `json:"version"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/", nil, &out); err != nil {
		return "", err
	}
	if out.Version.Distribution == "opensearch" {
		return DistributionOpenSearch, nil
	}
	return DistributionElasticStack, nil
}

func (c *RestClient) do(ctx context.Context, method, path string, body any, out any) (int, error) {
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, path, rdr)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.Perform(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close() // nolint:errcheck
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return res.StatusCode, err
	}
	if res.StatusCode == http.StatusNotFound {
		return res.StatusCode, nil
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return res.StatusCode, fmt.Errorf("%s %s: elasticsearch returned %d: %s", method, path, res.StatusCode, truncate(string(raw), 400))
	}
	if out != nil && len(raw) > 0 {
		return res.StatusCode, json.Unmarshal(raw, out)
	}
	return res.StatusCode, nil
}

// DocVersion identifies one version of a document, for writes that must not overwrite a
// concurrent change (optimistic concurrency control).
type DocVersion struct {
	SeqNo       int64 `json:"_seq_no"`
	PrimaryTerm int64 `json:"_primary_term"`
}

// ErrVersionConflict means the document changed after it was read.
var ErrVersionConflict = errors.New("document changed since it was read")

// GetDoc reads a document's _source into out. found is false for a missing index or document.
func (c *RestClient) GetDoc(ctx context.Context, index, id string, out any) (bool, error) {
	ver, err := c.GetDocVersion(ctx, index, id, out)
	return ver != nil, err
}

// GetDocVersion is GetDoc that also returns the version to pass to PutDocIfVersion; the version is
// nil for a missing index or document.
func (c *RestClient) GetDocVersion(ctx context.Context, index, id string, out any) (*DocVersion, error) {
	var res struct {
		DocVersion
		Found  bool            `json:"found"`
		Source json.RawMessage `json:"_source"`
	}
	status, err := c.do(ctx, http.MethodGet, "/"+url.PathEscape(index)+"/_doc/"+url.PathEscape(id), nil, &res)
	if err != nil || status == http.StatusNotFound || !res.Found {
		return nil, err
	}
	return &res.DocVersion, json.Unmarshal(res.Source, out)
}

// PutDoc writes a document and refreshes so the next GetDoc sees it.
func (c *RestClient) PutDoc(ctx context.Context, index, id string, v any) error {
	_, err := c.do(ctx, http.MethodPut, docPath(index, id)+"?refresh=true", v, nil)
	return err
}

// PutDocIfVersion writes a document only if it is still at ver, or, for a nil ver, only if it does
// not exist yet. It returns the new version, or ErrVersionConflict.
func (c *RestClient) PutDocIfVersion(ctx context.Context, index, id string, v any, ver *DocVersion) (*DocVersion, error) {
	q := url.Values{"refresh": {"true"}}
	if ver == nil {
		q.Set("op_type", "create")
	} else {
		q.Set("if_seq_no", strconv.FormatInt(ver.SeqNo, 10))
		q.Set("if_primary_term", strconv.FormatInt(ver.PrimaryTerm, 10))
	}
	var out DocVersion
	status, err := c.do(ctx, http.MethodPut, docPath(index, id)+"?"+q.Encode(), v, &out)
	if status == http.StatusConflict {
		return nil, ErrVersionConflict
	}
	if err != nil {
		return nil, err
	}
	return &out, nil
}

func docPath(index, id string) string {
	return "/" + url.PathEscape(index) + "/_doc/" + url.PathEscape(id)
}

// DeleteDoc deletes a document; a missing document or index is not an error.
func (c *RestClient) DeleteDoc(ctx context.Context, index, id string) error {
	_, err := c.do(ctx, http.MethodDelete, docPath(index, id)+"?refresh=true", nil, nil)
	return err
}

// DeleteIndices deletes the named indices. Missing indices are ignored.
func (c *RestClient) DeleteIndices(ctx context.Context, indices []string) error {
	if len(indices) == 0 {
		return nil
	}
	esc := make([]string, len(indices))
	for i, ix := range indices {
		esc[i] = url.PathEscape(ix)
	}
	_, err := c.do(ctx, http.MethodDelete, "/"+strings.Join(esc, ",")+"?ignore_unavailable=true", nil, nil)
	return err
}

// NumberOfNodes returns number_of_nodes from GET /_cluster/health.
func (c *RestClient) NumberOfNodes(ctx context.Context) (int32, error) {
	var out struct {
		NumberOfNodes int32 `json:"number_of_nodes"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/_cluster/health", nil, &out); err != nil {
		return 0, err
	}
	return out.NumberOfNodes, nil
}

// SetUserPassword changes user's password on this cluster's security realm. It branches on the
// distribution: Elastic Stack uses the x-pack security API (POST /_security/user/<user>/_password),
// OpenSearch the security plugin's internal-users API (PATCH /_plugins/_security/api/internalusers/
// <user>). The caller must be authenticated as a user able to manage security (the admin user).
// The security realm does not replicate across DC-DR data centers (the .security /
// .opendistro_security index is per cluster), so a credential rotation has to call this on every
// member DC's cluster.
func (c *RestClient) SetUserPassword(ctx context.Context, user, password string) error {
	u := url.PathEscape(user)
	if c.Distribution() == DistributionOpenSearch {
		body := []map[string]string{{"op": "replace", "path": "/password", "value": password}}
		_, err := c.do(ctx, http.MethodPatch, "/_plugins/_security/api/internalusers/"+u, body, nil)
		return err
	}
	body := map[string]string{"password": password}
	_, err := c.do(ctx, http.MethodPost, "/_security/user/"+u+"/_password", body, nil)
	return err
}

// ClusterHealth returns the cluster's health status (green, yellow, red) and node count.
func (c *RestClient) ClusterHealth(ctx context.Context) (string, int32, error) {
	var out struct {
		Status        string `json:"status"`
		NumberOfNodes int32  `json:"number_of_nodes"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/_cluster/health", nil, &out); err != nil {
		return "", 0, err
	}
	return out.Status, out.NumberOfNodes, nil
}

// StateRecovered reports whether the cluster has recovered its cluster state. After a full
// restart of its master-eligible nodes a cluster carries the global "state not recovered" block
// (id 1) until the state is restored; until then index listings come back empty instead of
// failing, which must not be read as "the cluster has no indices".
func (c *RestClient) StateRecovered(ctx context.Context) (bool, error) {
	var out struct {
		Blocks struct {
			Global map[string]json.RawMessage `json:"global"`
		} `json:"blocks"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/_cluster/state/blocks", nil, &out); err != nil {
		return false, err
	}
	_, blocked := out.Blocks.Global["1"]
	return !blocked, nil
}

// ProbeWrite writes and deletes a probe document in index, proving the cluster accepts writes
// there.
func (c *RestClient) ProbeWrite(ctx context.Context, index string) error {
	if err := c.PutDoc(ctx, index, "write-probe", map[string]any{"at": time.Now().UTC().Format(time.RFC3339)}); err != nil {
		return err
	}
	return c.DeleteDoc(ctx, index, "write-probe")
}

// This file holds the DC-DR index protocol: the documents the hub orchestrator writes into, and
// the spoke fence agent reads from, each DC's own cluster (in index DCDRIndex). Both the KubeDB
// Elasticsearch operator and the es-coordinator (which runs the fence) read and write these, so
// the contract lives here beside the RestClient that carries it.

const (
	// DCDRIndex is the index, on each DC's own cluster, where the fence agent records what it
	// blocked (FenceStateDocID) and the hub records a planned switchover (SwitchoverStateDocID).
	DCDRIndex = "kubedb-dcdr"
	// FenceStateDocID records which indices the fence agent blocked, so it only lifts its own
	// blocks.
	FenceStateDocID = "fence-state"
	// SwitchoverStateDocID is the doc id of SwitchoverState in DCDRIndex.
	SwitchoverStateDocID = "switchover"

	// FenceAutoCreateValue is the action.auto_create_index value a fenced DC uses: KubeDB's own
	// indices may still be created (health check), every other index may not.
	FenceAutoCreateValue = "+kubedb-*,-*"
)

// IsProtectedIndex reports whether a user index name takes part in DC-DR replication: it is not a
// system/hidden index (leading ".") and not a per-cluster KubeDB index ("kubedb-" prefix).
func IsProtectedIndex(name string) bool {
	if len(name) == 0 {
		return false
	}
	if name[0] == '.' {
		return false
	}
	const kubedb = "kubedb-"
	if len(name) >= len(kubedb) && name[:len(kubedb)] == kubedb {
		return false
	}
	return true
}

// FenceState is the fence agent's own record (index DCDRIndex, doc FenceStateDocID): which
// indices it write-blocked and the auto-create setting it replaced, so it lifts only its own
// blocks when it opens writes again.
type FenceState struct {
	Fenced         bool      `json:"fenced"`
	Reason         string    `json:"reason,omitempty"`
	BlockedIndices []string  `json:"blockedIndices,omitempty"`
	AutoCreateSet  bool      `json:"autoCreateSet,omitempty"`
	PrevAutoCreate string    `json:"prevAutoCreate,omitempty"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

// SwitchoverState is written by the hub into the active DC's cluster while a planned switchover
// holds its leader indices write-blocked, so an abort lifts exactly those blocks.
type SwitchoverState struct {
	TargetDC       string    `json:"targetDC"`
	BlockedIndices []string  `json:"blockedIndices,omitempty"`
	Drained        bool      `json:"drained"`
	UpdatedAt      time.Time `json:"updatedAt"`
}
