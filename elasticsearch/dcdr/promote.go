/*
Copyright AppsCode Inc. and Contributors

Licensed under the AppsCode Community License 1.0.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://github.com/appscode/licenses/raw/1.0.0/AppsCode-Community-1.0.0.md

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package dcdr

import (
	"context"
	"fmt"
	"net/http"
	"sort"
)

// PromoteLocal converts every cross data center CCR follower on THIS cluster into a writable
// leader index. It is the data-center-local half of a DC-DR promotion: the elasticsearch-coordinator
// calls it on its own pod when the marker names its data center, so a data center becomes writable on
// the marker alone, without the hub orchestrator in the provisioner. The hub's promote path
// (pkg/dcdr/promote.go) does the same mechanics with a cross-DC data-loss gate and journaling; this
// is the gate-free, marker-only variant.
//
// It is idempotent and resumable: with no followers it only reopens any index a previous,
// interrupted promotion left closed, then returns. Promotion is irreversible, so the caller must
// ensure a single driver per data center (the coordinator gates it on this pod being the elected
// master, mirroring how the Postgres coordinator promotes only on the raft leader).
//
// Every remote cluster is detached first (DeleteRemoteCluster) so an unfollow never hangs on an
// unreachable old leader and the promoted data center stops pulling from any old leader; the hub
// re-establishes following on the standby data centers later (ensureFollowing). This is marker-only:
// it does not gate on replication lag, so writes the old active acknowledged but did not replicate
// are the documented bounded loss of asynchronous CCR.
func PromoteLocal(ctx context.Context, ccr CCRClient, dist Distribution) (promoted, leaseRemovalFailed []string, err error) {
	followers, err := ccr.FollowInfo(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(followers) == 0 {
		// A promotion interrupted after convert can leave indices closed; finish it.
		return nil, nil, reopenConverted(ctx, ccr)
	}

	// Detach every remote so an unfollow cannot hang on an unreachable old leader and this data
	// center stops following anyone once it is active. Deleting a missing remote is a no-op.
	remotes, err := ccr.RemoteInfo(ctx)
	if err != nil {
		return nil, nil, err
	}
	for alias := range remotes {
		if err := ccr.DeleteRemoteCluster(ctx, alias); err != nil {
			return nil, nil, fmt.Errorf("detach remote %s: %w", alias, err)
		}
	}

	// Elastic CCR only unfollows paused followers; OpenSearch stops them in place.
	if dist == DistributionElasticStack {
		for _, f := range followers {
			if f.Status == "active" {
				if err := ccr.PauseFollow(ctx, f.FollowerIndex); err != nil {
					return nil, nil, fmt.Errorf("pause_follow %s: %w", f.FollowerIndex, err)
				}
			}
		}
	}

	names := make([]string, 0, len(followers))
	for _, f := range followers {
		names = append(names, f.FollowerIndex)
	}
	sort.Strings(names)

	leaseRemovalFailed, err = ccr.Promote(ctx, names)
	if err != nil {
		return nil, nil, fmt.Errorf("promote: %w", err)
	}

	// Verify: none of the indices is still a follower.
	left, err := ccr.FollowInfo(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("verify promotion: %w", err)
	}
	still := make(map[string]bool, len(left))
	for _, f := range left {
		still[f.FollowerIndex] = true
	}
	for _, n := range names {
		if still[n] {
			return nil, nil, fmt.Errorf("index %s is still a follower after unfollow", n)
		}
	}
	if err := reopenConverted(ctx, ccr); err != nil {
		return names, leaseRemovalFailed, err
	}
	return names, leaseRemovalFailed, nil
}

// reopenConverted reopens any non-follower protected index this cluster left closed, which a
// promotion interrupted between convert and reopen can produce.
func reopenConverted(ctx context.Context, ccr CCRClient) error {
	idx, err := ccr.ListUserIndices(ctx)
	if err != nil {
		return err
	}
	var closed []string
	for _, ix := range idx {
		if ix.Closed && !ix.Follower && IsProtectedIndex(ix.Name) {
			closed = append(closed, ix.Name)
		}
	}
	if len(closed) == 0 {
		return nil
	}
	return ccr.OpenIndices(ctx, closed)
}

// ElectedMasterNode returns the name of this cluster's elected master node (the Elasticsearch node
// name, which defaults to the pod name). The elasticsearch-coordinator compares it to its own
// POD_NAME so the irreversible local promotion runs from exactly one pod per data center — the
// elected master promotes its own data center — the way the Postgres coordinator promotes only on
// the raft leader. Works on Elasticsearch 7/8/9 and OpenSearch 2.x.
func (c *RestClient) ElectedMasterNode(ctx context.Context) (string, error) {
	var out []struct {
		Node string `json:"node"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/_cat/master?format=json&h=node", nil, &out); err != nil {
		return "", err
	}
	if len(out) == 0 || out[0].Node == "" {
		return "", fmt.Errorf("cluster has no elected master")
	}
	return out[0].Node, nil
}
