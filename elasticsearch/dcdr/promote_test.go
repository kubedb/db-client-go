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
	"reflect"
	"testing"
)

// fakeCCR implements the handful of CCRClient methods PromoteLocal uses. Embedding CCRClient leaves
// every other method nil, so an unexpected call panics (a useful test guard).
type fakeCCR struct {
	CCRClient
	followers   []FollowerInfo
	followAfter []FollowerInfo // FollowInfo result after Promote (the verify read)
	remotes     map[string]RemoteClusterInfo
	indices     []IndexInfo
	followCalls int

	deletedRemotes []string
	paused         []string
	promoted       []string
	opened         []string
}

func (f *fakeCCR) FollowInfo(context.Context) ([]FollowerInfo, error) {
	f.followCalls++
	if f.followCalls == 1 {
		return f.followers, nil
	}
	return f.followAfter, nil
}

func (f *fakeCCR) RemoteInfo(context.Context) (map[string]RemoteClusterInfo, error) {
	return f.remotes, nil
}

func (f *fakeCCR) DeleteRemoteCluster(_ context.Context, alias string) error {
	f.deletedRemotes = append(f.deletedRemotes, alias)
	return nil
}

func (f *fakeCCR) PauseFollow(_ context.Context, index string) error {
	f.paused = append(f.paused, index)
	return nil
}

func (f *fakeCCR) Promote(_ context.Context, indices []string) ([]string, error) {
	f.promoted = append(f.promoted, indices...)
	return nil, nil
}
func (f *fakeCCR) ListUserIndices(context.Context) ([]IndexInfo, error) { return f.indices, nil }
func (f *fakeCCR) OpenIndices(_ context.Context, indices []string) error {
	f.opened = append(f.opened, indices...)
	return nil
}

func TestPromoteLocal_NoFollowers_ReopensClosed(t *testing.T) {
	f := &fakeCCR{
		indices: []IndexInfo{
			{Name: "orders", Closed: true},                     // reopen
			{Name: "open-idx", Closed: false},                  // skip (open)
			{Name: ".kibana", Closed: true},                    // skip (not protected)
			{Name: "follower-x", Closed: true, Follower: true}, // skip (still a follower)
		},
	}
	promoted, _, err := PromoteLocal(context.Background(), f, DistributionElasticStack)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(promoted) != 0 {
		t.Fatalf("promoted = %v, want none", promoted)
	}
	if !reflect.DeepEqual(f.opened, []string{"orders"}) {
		t.Fatalf("opened = %v, want [orders]", f.opened)
	}
}

func TestPromoteLocal_Elastic_DetachesPausesPromotes(t *testing.T) {
	f := &fakeCCR{
		followers: []FollowerInfo{
			{FollowerIndex: "b", RemoteCluster: "dc-a", Status: "active"},
			{FollowerIndex: "a", RemoteCluster: "dc-a", Status: "paused"},
		},
		followAfter: nil, // all converted
		remotes:     map[string]RemoteClusterInfo{"dc-a": {}},
	}
	promoted, _, err := PromoteLocal(context.Background(), f, DistributionElasticStack)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !reflect.DeepEqual(f.deletedRemotes, []string{"dc-a"}) {
		t.Fatalf("deletedRemotes = %v, want [dc-a]", f.deletedRemotes)
	}
	if !reflect.DeepEqual(f.paused, []string{"b"}) { // only the active follower is paused
		t.Fatalf("paused = %v, want [b]", f.paused)
	}
	if !reflect.DeepEqual(f.promoted, []string{"a", "b"}) { // sorted
		t.Fatalf("promoted = %v, want [a b]", f.promoted)
	}
	if !reflect.DeepEqual(promoted, []string{"a", "b"}) {
		t.Fatalf("returned promoted = %v, want [a b]", promoted)
	}
}

func TestPromoteLocal_OpenSearch_DoesNotPause(t *testing.T) {
	f := &fakeCCR{
		followers: []FollowerInfo{{FollowerIndex: "a", RemoteCluster: "dc-a", Status: "active"}},
		remotes:   map[string]RemoteClusterInfo{"dc-a": {}},
	}
	if _, _, err := PromoteLocal(context.Background(), f, DistributionOpenSearch); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(f.paused) != 0 {
		t.Fatalf("OpenSearch should not PauseFollow; paused = %v", f.paused)
	}
}

func TestPromoteLocal_StillFollowerAfterPromote_Errors(t *testing.T) {
	f := &fakeCCR{
		followers:   []FollowerInfo{{FollowerIndex: "a", RemoteCluster: "dc-a", Status: "paused"}},
		followAfter: []FollowerInfo{{FollowerIndex: "a", RemoteCluster: "dc-a", Status: "paused"}},
		remotes:     map[string]RemoteClusterInfo{"dc-a": {}},
	}
	if _, _, err := PromoteLocal(context.Background(), f, DistributionElasticStack); err == nil {
		t.Fatal("expected an error when an index is still a follower after unfollow")
	}
}
