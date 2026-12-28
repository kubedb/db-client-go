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

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRestClientStateRecovered(t *testing.T) {
	for name, tc := range map[string]struct {
		body string
		want bool
	}{
		"recovered":     {`{}`, true},
		"other blocks":  {`{"blocks":{"global":{"2":{"description":"no master"}}}}`, true},
		"not recovered": {`{"blocks":{"global":{"1":{"description":"state not recovered / initialized"}}}}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/_cluster/state/blocks" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("content-type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c, err := NewRestClient(RestOptions{Endpoint: srv.URL})
			if err != nil {
				t.Fatal(err)
			}
			got, err := c.StateRecovered(context.Background())
			if err != nil || got != tc.want {
				t.Fatalf("StateRecovered = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestPutDocIfVersion(t *testing.T) {
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.URL.RawQuery)
		switch {
		case r.URL.Query().Get("if_seq_no") == "7":
			w.WriteHeader(http.StatusConflict)
		default:
			_, _ = w.Write([]byte(`{"_seq_no":8,"_primary_term":2}`))
		}
	}))
	defer srv.Close()
	c, err := NewRestClient(RestOptions{Endpoint: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	ver, err := c.PutDocIfVersion(context.TODO(), "i", "d", map[string]int{}, nil)
	if err != nil || *ver != (DocVersion{SeqNo: 8, PrimaryTerm: 2}) {
		t.Fatalf("create: %v %v", ver, err)
	}
	if _, err := c.PutDocIfVersion(context.TODO(), "i", "d", map[string]int{}, &DocVersion{SeqNo: 7, PrimaryTerm: 2}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale write: %v, want ErrVersionConflict", err)
	}
	if got[0] != "op_type=create&refresh=true" || got[1] != "if_primary_term=2&if_seq_no=7&refresh=true" {
		t.Fatalf("queries %q", got)
	}
}
