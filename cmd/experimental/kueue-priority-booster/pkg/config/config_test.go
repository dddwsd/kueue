/*
Copyright The Kubernetes Authors.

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

package config

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
)

func TestParseOrdering(t *testing.T) {
	cases := map[string]struct {
		ordering TimeSharingOrdering
		want     TimeSharingOrdering
		wantErr  error
	}{
		"unset defaults to DefaultOrder": {
			ordering: "",
			want:     DefaultOrder,
		},
		"DefaultOrder": {
			ordering: DefaultOrder,
			want:     DefaultOrder,
		},
		"RoundRobin": {
			ordering: RoundRobin,
			want:     RoundRobin,
		},
		"invalid value": {
			ordering: "Fifo",
			wantErr:  cmpopts.AnyError,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := Default()
			cfg.TimeSharing.Ordering = tc.ordering
			got, err := Parse(cfg)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("Unexpected error (-want,+got):\n%s", diff)
			}
			if err != nil {
				return
			}
			if diff := cmp.Diff(tc.want, got.Ordering); diff != "" {
				t.Errorf("Unexpected ordering (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestDefaultOrdering(t *testing.T) {
	if diff := cmp.Diff(DefaultOrder, Default().TimeSharing.Ordering); diff != "" {
		t.Errorf("Unexpected Default().TimeSharing.Ordering (-want,+got):\n%s", diff)
	}
}
