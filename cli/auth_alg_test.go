// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cli

import (
	"testing"

	"github.com/nats-io/nkeys"
)

func TestParseSigningAlg(t *testing.T) {
	for in, want := range map[string]nkeys.Alg{
		"":          nkeys.AlgMLDSA44,
		"ed25519":   nkeys.AlgEd25519,
		"ED25519":   nkeys.AlgEd25519,
		"mldsa44":   nkeys.AlgMLDSA44,
		"ml-dsa-44": nkeys.AlgMLDSA44,
		"mldsa65":   nkeys.AlgMLDSA65,
		"ml-dsa-87": nkeys.AlgMLDSA87,
	} {
		got, err := parseSigningAlg(in, nkeys.AlgMLDSA44)
		if err != nil {
			t.Fatalf("%q: unexpected error: %v", in, err)
		}
		if got != want {
			t.Fatalf("%q: expected %v, got %v", in, want, got)
		}
	}

	for _, in := range []string{"x25519", "xwing", "rsa"} {
		if _, err := parseSigningAlg(in, nkeys.AlgMLDSA44); err == nil {
			t.Fatalf("%q: expected error", in)
		}
	}
}

func TestParseCurveAlg(t *testing.T) {
	for in, want := range map[string]nkeys.Alg{
		"":                nkeys.AlgXWingMLDSA44,
		"x25519":          nkeys.AlgX25519,
		"xwing":           nkeys.AlgXWingMLDSA44,
		"x-wing":          nkeys.AlgXWingMLDSA44,
		"xwing-ml-dsa-44": nkeys.AlgXWingMLDSA44,
	} {
		got, err := parseCurveAlg(in, nkeys.AlgXWingMLDSA44)
		if err != nil {
			t.Fatalf("%q: unexpected error: %v", in, err)
		}
		if got != want {
			t.Fatalf("%q: expected %v, got %v", in, want, got)
		}
	}

	for _, in := range []string{"ed25519", "mldsa44", "rsa"} {
		if _, err := parseCurveAlg(in, nkeys.AlgXWingMLDSA44); err == nil {
			t.Fatalf("%q: expected error", in)
		}
	}
}

func TestSigningAlgOption(t *testing.T) {
	alg, err := signingAlgOption("")
	if err != nil || alg != nil {
		t.Fatalf("expected nil option for empty value, got %v, %v", alg, err)
	}

	alg, err = signingAlgOption("ed25519")
	if err != nil || alg == nil || *alg != nkeys.AlgEd25519 {
		t.Fatalf("expected ed25519 option, got %v, %v", alg, err)
	}

	if _, err = signingAlgOption("xwing"); err == nil {
		t.Fatal("expected error for curve algorithm")
	}
}

func TestNkeyAlgForType(t *testing.T) {
	for _, tc := range []struct {
		keyType string
		alg     string
		want    nkeys.Alg
		err     bool
	}{
		{"user", "", nkeys.AlgMLDSA44, false},
		{"operator", "ed25519", nkeys.AlgEd25519, false},
		{"curve", "", nkeys.AlgXWingMLDSA44, false},
		{"curve", "x25519", nkeys.AlgX25519, false},
		{"x25519", "", nkeys.AlgX25519, false},
		{"x25519", "xwing", nkeys.AlgUnknown, true},
		{"user", "xwing", nkeys.AlgUnknown, true},
		{"curve", "mldsa44", nkeys.AlgUnknown, true},
	} {
		c := &authNKCommand{keyType: tc.keyType, alg: tc.alg}
		prefix, err := c.preForType(tc.keyType)
		if err != nil {
			t.Fatalf("%s: %v", tc.keyType, err)
		}
		got, err := c.algForType(prefix)
		if tc.err {
			if err == nil {
				t.Fatalf("%s --alg %s: expected error", tc.keyType, tc.alg)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s --alg %s: unexpected error: %v", tc.keyType, tc.alg, err)
		}
		if got != tc.want {
			t.Fatalf("%s --alg %s: expected %v, got %v", tc.keyType, tc.alg, tc.want, got)
		}
	}
}
