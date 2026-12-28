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
	"fmt"
	"strings"

	"github.com/nats-io/nkeys"
)

const (
	signingAlgUsage = "Key algorithm (ed25519, mldsa44, mldsa65, mldsa87)"
	anyAlgUsage     = "Key algorithm (ed25519, mldsa44, mldsa65, mldsa87, x25519, xwing)"
)

// parseKeyAlg parses an algorithm name using nkeys.ParseAlg, which accepts the
// official names and the nsc spellings, ignoring case, space, '-', '_' and '+'
func parseKeyAlg(s string) (nkeys.Alg, error) {
	alg, err := nkeys.ParseAlg(s)
	if err != nil {
		return nkeys.AlgUnknown, fmt.Errorf("unsupported algorithm %q (supported: ed25519, mldsa44, mldsa65, mldsa87, x25519, xwing)", s)
	}
	return alg, nil
}

// parseSigningAlg parses a signing algorithm, an empty s returns defaultAlg
func parseSigningAlg(s string, defaultAlg nkeys.Alg) (nkeys.Alg, error) {
	if strings.TrimSpace(s) == "" {
		return defaultAlg, nil
	}

	alg, err := parseKeyAlg(s)
	if err != nil {
		return nkeys.AlgUnknown, err
	}

	if !alg.CanVerify() {
		return nkeys.AlgUnknown, fmt.Errorf("algorithm %q is not a signing algorithm (supported: ed25519, mldsa44, mldsa65, mldsa87)", s)
	}

	return alg, nil
}

// parseCurveAlg parses a curve algorithm, an empty s returns defaultAlg
func parseCurveAlg(s string, defaultAlg nkeys.Alg) (nkeys.Alg, error) {
	if strings.TrimSpace(s) == "" {
		return defaultAlg, nil
	}

	alg, err := parseKeyAlg(s)
	if err != nil {
		return nkeys.AlgUnknown, err
	}

	switch alg {
	case nkeys.AlgX25519, nkeys.AlgXWingMLDSA44:
		return alg, nil
	default:
		return nkeys.AlgUnknown, fmt.Errorf("algorithm %q is not a curve algorithm (supported: x25519, xwing)", s)
	}
}

// signingAlgOption parses a --alg value for the auth builder, nil when not set so the builder default applies
func signingAlgOption(s string) (*nkeys.Alg, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}

	alg, err := parseSigningAlg(s, nkeys.AlgUnknown)
	if err != nil {
		return nil, err
	}

	return &alg, nil
}
