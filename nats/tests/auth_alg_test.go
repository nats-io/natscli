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

package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/nats-io/nkeys"
)

func setupAuthStore(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("XDG_DATA_HOME", dir)
}

// configValue returns a value from the Configuration section of a rendered operator, account or user
func configValue(t *testing.T, out []byte, key string) string {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, out)
	}
	cfg, ok := doc["Configuration"].(map[string]any)
	if !ok {
		t.Fatalf("no Configuration section in output:\n%s", out)
	}
	v, ok := cfg[key].(string)
	if !ok {
		t.Fatalf("no %q in Configuration:\n%s", key, out)
	}
	return v
}

func expectAlg(t *testing.T, what string, key string, want nkeys.Alg) {
	t.Helper()
	if got := nkeys.Algorithm(key); got != want {
		t.Fatalf("%s %s: expected %v, got %v", what, key, want, got)
	}
}

func operatorSigningKeys(t *testing.T, operator string) []string {
	t.Helper()
	return strings.Fields(string(runNatsCli(t, "auth operator keys list "+operator)))
}

func expectCliError(t *testing.T, contains string, args ...string) {
	t.Helper()
	out, err := runNatsCliCore(t, "", nil, args...)
	if err == nil {
		t.Fatalf("expected %q to fail, got:\n%s", strings.Join(args, " "), out)
	}
	if !strings.Contains(string(out), contains) {
		t.Fatalf("expected %q in output, got:\n%s", contains, out)
	}
}

func TestAuthAlg(t *testing.T) {
	t.Run("operator add defaults to ml-dsa-44", func(t *testing.T) {
		setupAuthStore(t)

		out := runNatsCli(t, "auth operator add O")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA44.String() {
			t.Fatalf("expected ml-dsa-44 operator, got %q", got)
		}
		expectAlg(t, "operator", configValue(t, out, "Subject"), nkeys.AlgMLDSA44)

		sks := operatorSigningKeys(t, "O")
		if len(sks) != 1 {
			t.Fatalf("expected 1 signing key, got %v", sks)
		}
		expectAlg(t, "operator signing key", sks[0], nkeys.AlgMLDSA44)

		out = runNatsCli(t, "auth account info SYSTEM --operator O")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA44.String() {
			t.Fatalf("expected ml-dsa-44 system account, got %q", got)
		}

		out = runNatsCli(t, "auth account add A --operator O --defaults")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA44.String() {
			t.Fatalf("expected ml-dsa-44 account, got %q", got)
		}

		out = runNatsCli(t, "auth user add U A --operator O --defaults")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA44.String() {
			t.Fatalf("expected ml-dsa-44 user, got %q", got)
		}
	})

	t.Run("operator add --alg ed25519 is followed by children", func(t *testing.T) {
		setupAuthStore(t)

		out := runNatsCli(t, "auth operator add O --alg ed25519")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgEd25519.String() {
			t.Fatalf("expected ed25519 operator, got %q", got)
		}
		expectAlg(t, "operator", configValue(t, out, "Subject"), nkeys.AlgEd25519)

		sks := operatorSigningKeys(t, "O")
		if len(sks) != 1 {
			t.Fatalf("expected 1 signing key, got %v", sks)
		}
		expectAlg(t, "operator signing key", sks[0], nkeys.AlgEd25519)

		out = runNatsCli(t, "auth account info SYSTEM --operator O")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgEd25519.String() {
			t.Fatalf("expected ed25519 system account, got %q", got)
		}

		out = runNatsCli(t, "auth account add A --operator O --defaults")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgEd25519.String() {
			t.Fatalf("expected ed25519 account, got %q", got)
		}

		out = runNatsCli(t, "auth user add U A --operator O --defaults")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgEd25519.String() {
			t.Fatalf("expected ed25519 user, got %q", got)
		}

		k := strings.TrimSpace(string(runNatsCli(t, "auth operator keys add O")))
		expectAlg(t, "operator signing key", k, nkeys.AlgEd25519)

		out = runNatsCli(t, "auth account keys add A --unscoped --operator O")
		expectAlg(t, "account signing key", strings.TrimSpace(strings.TrimPrefix(string(out), "Added signing key:")), nkeys.AlgEd25519)

		// a post-quantum key cannot be issued by an ed25519 parent
		expectCliError(t, "post-quantum", "auth", "operator", "keys", "add", "O", "--alg", "mldsa44")
	})

	t.Run("--alg on account, user and signing keys", func(t *testing.T) {
		setupAuthStore(t)

		runNatsCli(t, "auth operator add O")

		out := runNatsCli(t, "auth account add A --operator O --defaults --alg mldsa65")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA65.String() {
			t.Fatalf("expected ml-dsa-65 account, got %q", got)
		}

		out = runNatsCli(t, "auth user add U1 A --operator O --defaults")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgMLDSA65.String() {
			t.Fatalf("expected user to follow account ml-dsa-65, got %q", got)
		}

		out = runNatsCli(t, "auth user add U2 A --operator O --defaults --alg ed25519")
		if got := configValue(t, out, "Algorithm"); got != nkeys.AlgEd25519.String() {
			t.Fatalf("expected ed25519 user, got %q", got)
		}

		out = runNatsCli(t, "auth account keys add A --unscoped --operator O")
		expectAlg(t, "account signing key", strings.TrimSpace(strings.TrimPrefix(string(out), "Added signing key:")), nkeys.AlgMLDSA65)

		out = runNatsCli(t, "auth account keys add A --unscoped --operator O --alg mldsa87")
		expectAlg(t, "account signing key", strings.TrimSpace(strings.TrimPrefix(string(out), "Added signing key:")), nkeys.AlgMLDSA87)

		out = runNatsCli(t, "auth account keys add A role --operator O --alg ed25519")
		var scope map[string]any
		if err := json.Unmarshal(out, &scope); err != nil {
			t.Fatalf("invalid json: %v\n%s", err, out)
		}
		cfg, _ := scope["Config"].(map[string]any)
		key, _ := cfg["Key"].(string)
		expectAlg(t, "scoped signing key", key, nkeys.AlgEd25519)

		k := strings.TrimSpace(string(runNatsCli(t, "auth operator keys add O --alg mldsa87")))
		expectAlg(t, "operator signing key", k, nkeys.AlgMLDSA87)
	})

	t.Run("invalid --alg values", func(t *testing.T) {
		setupAuthStore(t)

		expectCliError(t, "unsupported algorithm", "auth", "operator", "add", "O", "--alg", "rsa")
		expectCliError(t, "not a signing algorithm", "auth", "operator", "add", "O", "--alg", "xwing")

		runNatsCli(t, "auth operator add O")
		expectCliError(t, "not a signing algorithm", "auth", "account", "add", "A", "--operator", "O", "--defaults", "--alg", "x25519")
		runNatsCli(t, "auth account add A --operator O --defaults")
		expectCliError(t, "unsupported algorithm", "auth", "user", "add", "U", "A", "--operator", "O", "--defaults", "--alg", "bogus")
		expectCliError(t, "not a signing algorithm", "auth", "account", "keys", "add", "A", "--unscoped", "--operator", "O", "--alg", "xwing")
		expectCliError(t, "unsupported algorithm", "auth", "operator", "keys", "add", "O", "--alg", "bogus")
	})
}

func TestAuthNkeyGenAlg(t *testing.T) {
	gen := func(t *testing.T, args ...string) string {
		t.Helper()
		out := runNatsCli(t, append([]string{"auth", "nkey", "gen", "--public"}, args...)...)
		lines := strings.Fields(string(out))
		if len(lines) != 2 {
			t.Fatalf("expected seed and public key, got:\n%s", out)
		}
		return lines[1]
	}

	tests := []struct {
		args []string
		want nkeys.Alg
	}{
		{[]string{"user"}, nkeys.AlgMLDSA44},
		{[]string{"operator"}, nkeys.AlgMLDSA44},
		{[]string{"curve"}, nkeys.AlgXWingMLDSA44},
		{[]string{"x25519"}, nkeys.AlgX25519},
		{[]string{"user", "--alg", "ed25519"}, nkeys.AlgEd25519},
		{[]string{"account", "--alg", "mldsa65"}, nkeys.AlgMLDSA65},
		{[]string{"server", "--alg", "ml-dsa-87"}, nkeys.AlgMLDSA87},
		{[]string{"curve", "--alg", "x25519"}, nkeys.AlgX25519},
		{[]string{"curve", "--alg", "xwing"}, nkeys.AlgXWingMLDSA44},
		{[]string{"x25519", "--alg", "x25519"}, nkeys.AlgX25519},
		{[]string{"user", "--alg", "mldsa44", "--entropy", "../main.go"}, nkeys.AlgMLDSA44},
	}

	for _, tc := range tests {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			expectAlg(t, "nkey", gen(t, tc.args...), tc.want)
		})
	}

	// every algorithm's official name, as nkeys prints it, is accepted by --alg
	t.Run("official names", func(t *testing.T) {
		for kind, alg := range map[string]nkeys.Alg{
			"user":    nkeys.AlgEd25519,
			"server":  nkeys.AlgMLDSA44,
			"cluster": nkeys.AlgMLDSA65,
			"account": nkeys.AlgMLDSA87,
			"x25519":  nkeys.AlgX25519,
			"curve":   nkeys.AlgXWingMLDSA44,
		} {
			expectAlg(t, "nkey", gen(t, kind, "--alg", alg.String()), alg)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		expectCliError(t, "unsupported algorithm", "auth", "nkey", "gen", "user", "--alg", "rsa")
		expectCliError(t, "not a signing algorithm", "auth", "nkey", "gen", "user", "--alg", "xwing")
		expectCliError(t, "not a signing algorithm", "auth", "nkey", "gen", "operator", "--alg", "x25519")
		expectCliError(t, "not a curve algorithm", "auth", "nkey", "gen", "curve", "--alg", "ed25519")
		expectCliError(t, "not a curve algorithm", "auth", "nkey", "gen", "curve", "--alg", "mldsa44")
		expectCliError(t, "not valid for x25519 keys", "auth", "nkey", "gen", "x25519", "--alg", "xwing")
	})
}
