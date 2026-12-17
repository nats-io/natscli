// Copyright 2025 The NATS Authors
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
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jsm.go"
	"github.com/nats-io/jsm.go/audit/archive"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/natscli/internal/scaffold"
)

const sysUserCreds = "--user=sys --password=pass"

func TestServerAccount(t *testing.T) {
	t.Run("info action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server account info SYS", srv.ClientURL(), sysUserCreds)))

			expected := map[string]any{
				"Details": map[string]any{
					"Complete":       "true",
					"Expired":        "false",
					"JetStream":      "false",
					"System Account": "true",
					"Tag":            "SYS",
					"Updated":        `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}.*`,
				},
				"Exports": map[string]any{
					"Response Type":   `Streamed|Singleton`,
					"Subject":         `\$JS.*|\$SYS.*`,
					"Tokens Required": "false",
					"Type":            "service",
				},
				"Header": `Account information for account SYS`,
				"Imports": map[string]any{
					"Sharing":  "true",
					"Subject":  `\$SYS\.REQ\.USER\.INFO from subject \$SYS\.REQ\.USER\.SYS\.INFO in account SYS`,
					"Tracking": "false",
					"Type":     "service",
				},
			}

			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("purge action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server account purge SYS --force", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Purge operation on account SYS initiated") {
				t.Errorf("Failed to start purge: %s", output)
			}
			return nil
		})
	})
}

func TestServerCheck(t *testing.T) {
	t.Run("connection action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server check connection --format=json", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "connections",
				"check_name":  "Connection",
				"ok": []any{
					`connected to nats://0\.0\.0\.0:\d+ in \d+\.\d+|rtt time \d+|round trip took \d+\.\d+s`,
				},
				"perf_data": []any{
					map[string]any{
						"name":     "connect_time",
						"value":    `0(\.\d+)?`,
						"warning":  `0(\.\d+)?`,
						"critical": `\d+`,
						"unit":     "s",
					},
					map[string]any{
						"name":     "rtt",
						"value":    `0(\.\d+)?`,
						"warning":  `0(\.\d+)?`,
						"critical": `\d+`,
						"unit":     "s",
					},
					map[string]any{
						"name":     "request_time",
						"value":    `0(\.\d+)?`,
						"warning":  `0(\.\d+)?`,
						"critical": `\d+`,
						"unit":     "s",
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("stream action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {

			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check stream --stream=TEST_STREAM --format=json", srv.ClientURL())))

			expected := map[string]any{
				"status":      "OK",
				"check_suite": "stream",
				"check_name":  "TEST_STREAM",
				"ok": []any{
					"0 sources",
				},
				"perf_data": []any{
					map[string]any{
						"name":     "sources",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("stream action with last message thresholds", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}

			cmd := fmt.Sprintf("--server='%s' server check stream --stream=TEST_STREAM --last-msg-warn=1m --last-msg-critical=1h --format=json", srv.ClientURL())

			// a critical check exits non-zero, which go run reports after the JSON
			output, _ := runNatsCliWithInput(t, "", cmd)
			if !strings.Contains(string(output), `"CRITICAL"`) || !strings.Contains(string(output), `"No messages"`) {
				t.Errorf("expected a critical result for an empty stream: %s", output)
			}

			_, err = nc.Request("ORDERS.new", []byte("1"), time.Second)
			if err != nil {
				t.Fatalf("publish failed: %s", err)
			}

			output = runNatsCli(t, cmd)
			err = expectMatchJSON(t, string(output), map[string]any{
				"status": "OK",
				"ok":     []any{"0 sources", `Last message \d+s ago`},
			})
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("consumer action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}

			opts := []jsm.ConsumerOption{
				jsm.DurableName("C"),
				jsm.AcknowledgeExplicit(),
				jsm.FilterStreamBySubject("TEST.new"),
			}

			_, err = mgr.NewConsumer("TEST_STREAM", opts...)
			if err != nil {
				t.Fatalf("unable to create consumer: %s", err)
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check consumer --stream=TEST_STREAM --consumer=C --format=json", srv.ClientURL())))

			expected := map[string]any{
				"status":      "OK",
				"check_suite": "consumer",
				"check_name":  "TEST_STREAM_C",
				"perf_data": []any{
					map[string]any{
						"name":     "ack_pending",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "pull_waiting",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "pending",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "redelivered",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("message action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}

			nc.Publish("TEST.in", []byte("test"))

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check message --stream=TEST_STREAM --subject=TEST.in --format=json", srv.ClientURL())))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "message",
				"check_name":  "Stream Message",
				"ok": []any{
					`Valid message on TEST_STREAM .*`,
				},
				"perf_data": []any{
					map[string]any{
						"name":     "age",
						"value":    `\d+(\.\d+)?`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "s",
					},
					map[string]any{
						"name":     "size",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "B",
					},
				},
			}

			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("meta action", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server check meta --expect=3 --lag-critical=10 --seen-critical=10s --format=json", servers[0].ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "meta",
				"check_name":  "JetStream Meta Cluster",
				"ok": []any{
					`\d+ peers led by \w+`,
				},
				"perf_data": []any{
					map[string]any{
						"name":     "peers",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "peer_offline",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "peer_not_current",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "peer_inactive",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "peer_lagged",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}

			return nil
		})
	})

	t.Run("request action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check request --subject=TEST.in --format=json", srv.ClientURL())))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "request",
				"check_name":  "TEST.in",
				"ok": []any{
					"Valid response",
				},
				"perf_data": []any{
					map[string]any{
						"name":     "time",
						"value":    `0(\.\d+)?`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "s",
					},
				},
			}
			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("jetstream action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check jetstream --format=json", srv.ClientURL())))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "jetstream",
				"check_name":  "JetStream",
				"perf_data": []any{
					map[string]any{
						"name":     "memory",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "B",
					},
					map[string]any{
						"name":     "memory_pct",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "%",
					},
					map[string]any{
						"name":     "storage",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "B",
					},
					map[string]any{
						"name":     "storage_pct",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "%",
					},
					map[string]any{
						"name":     "streams",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "streams_pct",
						"value":    `\d+`,
						"warning":  `-?\d+`,
						"critical": `-?\d+`,
						"unit":     "%",
					},
					map[string]any{
						"name":     "consumers",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "consumers_pct",
						"value":    `\d+`,
						"warning":  `-?\d+`,
						"critical": `-?\d+`,
						"unit":     "%",
					},
					map[string]any{
						"name":     "replicas_ok",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "replicas_no_leader",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "replicas_missing_replicas",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "replicas_lagged",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "replicas_not_seen",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "s",
					},
					map[string]any{
						"name":     "replicas_fail",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("server action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server check server --name=%s --format=json", srv.ClientURL(), sysUserCreds, srv.Name())))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "server",
				"check_name":  `[A-Z0-9]`,
				"perf_data": []any{
					map[string]any{
						"name":     "uptime",
						"value":    `0(\.\d+)?`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "s",
					},
					map[string]any{
						"name":     "cpu",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "%",
					},
					map[string]any{
						"name":     "mem",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "connections",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
					map[string]any{
						"name":     "subscriptions",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("kv action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			cfg := jetstream.KeyValueConfig{
				Bucket: "T",
			}

			createTestJSBucket(t, nc, &cfg)

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check kv --bucket=T --format=json", srv.ClientURL())))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "kv",
				"check_name":  "T",
				"ok": []any{
					"bucket T",
				},
				"perf_data": []any{
					map[string]any{
						"name":     "values",
						"value":    `\d+`,
						"warning":  `-?\d+`,
						"critical": `-?\d+`,
					},
					map[string]any{
						"name":     "bytes",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "B",
					},
					map[string]any{
						"name":     "replicas",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("credential action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			creds := `-----BEGIN NATS USER JWT-----
eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.eyJleHAiOjE3NDY2MjIyODAsImp0aSI6IllVVUxIUVFTRDMySzJUWUVYSVM3QlpMSTZTUURMSFhLV1NEUVRER1RQVkw2VUhWR09aMlEiLCJpYXQiOjE3NDY1MzU4ODAsImlzcyI6IkFBNlZKN1FJN0tKRkdFREJGTFVaRVRYSTRCREpXNjVaVkpQRlZIMkZZRkJZUFAzSDRLTFBZN1VaIiwibmFtZSI6ImFsaWNlIiwic3ViIjoiVUNPT1RUNFpZT1VQRzRZWFVOWE01UkRPR0NXSUFUNU1ETERLRTNGQjZDS01aR0o0TkM0RUpEU0MiLCJuYXRzIjp7InB1YiI6e30sInN1YiI6e30sInN1YnMiOi0xLCJkYXRhIjotMSwicGF5bG9hZCI6LTEsInR5cGUiOiJ1c2VyIiwidmVyc2lvbiI6Mn19.3akG2bfQRUr4ttecc22kuLjhY6KDJ6YzBnSLEPUEqehsVE3AS_ksYzk08RNueiTc57w5tbJh7lt3dhqs9gp6Dw
------END NATS USER JWT------

************************* IMPORTANT *************************
NKEY Seed printed below can be used to sign and prove identity.
NKEYs are sensitive and should be treated as secrets.

-----BEGIN USER NKEY SEED-----
SUAAGQVZBGNLDSCASR67CSQRQFUCTTSWHKZESIMCUEQ2JDUDUGSZC326EE
------END USER NKEY SEED------

*************************************************************`

			tmpPath := filepath.Join(t.TempDir(), "test.creds")
			err := os.WriteFile(tmpPath, []byte(creds), 0644)
			if err != nil {
				t.Fatalf("failed to write temp file: %v", err)
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server check credential --credential=\"%s\" --format=json", srv.ClientURL(), tmpPath)))
			expected := map[string]any{
				"status":      "OK",
				"check_suite": "credential",
				"check_name":  "Credential",
				"ok": []any{
					`expires in \d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} (Z|[+-]\d{4}) UTC`},
				"perf_data": []any{
					map[string]any{
						"name":     "expiry",
						"value":    `\d+`,
						"warning":  `\d+`,
						"critical": `\d+`,
						"unit":     "s",
					},
				},
			}
			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	// server check exporter blocks and can't be tested from here
	t.Run("exporter action", func(t *testing.T) {})
}

func TestServerCluster(t *testing.T) {
	t.Run("balance action", func(t *testing.T) {
		// Balance Action times out, but we have enough tests in the balancer to cover this
	})

	t.Run("step-down action", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server cluster step-down --force", servers[0].ClientURL(), sysUserCreds)))
			if !expectMatchRegex(t, `Requesting leader step down of "s\d" in a 3 peer RAFT group`, output) ||
				!expectMatchRegex(t, `New leader elected "s\d"`, output) {
				t.Errorf("failed to step down leader: %s", output)
			}
			return nil
		})
	})

	t.Run("peer-remove action", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			downId := 0
			if servers[0].JetStreamIsLeader() {
				// don't peer remove a leader
				downId = 1
			}

			// --force doesn't output anything, so we just check if the command doesn't fail
			runNatsCli(t, fmt.Sprintf("--server='%s' %s server cluster peer-remove %s --force", servers[0].ClientURL(), sysUserCreds, servers[downId].Name()))
			return nil
		})
	})

	t.Run("peer-remove standalone server", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			err := runNatsCliWithError(t, fmt.Sprintf("--server='%s' %s server cluster peer-remove %s --force", srv.ClientURL(), sysUserCreds, srv.Name()))
			if err == nil {
				t.Error("expected error, got none")
			} else if !strings.Contains(err.Error(), "did not receive a response from the meta leader, ensure the account used has system privileges and appropriate permissions") {
				t.Errorf("expected 'did not receive a response from the meta leader, ensure the account used has system privileges and appropriate permissions error, got: %v", err)
			}
			return nil
		})
	})

	t.Run("rescue without a domain", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server cluster rescue", servers[0].ClientURL(), sysUserCreds)))
			if !expectMatchRegex(t, "Cluster is healthy with a leader, no rescue needed", output) {
				t.Errorf("unexpected output: %s", output)
			}
			return nil
		})
	})

	t.Run("rescue with a domain the servers do not have", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			err := runNatsCliWithError(t, fmt.Sprintf("--server='%s' %s server cluster rescue --js-domain hub", servers[0].ClientURL(), sysUserCreds))
			if err == nil || !strings.Contains(err.Error(), "servers are not in a JetStream domain, remove the domain set using --js-domain or the context") {
				t.Errorf("expected servers are not in a JetStream domain error, got: %v", err)
			}
			return nil
		})
	})

	t.Run("rescue without the domain the servers have", func(t *testing.T) {
		withJSClusterDomain(t, "hub", func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			err := runNatsCliWithError(t, fmt.Sprintf("--server='%s' %s server cluster rescue", servers[0].ClientURL(), sysUserCreds))
			if err == nil || !strings.Contains(err.Error(), "servers are in domain hub, specify it using --js-domain") {
				t.Errorf("expected servers are in domain error, got: %v", err)
			}
			return nil
		})
	})

	t.Run("rescue with the matching domain", func(t *testing.T) {
		withJSClusterDomain(t, "hub", func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server cluster rescue --js-domain hub", servers[0].ClientURL(), sysUserCreds)))
			if !expectMatchRegex(t, "Cluster is healthy with a leader, no rescue needed", output) {
				t.Errorf("unexpected output: %s", output)
			}
			return nil
		})
	})

	t.Run("rescue with the wrong domain", func(t *testing.T) {
		withJSClusterDomain(t, "hub", func(t *testing.T, servers []*server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			err := runNatsCliWithError(t, fmt.Sprintf("--server='%s' %s server cluster rescue --js-domain leaf", servers[0].ClientURL(), sysUserCreds))
			if err == nil || !strings.Contains(err.Error(), "no compatible servers found") {
				t.Errorf("expected no compatible servers error, got: %v", err)
			}
			return nil
		})
	})
}

func TestServerConfig(t *testing.T) {
	t.Run("reload action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server config reload %s --force", srv.ClientURL(), sysUserCreds, srv.ID())))
			expected := map[string]any{
				"Connection Details": map[string]any{
					"Auth Required": `true|false`,
					"Host":          `[\d.:]+`,
					"TLS Required":  `true|false`,
				},
				"Header": `Server information for \w+ \([A-Z0-9]+\)`,
				"JetStream": map[string]any{
					"API Errors":                  `\d+`,
					"API Requests":                `\d+`,
					"API Support Level":           `\d+`,
					"Active Accounts":             `\d+`,
					"Always sync writes to disk":  `true|false`,
					"Cluster Message Compression": `true|false`,
					"Domain":                      `.*`,
					"File In Use":                 `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Ack Pending":         `unlimited|\d+`,
					"Maximum Duplicate Window":    `unlimited|\d+`,
					"Maximum File Storage":        `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum HA Assets":           `unlimited|\d+`,
					"Maximum Memory Storage":      `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Request Batch":       `unlimited|\d+`,
					"Memory In Use":               `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Storage Directory":           `.+`,
					"Strict API Parsing":          `true|false`,
					"Write sync Frequency":        `\d+[smh]+`,
				},
				"Limits": map[string]any{
					"Maximum Connections":   `[\d,]+`,
					"Maximum Payload":       `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Subscriptions": `\d+`,
					"TLS Timeout":           `[\d.]+s`,
					"Write Deadline":        `[\d.]+s`,
				},
				"Process Details": map[string]any{
					"Configuration Load Time": `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`,
					"Git Commit":              `.*`,
					"Go Version":              `go\d+\.\d+(\.\d+)?`,
					"Start Time":              `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`,
					"Uptime":                  `\d+s`,
					"Version":                 `\d+\.\d+\.\d+`,
				},
				"Statistics": map[string]any{
					"Bytes":          `\d+(\.\d+)?\s?[KMGTP]?i?B in \d+(\.\d+)?\s?[KMGTP]?i?B out`,
					"CPU Cores":      `\d+ \d+\.\d+%`,
					"Connections":    `\d+`,
					"GOMAXPROCS":     `\d+`,
					"Memory":         `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Messages":       `\d+ in \d+ out`,
					"Slow Consumers": `\d+`,
					"Subscriptions":  `\d+`,
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})
}

func TestServerGenerate(t *testing.T) {
	t.Run("generate action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			bundle := scaffold.Bundle{
				Description:  "Test bundle for unit test",
				PreScaffold:  "",
				PostScaffold: "",
				Contact:      "test@example.com",
				Source:       "http://example.com",
				Version:      "1.0.0",
				Requires: scaffold.Requires{
					Operator: false,
				},
			}

			url := serveBundleZip(t, bundle)
			dest := filepath.Join(t.TempDir(), "test")
			runNatsCli(t, fmt.Sprintf("--server='%s' server generate \"%s\" --source \"%s\"", srv.ClientURL(), dest, url))

			configPath := filepath.Join(dest, "config.yaml")
			if _, err := os.Stat(configPath); os.IsNotExist(err) {
				t.Fatalf("expected config.yaml to exist, but it was not found")
			}

			readmePath := filepath.Join(dest, "README.md")
			if _, err := os.Stat(readmePath); os.IsNotExist(err) {
				t.Fatalf("expected README.md to exist, but it was not found")
			}
			return nil
		})
	})
}

func TestServerGraph(t *testing.T) {
	// server action requires a terminal
	t.Run("server action", func(t *testing.T) {})

	// jetstream action requires a terminal
	t.Run("jetstream action", func(t *testing.T) {})
}

func TestServerInfo(t *testing.T) {
	t.Run("info action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {

			oldmaxProcs := runtime.GOMAXPROCS(1)
			defer func() { runtime.GOMAXPROCS(oldmaxProcs) }()

			oldmemlimit := debug.SetMemoryLimit(1024 * 1024 * 1024)
			defer func() { debug.SetMemoryLimit(oldmemlimit) }()

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server info %s ", srv.ClientURL(), sysUserCreds, srv.Name())))
			expected := map[string]any{
				"Connection Details": map[string]any{
					"Auth Required": `true|false`,
					"Host":          `[\d.:]+`,
					"TLS Required":  `true|false`,
				},
				"Header": `Server information for \w+ \([A-Z0-9]+\)`,
				"JetStream": map[string]any{
					"API Errors":                  `\d+`,
					"API Requests":                `\d+`,
					"API Support Level":           `\d+`,
					"Active Accounts":             `\d+`,
					"Always sync writes to disk":  `true|false`,
					"Cluster Message Compression": `true|false`,
					"Domain":                      `.*`,
					"File In Use":                 `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Ack Pending":         `unlimited|\d+`,
					"Maximum Duplicate Window":    `unlimited|\d+`,
					"Maximum File Storage":        `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum HA Assets":           `unlimited|\d+`,
					"Maximum Memory Storage":      `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Request Batch":       `unlimited|\d+`,
					"Memory In Use":               `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Storage Directory":           `.+`,
					"Strict API Parsing":          `true|false`,
					"Write sync Frequency":        `\d+[smh]+`,
				},
				"Limits": map[string]any{
					"Maximum Connections":   `[\d,]+`,
					"Maximum Payload":       `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"Maximum Subscriptions": `\d+`,
					"TLS Timeout":           `[\d.]+s`,
					"Write Deadline":        `[\d.]+s`,
				},
				"Process Details": map[string]any{
					"Configuration Load Time": `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`,
					"Git Commit":              `.*`,
					"Go Version":              `go\d+\.\d+(\.\d+)?`,
					"Start Time":              `\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}`,
					"Uptime":                  `.*`,
					"Version":                 `\d+\.\d+\.\d+`,
				},
				"Statistics": map[string]any{
					"Bytes":          `\d+(\.\d+)?\s?[KMGTP]?i?B in \d+(\.\d+)?\s?[KMGTP]?i?B out`,
					"CPU Cores":      `\d+ \d+\.\d+%`,
					"Connections":    `\d+`,
					"GOMAXPROCS":     `1`,
					"Memory":         `\d+(\.\d+)?\s?[KMGTP]?i?B`,
					"GOMEMLIMIT":     "1,073,741,824",
					"Messages":       `\d+ in \d+ out`,
					"Slow Consumers": `\d+`,
					"Subscriptions":  `\d+`,
				},
			}

			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})
}

func TestServerList(t *testing.T) {
	t.Run("list action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server list 1 --json", srv.ClientURL(), sysUserCreds)))
			expected := []any{
				map[string]any{
					"server": map[string]any{
						"name":      `s1`,
						"host":      "localhost",
						"id":        `[A-Z0-9]+`,
						"ver":       `\d+\.\d+\.\d+`,
						"jetstream": `true`,
						"flags":     `\d+`,
						"seq":       `\d+`,
						"time":      `\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z`,
					},
					"statsz": map[string]any{
						"start":             `^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+(Z|[+-]\d{2}:\d{2})$`,
						"mem":               `\d+`,
						"cores":             `\d+`,
						"cpu":               `\d+`,
						"connections":       `\d+`,
						"total_connections": `\d+`,
						"active_accounts":   `\d+`,
						"subscriptions":     `\d+`,
						"sent": map[string]any{
							"msgs":  `\d+`,
							"bytes": `\d+`,
						},
						"received": map[string]any{
							"msgs":  `\d+`,
							"bytes": `\d+`,
						},
						"slow_consumers": `\d+`,
						"active_servers": `\d+`,
						"jetstream": map[string]any{
							"config": map[string]any{
								"max_memory":    `\d+`,
								"max_storage":   `\d+`,
								"sync_interval": `\d+`,
							},
							"stats": map[string]any{
								"memory":           `\d+`,
								"storage":          `\d+`,
								"reserved_memory":  `\d+`,
								"reserved_storage": `\d+`,
								"accounts":         `\d+`,
								"ha_assets":        `\d+`,
								"api": map[string]any{
									"level":  `\d+`,
									"total":  `\d+`,
									"errors": `\d+`,
								},
							},
							"limits": map[string]any{},
						},
						"gomaxprocs": `\d+`,
					},
					"leafnodes": `\d+`,
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})
}

func TestServerMappings(t *testing.T) {
	t.Run("mappings action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server mappings TEST.* TEST.a.{{wildcard(1)}} TEST.local", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "TEST.a.local") {
				t.Errorf("failed to test mapping: %s", output)
			}
			return nil
		})
	})
}

func TestServerPasswd(t *testing.T) {
	t.Run("passwd action with ENV var", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			os.Setenv("PASSWORD", "abcdefghijklmnopqrstuvwxyz")
			defer os.Unsetenv("PASSWORD")

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server passwd", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `\$2[aby]?\$\d{2}\$[./A-Za-z0-9]{53}`) {
				t.Errorf("failed to generate password hash: %s", output)
			}
			return nil
		})
	})

	t.Run("passwd action with --generate", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server passwd --generate", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^Generated password: [a-zA-Z0-9@#_\-%\^&()]+$`) ||
				!expectMatchLine(t, output, `^\s*bcrypt hash: \$2[aby]?\$\d{2}\$[./A-Za-z0-9]{53}$`) {
				t.Errorf("failed to generate passwd: %s", output)
			}
			return nil
		})
	})
}

func TestServerPing(t *testing.T) {
	t.Run("ping action", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server ping 1", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^s1\s+rtt=\d+(?:\.\d+)?.*\s*$`) {
				t.Errorf("failed to ping: %s", output)
			}
			return nil
		})
	})
}

func TestServerReport(t *testing.T) {
	t.Run("accounts command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report accounts --json", srv.ClientURL(), sysUserCreds)))
			expected := []any{
				map[string]any{
					"account":     "SYS",
					"connections": `\d+`,
					"connection_info": []any{
						map[string]any{
							"cid":             `\d+`,
							"kind":            "Client",
							"type":            "nats",
							"ip":              `\d+\.\d+\.\d+\.\d+`,
							"port":            `\d+`,
							"start":           `.*`,
							"last_activity":   `.*`,
							"rtt":             `\d+`,
							"uptime":          `.*`,
							"idle":            `.*`,
							"pending_bytes":   `\d+`,
							"in_msgs":         `\d+`,
							"out_msgs":        `\d+`,
							"in_bytes":        `\d+`,
							"out_bytes":       `\d+`,
							"subscriptions":   `\d+`,
							"name":            `.*`,
							"lang":            "go",
							"version":         `.*`,
							"authorized_user": `.*`,
							"account":         "SYS",
							"subscriptions_list": []any{
								`.*`,
							},
							"name_tag": `.*`,
							"server": map[string]any{
								"name":      "s1",
								"host":      "localhost",
								"id":        `[A-Z0-9]{52}`,
								"ver":       `.*`,
								"jetstream": true,
								"flags":     `\d+`,
								"seq":       `\d+`,
								"time":      `.*`,
							},
						},
					},
					"in_msgs":       `\d+`,
					"out_msgs":      `\d+`,
					"in_bytes":      `\d+`,
					"out_bytes":     `\d+`,
					"subscriptions": `\d+`,
					"server": []any{
						map[string]any{
							"name":      "s1",
							"host":      "localhost",
							"id":        `[A-Z0-9]{52}`,
							"ver":       `.*`,
							"jetstream": true,
							"flags":     `\d+`,
							"seq":       `\d+`,
							"time":      `.*`,
						},
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})
	t.Run("connections command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report connections --json", srv.ClientURL(), sysUserCreds)))
			expected := []any{
				map[string]any{
					"cid":             `\d+`,
					"kind":            `Client`,
					"type":            `nats`,
					"ip":              `127\.0\.0\.1`,
					"port":            `\d+`,
					"rtt":             `\d+`,
					"uptime":          `\d+s?`,
					"idle":            `\d+s?`,
					"in_msgs":         `\d+`,
					"out_msgs":        `\d+`,
					"in_bytes":        `\d+`,
					"out_bytes":       `\d+`,
					"subscriptions":   `\d+`,
					"lang":            `go`,
					"version":         `\d+\.\d+\.\d+`,
					"authorized_user": `.+`,
					"subscriptions_list": []any{
						`_INBOX\..+`,
					},
					"server": map[string]any{
						"name":      `s1`,
						"host":      `localhost`,
						"id":        `[A-Z0-9]{52}`,
						"ver":       `\d\.\d+\.\d`,
						"jetstream": `true`,
						"flags":     `\d+`,
						"seq":       `\d+`,
						"time":      `.+`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("connections archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report connections --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "CID", "Name", "Server", "Cluster", "IP") ||
			!expectMatchLine(t, output, "client-1") ||
			!expectMatchLine(t, output, "client-2") {
			t.Errorf("failed report connections from archive: %s", output)
		}
	})

	t.Run("cpu command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report cpu --json", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"s1": `\d+`,
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})
	t.Run("gateways command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report gateways", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Server", "Name", "Port", "Kind", "Connection", "ID", "Uptime", "RTT", "Bytes", "Accounts") ||
				!expectMatchLine(t, output, "s1") {
				t.Errorf("failed gateways: %s", output)
			}
			return nil
		})
	})

	t.Run("gateways archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report gateways --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "Server", "Name", "Port", "Kind") ||
			!expectMatchLine(t, output, "s1") {
			t.Errorf("failed report gateways from archive: %s", output)
		}
	})

	t.Run("health command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report health", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Server", "Cluster", "Domain", "Status", "Type", "Error") ||
				!expectMatchLine(t, output, "s1", `ok \(200\)`) {
				t.Errorf("failed health: %s", output)
			}
			return nil
		})
	})

	t.Run("health archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report health --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "Server", "Cluster", "Domain", "Status", "Type", "Error") ||
			!expectMatchLine(t, output, "s1", `ok \(200\)`) {
			t.Errorf("failed report health from archive: %s", output)
		}
	})

	t.Run("jetstream command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report jetstream", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Server", "Cluster", "Streams", "Consumers", "Messages", "Bytes", "Memory", "File", "API Req", "Pending") ||
				!expectMatchLine(t, output, "s1") {
				t.Errorf("failed health: %s", output)
			}
			return nil
		})
	})

	t.Run("jetstream archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report jetstream --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "Server", "Cluster", "Streams", "Consumers", "Messages", "Bytes", "Memory", "File", "API Req", "Pending") ||
			!expectMatchLine(t, output, "s1") {
			t.Errorf("failed report jetstream from archive: %s", output)
		}
	})

	t.Run("leafnodes command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report leafnodes", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Server", "Name", "Account", "Address", "RTT", "Msgs In", "Msgs Out", "Bytes Out", "Subs", "Compressed", "Spoke") {
				t.Errorf("failed health: %s", output)
			}
			return nil
		})
	})

	t.Run("leafnodes archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report leafnodes --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "Server", "Name", "Account", "Address", "RTT") {
			t.Errorf("failed report leafnodes from archive: %s", output)
		}
	})

	t.Run("mem command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report mem", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^s1: .+ \(\d+(\.\d+)?\s?[KMGTP]?i?B\)$`) {
				t.Errorf("failed health: %s", output)
			}
			return nil
		})
	})
	t.Run("routes command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server report routes", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Server", "Cluster", "Name", "Account", "Address", "ID", "Uptime", "RTT", "Subs", "Bytes In", "Bytes Out") {
				t.Errorf("failed health: %s", output)
			}
			return nil
		})
	})

	t.Run("routes archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server report routes --archive='%s'", archivePath)))
		if !expectMatchLine(t, output, "Server", "Cluster", "Name", "Account", "Address") {
			t.Errorf("failed report routes from archive: %s", output)
		}
	})

	t.Run("jetstream archive command invalid flag", func(t *testing.T) {
		archivePath := createTestArchive(t)
		err := runNatsCliWithError(t, fmt.Sprintf("server report jetstream --account=foo --archive='%s'", archivePath))
		if err == nil {
			t.Error("expected error when using --account with --archive")
		}
	})
}

func TestServerRequest(t *testing.T) {
	t.Run("accounts command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request accounts", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      `s1`,
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": `true`,
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id":      `[A-Z0-9]{52}`,
					"now":            `.+`,
					"system_account": `SYS`,
					"accounts": []any{
						`SYS`,
						`\$G`,
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("accounts archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request accounts --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"system_account": "SYS",
				"accounts": []any{
					"users",
					"SYS",
				},
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("connections command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request connections", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      `s1`,
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": `true`,
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id":       `[A-Z0-9]{52}`,
					"now":             `.+`,
					"num_connections": `\d+`,
					"total":           `\d+`,
					"offset":          `\d+`,
					"limit":           `\d+`,
					"connections": []any{
						map[string]any{
							"cid":             `\d+`,
							"kind":            `Client`,
							"type":            `nats`,
							"ip":              `127\.0\.0\.1`,
							"port":            `\d+`,
							"start":           `.+`,
							"last_activity":   `.+`,
							"rtt":             `.+`,
							"uptime":          `.+`,
							"idle":            `.+`,
							"pending_bytes":   `\d+`,
							"in_msgs":         `\d+`,
							"out_msgs":        `\d+`,
							"in_bytes":        `\d+`,
							"out_bytes":       `\d+`,
							"subscriptions":   `\d+`,
							"name":            `NATS CLI .*`,
							"lang":            `go`,
							"version":         `\d+\.\d+\.\d+`,
							"authorized_user": `sys`,
							"account":         `SYS`,
							"name_tag":        `SYS`,
						},
					},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("connections archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request connections --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"num_connections": `\d+`,
				"connections": []any{
					map[string]any{
						"name": "client-1",
					},
				},
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("gateways command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request gateways", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`, // variable version
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id":         `[A-Z0-9]{52}`,
					"now":               `.+`,
					"outbound_gateways": map[string]any{},
					"inbound_gateways":  map[string]any{},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("gateways archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request gateways --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"name": "TEST",
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("ipq command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request ipq", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"SendQ":                 map[string]any{},
					"System recvQ":          map[string]any{},
					"System recvQ Pings":    map[string]any{},
					"delayed API responses": map[string]any{},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("jetstream-health command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request jetstream-health", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"status":      "ok",
					"status_code": `\d+`,
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("jetstream-health archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request jetstream-health --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"status":      "ok",
				"status_code": "200",
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("jetstream command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request jetstream", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"memory":           `\d+`,
					"storage":          `\d+`,
					"reserved_memory":  `\d+`,
					"reserved_storage": `\d+`,
					"accounts":         `\d+`,
					"ha_assets":        `\d+`,
					"api": map[string]any{
						"level":  `\d+`,
						"total":  `\d+`,
						"errors": `\d+`,
					},
					"server_id": `[A-Z0-9]{52}`,
					"now":       `.+`,
					"config": map[string]any{
						"max_memory":    `\d+`,
						"max_storage":   `\d+`,
						"store_dir":     `.*/|\\jetstream`,
						"sync_interval": `\d+`,
					},
					"limits":    map[string]any{},
					"streams":   `\d+`,
					"consumers": `\d+`,
					"messages":  `\d+`,
					"bytes":     `\d+`,
					"total":     `\d+`,
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("jetstream archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request jetstream --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"memory":    `\d+`,
				"storage":   `\d+`,
				"streams":   `\d+`,
				"consumers": `\d+`,
				"messages":  `\d+`,
				"bytes":     `\d+`,
				"accounts":  `\d+`,
				"server_id": `[A-Z0-9]+`,
				"config": map[string]any{
					"max_memory":  `\d+`,
					"max_storage": `\d+`,
				},
				"api": map[string]any{
					"total":  `\d+`,
					"errors": `\d+`,
				},
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("kick command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := nats.Connect(srv.ClientURL(), nats.UserInfo("sys", "pass"))
			if err != nil {
				t.Fatalf("Error connecting to kNATS: %v", err)
			}

			resp := &server.ServerAPIConnzResponse{}
			data, err := nc.Request("$SYS.REQ.SERVER.PING.CONNZ", nil, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			json.Unmarshal(data.Data, resp)

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request kick %d %s", srv.ClientURL(), sysUserCreds, resp.Data.Conns[0].Cid, srv.ID())))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
			}
			err = expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("leafnodes command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request leafnodes", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id": `[A-Z0-9]{52}`,
					"now":       `.+`,
					"leafnodes": `\d+`,
					"leafs":     []any{},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("leafnodes archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request leafnodes --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"leafnodes": `\d+`,
				"leafs":     []any{},
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("profile command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			defer deleteProfileFile(t, ".")

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request profile mutex", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `Server "s1" profile written: mutex-\d{8}-\d{6}-s1`) {
				t.Errorf("failed to write profile: %s", output)
			}
			return nil
		})
	})

	t.Run("profile archive command with repeated server names", func(t *testing.T) {
		archivePath := filepath.Join(t.TempDir(), "profiles.zip")
		w, err := archive.NewWriter(archivePath)
		if err != nil {
			t.Fatalf("creating archive writer: %v", err)
		}
		profiles := []struct {
			domain  string
			cluster string
			server  string
			id      string
		}{
			{"", "SITE", "n1", "NA"},
			{"d1", "SITE", "n1", "NB"},
			{"hub", "HUB", "h1", "NC"},
			{"hub", "HUB", "n1-SITE", "ND"},
		}
		for _, p := range profiles {
			tags := []*archive.Tag{archive.TagCluster(p.cluster), archive.TagServer(p.server)}
			if p.domain != "" {
				tags = append(tags, archive.TagDomain(p.domain))
			}
			varz := &server.ServerAPIVarzResponse{
				Server: &server.ServerInfo{Name: p.server, Cluster: p.cluster, Domain: p.domain, ID: p.id},
				Data:   &server.Varz{},
			}
			if err := w.Add(varz, append(tags, archive.TagServerVars())...); err != nil {
				t.Fatalf("adding varz: %v", err)
			}
			err := w.AddRaw(strings.NewReader("heap-"+p.domain+"-"+p.server), "prof", append(tags, archive.TagServerProfile(), archive.TagProfileName("heap"))...)
			if err != nil {
				t.Fatalf("adding profile: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("closing archive: %v", err)
		}

		dir := t.TempDir()
		output := string(runNatsCli(t, fmt.Sprintf("server request profile heap '%s' --archive='%s'", dir, archivePath)))

		expected := map[string]string{
			`heap-\d{8}-\d{6}-n1-SITE-NA$`: "heap--n1",
			`heap-\d{8}-\d{6}-n1-d1-SITE$`: "heap-d1-n1",
			`heap-\d{8}-\d{6}-h1$`:         "heap-hub-h1",
			`heap-\d{8}-\d{6}-n1-SITE-ND$`: "heap-hub-n1-SITE",
		}
		for pattern := range expected {
			if !expectMatchLine(t, output, `profile written: .*`+pattern) {
				t.Errorf("expected a profile matching %s: %s", pattern, output)
			}
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("reading profile dir: %v", err)
		}
		if len(entries) != len(expected) {
			t.Fatalf("expected %d profile files, got %d", len(expected), len(entries))
		}
		for _, entry := range entries {
			found := false
			for pattern, content := range expected {
				if !regexp.MustCompile(pattern).MatchString(entry.Name()) {
					continue
				}
				found = true
				data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
				if err != nil {
					t.Fatalf("reading %s: %v", entry.Name(), err)
				}
				if string(data) != content {
					t.Errorf("expected %s to contain %q, got %q", entry.Name(), content, data)
				}
			}
			if !found {
				t.Errorf("unexpected profile file %s", entry.Name())
			}
		}
	})

	t.Run("raftz command", func(t *testing.T) {
		withJSCluster(t, func(t *testing.T, servers []*server.Server, conn *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request raft", servers[0].ClientURL(), sysUserCreds)))

			var lines []string
			sc := bufio.NewScanner(strings.NewReader(output))
			for sc.Scan() {
				lines = append(lines, sc.Text())
			}

			if len(lines) != 3 {
				t.Errorf("failed raftz: %s", output)
			}

			for _, line := range lines {
				expected := map[string]any{
					"server": map[string]any{
						"host":    "localhost",
						"cluster": "TEST",
					},
					"data": map[string]any{
						"SYS": map[string]any{
							"_meta_": map[string]any{},
						},
					},
				}

				err := expectMatchJSON(t, line, expected)
				if err != nil {
					t.Error(err)
				}
			}

			return nil
		})
	})

	t.Run("routes command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request routes", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id":   `[A-Z0-9]{52}`,
					"server_name": "s1",
					"now":         `.+`,
					"num_routes":  `\d+`,
					"routes":      []any{},
				},
			}
			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("routes archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request routes --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"routes": []any{},
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("subscriptions command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server request subscriptions", srv.ClientURL(), sysUserCreds)))
			expected := map[string]any{
				"server": map[string]any{
					"name":      "s1",
					"host":      "localhost",
					"id":        `[A-Z0-9]{52}`,
					"ver":       `\d+\.\d+\.\d+`,
					"jetstream": "true",
					"flags":     `\d+`,
					"seq":       `\d+`,
					"time":      `.+`,
				},
				"data": map[string]any{
					"server_id":         `[A-Z0-9]{52}`,
					"now":               `.+`,
					"num_subscriptions": `\d+`,
					"num_cache":         `\d+`,
					"num_inserts":       `\d+`,
					"num_removes":       `\d+`,
					"num_matches":       `\d+`,
					"cache_hit_rate":    `0(\.\d+)?|1(\.0+)?`,
					"max_fanout":        `\d+`,
					"avg_fanout":        `\d+(\.\d+)?`,
					"total":             `\d+`,
					"offset":            `\d+`,
					"limit":             `\d+`,
				},
			}

			err := expectMatchJSON(t, output, expected)
			if err != nil {
				t.Error(err)
			}
			return nil
		})
	})

	t.Run("subscriptions archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request subscriptions --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
			},
			"data": map[string]any{
				"num_subscriptions": `\d+`,
				"num_cache":         `\d+`,
				"num_inserts":       `\d+`,
				"num_removes":       `\d+`,
				"num_matches":       `\d+`,
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})

	t.Run("variables command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			runNatsCli(t, fmt.Sprintf("--server='%s' %s server request variables", srv.ClientURL(), sysUserCreds))
			// Don't check the output here and just check for a successful run. It's likely the output here will be
			// too variable to rely on.
			return nil
		})
	})

	t.Run("variables archive command", func(t *testing.T) {
		archivePath := createTestArchive(t)
		output := string(runNatsCli(t, fmt.Sprintf("server request variables --archive='%s'", archivePath)))
		expected := map[string]any{
			"server": map[string]any{
				"name": "s1",
				"host": "localhost",
				"id":   `[A-Z0-9]+`,
			},
			"data": map[string]any{
				"max_connections":   "1000",
				"max_subscriptions": "100000",
				"max_payload":       `\d+(\.\d+)?(e\+\d+)?`,
			},
		}
		err := expectMatchJSON(t, output, expected)
		if err != nil {
			t.Error(err)
		}
	})
}

func TestServerRun(t *testing.T) {
	// This times out in tests.
}

func TestServerWatch(t *testing.T) {
	// Live view that requires a terminal
}

func TestServerStreamCheck(t *testing.T) {
	t.Run("stream-check command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {

			_, err := mgr.NewStream("CHECK_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Error("unable to create new stream")
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server stream-check", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Servers: 1") ||
				!expectMatchLine(t, output, "Streams: 1") ||
				!expectMatchLine(t, output, "Stream Replica", "Raft", "Account", "Account ID", "Node", "Messages", "Bytes", "Subjects", "Deleted", "Consumers", "First", "Last", "Status", "Leader", "Peers") ||
				!expectMatchLine(t, output, "CHECK_STREAM") {
				t.Errorf("failed stream-check: %s", output)
			}
			return nil
		})
	})
	t.Run("stream-check command with partial results", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {

			_, err := mgr.NewStream("CHECK_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Error("unable to create new stream")
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server stream-check --expected=2  --read-timeout=1", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, "Servers: 1") ||
				!expectMatchLine(t, output, "Streams: 1") ||
				!expectMatchLine(t, output, "Warning") ||
				!expectMatchLine(t, output, "Stream Replica", "Raft", "Account", "Account ID", "Node", "Messages", "Bytes", "Subjects", "Deleted", "Consumers", "First", "Last", "Status", "Leader", "Peers") ||
				!expectMatchLine(t, output, "CHECK_STREAM") {
				t.Errorf("failed stream-check: %s", output)
			}
			return nil
		})
	})

	t.Run("stream-check with STDIN", func(t *testing.T) {
		content, err := os.ReadFile("testdata/jsz_response.out")
		if err != nil {
			t.Fatal(err)
		}
		runNatsCliWithInput(t, string(content), "server stream-check --stdin")
	})

	makeStreamCheckResp := func(t *testing.T, name, id string, msgs, bytes uint64, numSubjects, numDeleted, consumers int, firstSeq, lastSeq uint64) string {
		t.Helper()
		resp := server.ServerAPIJszResponse{
			Server: &server.ServerInfo{
				Name:      name,
				Host:      "localhost",
				ID:        id,
				Version:   "2.12.0",
				JetStream: true,
			},
			Data: &server.JSInfo{
				ID:       id,
				Streams:  1,
				Messages: msgs,
				Bytes:    bytes,
				AccountDetails: []*server.AccountDetail{{
					Name: "TEST",
					Id:   "TESTID",
					Streams: []server.StreamDetail{{
						Name: "ORDERS",
						State: server.StreamState{
							Msgs:        msgs,
							Bytes:       bytes,
							FirstSeq:    firstSeq,
							LastSeq:     lastSeq,
							NumSubjects: numSubjects,
							NumDeleted:  numDeleted,
							Consumers:   consumers,
						},
						Cluster: &server.ClusterInfo{
							Name:      "TEST",
							RaftGroup: "RG1",
							Leader:    "s1",
						},
						RaftGroup: "RG1",
					}},
				}},
			},
		}

		b, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("failed to marshal ServerAPIJszResponse: %v", err)
		}
		return string(b)
	}

	t.Run("unsynced percentage differences", func(t *testing.T) {
		leader := makeStreamCheckResp(t, "s1", "ID1", 1000, 10000, 50, 10, 3, 1, 1000)
		replica2 := makeStreamCheckResp(t, "s2", "ID2", 990, 9800, 50, 5, 3, 1, 990)
		replica3 := makeStreamCheckResp(t, "s3", "ID3", 1010, 10200, 55, 15, 4, 1, 1010)

		input := leader + "\n" + replica2 + "\n" + replica3 + "\n"

		output, err := runNatsCliWithInput(t, input, "server stream-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("stream-check failed: %v\nOutput: %s", err, output)
		}
		out := string(output)

		for _, line := range strings.Split(out, "\n") {
			if strings.Contains(line, "s1*") && strings.Contains(line, "%)") {
				t.Errorf("leader row should not contain percentages: %s", line)
			}
		}

		for _, s := range []string{"990 (-1%)", "9800 (-2%)", "5 (-50%)"} {
			if !strings.Contains(out, s) {
				t.Errorf("s2 row missing %q:\n%s", s, out)
			}
		}

		for _, s := range []string{"1010 (+1%)", "10200 (+2%)", "55 (+10%)", "15 (+50%)", "4 (+33.33%)"} {
			if !strings.Contains(out, s) {
				t.Errorf("s3 row missing %q:\n%s", s, out)
			}
		}
	})

	t.Run("unsynced percentage with zero values", func(t *testing.T) {
		leader := makeStreamCheckResp(t, "s1", "ID1", 1000, 10000, 50, 0, 3, 1, 1000)
		replica2 := makeStreamCheckResp(t, "s2", "ID2", 990, 9800, 50, 5, 3, 1, 990)
		replica3 := makeStreamCheckResp(t, "s3", "ID3", 1010, 10200, 55, 0, 4, 1, 1010)

		input := leader + "\n" + replica2 + "\n" + replica3 + "\n"

		output, err := runNatsCliWithInput(t, input, "server stream-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("stream-check failed: %v\nOutput: %s", err, output)
		}
		out := string(output)

		if !strings.Contains(out, "5 (+100%)") {
			t.Errorf("expected +100%% when leader=0 replica=5:\n%s", out)
		}

		leader = makeStreamCheckResp(t, "s1", "ID1", 1000, 10000, 50, 10, 3, 1, 1000)
		replica2 = makeStreamCheckResp(t, "s2", "ID2", 990, 9800, 50, 0, 3, 1, 990)

		input = leader + "\n" + replica2 + "\n"

		output, err = runNatsCliWithInput(t, input, "server stream-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("stream-check failed: %v\nOutput: %s", err, output)
		}
		out = string(output)

		if !strings.Contains(out, "0 (-100%)") {
			t.Errorf("expected -100%% when leader=10 replica=0:\n%s", out)
		}
	})

	t.Run("standalone streams are listed separately", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			for _, name := range []string{"SOLO_A", "SOLO_B", "SOLO_C"} {
				_, err := mgr.NewStream(name, jsm.Subjects(name))
				if err != nil {
					t.Fatalf("unable to create stream %s: %v", name, err)
				}
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server stream-check", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^Streams: 3`) ||
				!expectMatchLine(t, output, `SOLO_A`) ||
				!expectMatchLine(t, output, `SOLO_B`) ||
				!expectMatchLine(t, output, `SOLO_C`) {
				t.Errorf("failed stream-check: %s", output)
			}
			return nil
		})
	})

	t.Run("unsynced without a response from the leader", func(t *testing.T) {
		replica2 := makeStreamCheckResp(t, "s2", "ID2", 990, 9800, 50, 5, 3, 1, 990)
		replica3 := makeStreamCheckResp(t, "s3", "ID3", 1010, 10200, 55, 15, 4, 1, 1010)

		output, err := runNatsCliWithInput(t, replica2+"\n"+replica3+"\n", "server stream-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("stream-check failed: %v\nOutput: %s", err, output)
		}
		if !expectMatchLine(t, string(output), `ORDERS`, `s2`, `990`) || !expectMatchLine(t, string(output), `ORDERS`, `s3`, `1010`) {
			t.Errorf("failed stream-check: %s", output)
		}
	})
}

func TestServerConsumerCheck(t *testing.T) {
	t.Run("consumer-check command", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("CONSUMER_CHECK_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Error("unable to create new stream")
			}

			opts := []jsm.ConsumerOption{
				jsm.DurableName("CONSUMER_CHECK_CONSUMER"),
				jsm.AcknowledgeExplicit(),
				jsm.FilterStreamBySubject("TEST.new"),
			}

			_, err = mgr.NewConsumer("CONSUMER_CHECK_STREAM", opts...)
			if err != nil {
				t.Error("unable to create new consumer")
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server consumer-check", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^Servers: 1`) ||
				!expectMatchLine(t, output, `^Consumers: 1`) ||
				!expectMatchLine(t, output, `Consumer`, `Stream`, `Raft`, `Account`, `Account ID`, `Node`, `Delivered`, `ACK Floor`, `Counters`, `Status`, `Leader`, `Stream Cluster Leader`, `Peers`) ||
				!expectMatchLine(t, output, `CONSUMER_CHECK_CONSUMER`, `CONSUMER_CHECK_STREAM`) {
				t.Errorf("failed consumer-check: %s", output)
			}
			return nil
		})
	})
	makeConsumerCheckResp := func(t *testing.T, name, id string, deliveredStream, deliveredConsumer, ackFloorStream, ackFloorConsumer uint64) string {
		t.Helper()
		resp := server.ServerAPIJszResponse{
			Server: &server.ServerInfo{
				Name:      name,
				Host:      "localhost",
				ID:        id,
				Version:   "2.12.0",
				JetStream: true,
			},
			Data: &server.JSInfo{
				ID:        id,
				Streams:   1,
				Consumers: 1,
				AccountDetails: []*server.AccountDetail{{
					Name: "TEST",
					Id:   "TESTID",
					Streams: []server.StreamDetail{{
						Name: "ORDERS",
						State: server.StreamState{
							Msgs:     1000,
							Bytes:    10000,
							FirstSeq: 1,
							LastSeq:  1000,
						},
						Cluster: &server.ClusterInfo{
							Name:      "TEST",
							RaftGroup: "SRG1",
							Leader:    "s1",
						},
						RaftGroup: "SRG1",
						Consumer: []*server.ConsumerInfo{{
							Stream: "ORDERS",
							Name:   "MY_CONSUMER",
							Delivered: server.SequenceInfo{
								Stream:   deliveredStream,
								Consumer: deliveredConsumer,
							},
							AckFloor: server.SequenceInfo{
								Stream:   ackFloorStream,
								Consumer: ackFloorConsumer,
							},
							Cluster: &server.ClusterInfo{
								Name:      "TEST",
								RaftGroup: "CRG1",
								Leader:    "s1",
							},
						}},
						ConsumerRaftGroups: []*server.RaftGroupDetail{{
							Name:      "MY_CONSUMER",
							RaftGroup: "CRG1",
						}},
					}},
				}},
			},
		}

		b, err := json.Marshal(resp)
		if err != nil {
			t.Fatalf("failed to marshal ServerAPIJszResponse: %v", err)
		}
		return string(b)
	}

	t.Run("unsynced percentage differences", func(t *testing.T) {
		leader := makeConsumerCheckResp(t, "s1", "ID1", 500, 500, 400, 400)
		replica2 := makeConsumerCheckResp(t, "s2", "ID2", 490, 490, 380, 380)
		replica3 := makeConsumerCheckResp(t, "s3", "ID3", 510, 520, 420, 440)

		input := leader + "\n" + replica2 + "\n" + replica3 + "\n"

		output, err := runNatsCliWithInput(t, input, "server consumer-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("consumer-check failed: %v\nOutput: %s", err, output)
		}
		out := string(output)

		for _, line := range strings.Split(out, "\n") {
			if strings.Contains(line, "s1*") && strings.Contains(line, "%)") {
				t.Errorf("leader row should not contain percentages: %s", line)
			}
		}

		for _, s := range []string{"490 (-2%)", "380 (-5%)"} {
			if !strings.Contains(out, s) {
				t.Errorf("s2 row missing %q:\n%s", s, out)
			}
		}

		for _, s := range []string{"510 (+2%)", "520 (+4%)", "420 (+5%)", "440 (+10%)"} {
			if !strings.Contains(out, s) {
				t.Errorf("s3 row missing %q:\n%s", s, out)
			}
		}
	})

	t.Run("unsynced percentage with zero values", func(t *testing.T) {
		leader := makeConsumerCheckResp(t, "s1", "ID1", 500, 500, 0, 0)
		replica2 := makeConsumerCheckResp(t, "s2", "ID2", 500, 500, 10, 10)

		input := leader + "\n" + replica2 + "\n"

		output, err := runNatsCliWithInput(t, input, "server consumer-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("consumer-check failed: %v\nOutput: %s", err, output)
		}
		out := string(output)

		if !strings.Contains(out, "10 (+100%)") {
			t.Errorf("expected +100.00%% when leader=0 replica=10:\n%s", out)
		}

		leader = makeConsumerCheckResp(t, "s1", "ID1", 500, 500, 400, 400)
		replica2 = makeConsumerCheckResp(t, "s2", "ID2", 500, 500, 0, 0)

		input = leader + "\n" + replica2 + "\n"

		output, err = runNatsCliWithInput(t, input, "server consumer-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("consumer-check failed: %v\nOutput: %s", err, output)
		}
		out = string(output)

		if !strings.Contains(out, "0 (-100%)") {
			t.Errorf("expected -100%% when leader=400 replica=0:\n%s", out)
		}
	})

	t.Run("consumer-check command with partial results", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("CONSUMER_CHECK_STREAM", jsm.Subjects("TEST.*"))
			if err != nil {
				t.Error("unable to create new stream")
			}

			opts := []jsm.ConsumerOption{
				jsm.DurableName("CONSUMER_CHECK_CONSUMER"),
				jsm.AcknowledgeExplicit(),
				jsm.FilterStreamBySubject("TEST.new"),
			}

			_, err = mgr.NewConsumer("CONSUMER_CHECK_STREAM", opts...)
			if err != nil {
				t.Error("unable to create new consumer")
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server consumer-check --expected=2 --read-timeout=1", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^Servers: 1`) ||
				!expectMatchLine(t, output, `^Consumers: 1`) ||
				!expectMatchLine(t, output, `Warning`) ||
				!expectMatchLine(t, output, `Consumer`, `Stream`, `Raft`, `Account`, `Account ID`, `Node`, `Delivered`, `ACK Floor`, `Counters`, `Status`, `Leader`, `Stream Cluster Leader`, `Peers`) ||
				!expectMatchLine(t, output, `CONSUMER_CHECK_CONSUMER`, `CONSUMER_CHECK_STREAM`) {
				t.Errorf("failed consumer-check: %s", output)
			}
			return nil
		})
	})

	t.Run("standalone consumers are listed separately", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			for _, name := range []string{"SOLO_A", "SOLO_B"} {
				_, err := mgr.NewStream(name, jsm.Subjects(name))
				if err != nil {
					t.Fatalf("unable to create stream %s: %v", name, err)
				}
				_, err = mgr.NewConsumer(name, jsm.DurableName("C1"), jsm.AcknowledgeExplicit())
				if err != nil {
					t.Fatalf("unable to create consumer on %s: %v", name, err)
				}
			}

			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' %s server consumer-check", srv.ClientURL(), sysUserCreds)))
			if !expectMatchLine(t, output, `^Consumers: 2`) ||
				!expectMatchLine(t, output, `C1`, `SOLO_A`) ||
				!expectMatchLine(t, output, `C1`, `SOLO_B`) {
				t.Errorf("failed consumer-check: %s", output)
			}
			return nil
		})
	})

	t.Run("unsynced without a response from the leader", func(t *testing.T) {
		replica2 := makeConsumerCheckResp(t, "s2", "ID2", 490, 490, 380, 380)
		replica3 := makeConsumerCheckResp(t, "s3", "ID3", 510, 520, 420, 440)

		output, err := runNatsCliWithInput(t, replica2+"\n"+replica3+"\n", "server consumer-check --stdin --unsynced")
		if err != nil {
			t.Fatalf("consumer-check failed: %v\nOutput: %s", err, output)
		}
		if !expectMatchLine(t, string(output), `MY_CONSUMER`, `s2`, `490`) || !expectMatchLine(t, string(output), `MY_CONSUMER`, `s3`, `510`) {
			t.Errorf("failed consumer-check: %s", output)
		}
	})
}

func TestReportDowngrade(t *testing.T) {
	t.Run("all assets are compatible", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server report downgrade 1 --user=sys --password=pass", srv.ClientURL())))
			if !expectMatchRegex(t, "All assets are compatible with the specified API level", output) {
				t.Fatalf("unexpected output: %s", output)
			}

			return nil
		})
	})
	t.Run("not all assets are compatible", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"), jsm.AllowMsgTTL())
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server report downgrade 0 --user=sys --password=pass", srv.ClientURL())))
			if !expectMatchLine(t, output, "TEST_STREAM", "1") {
				t.Fatalf("unexpected output: %s", output)
			}
			return nil
		})
	})
	t.Run("don't show implicit consumers", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"), jsm.AllowMsgTTL())
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			_, err = mgr.NewConsumer("TEST_STREAM", jsm.DurableName("TEST_CONSUMER"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server report downgrade 0 --user=sys --password=pass", srv.ClientURL())))
			if expectMatchLine(t, output, "TEST_CONSUMER", "0") {
				t.Fatalf("unexpected output: %s", output)
			}
			return nil
		})
	})
	t.Run("-all", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"), jsm.AllowMsgTTL())
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			_, err = mgr.NewConsumer("TEST_STREAM", jsm.DurableName("TEST_CONSUMER"))
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server report downgrade 0 --all --user=sys --password=pass", srv.ClientURL())))
			if !expectMatchLine(t, output, "TEST_CONSUMER", "TEST_STREAM*", "0") {
				t.Fatalf("unexpected output: %s", output)
			}
			return nil
		})
	})
	t.Run("-json", func(t *testing.T) {
		withJSServer(t, func(t *testing.T, srv *server.Server, nc *nats.Conn, mgr *jsm.Manager) error {
			_, err := mgr.NewStream("TEST_STREAM", jsm.Subjects("ORDERS.*"), jsm.AllowMsgTTL())
			if err != nil {
				t.Fatalf("unable to create stream: %s", err)
			}
			output := string(runNatsCli(t, fmt.Sprintf("--server='%s' server report downgrade 0 --json --user=sys --password=pass", srv.ClientURL())))
			err = expectMatchJSON(t, output, map[string]any{
				"streams": []any{
					map[string]any{
						"name":      "TEST_STREAM",
						"api_level": 1,
					},
				},
			})
			if err != nil {
				t.Fatalf("unexpected output: %s", output)

			}
			return nil
		})
	})

}
