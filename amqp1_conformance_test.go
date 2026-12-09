// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bento

import (
	"fmt"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matryer/is"
	// The amqp_1 component is registered in the test binary only: production refuses it.
	_ "github.com/warpstreamlabs/bento/public/components/amqp1"
)

// Conformance evidence for the amqp_1 input, against a real RabbitMQ 4.1
// (rabbitmq:4.1-management, AMQP 1.0 is built in). The input is refused in the
// shipped manifest: whether it is class A depends on queue settings that the
// adapter cannot see through Bento.

const rabbitImage = "rabbitmq:4.1-management"

const (
	rabbitUser = "bento"
	rabbitPass = "bento"
)

type rabbit struct{ *container }

func startRabbit(t *testing.T) *rabbit {
	t.Helper()
	requireDocker(t)
	// -u rabbitmq: the image's entrypoint cannot read its own Erlang cookie when it
	// starts as root in Docker Desktop. The default user is restricted to loopback,
	// so a user is set.
	r := &rabbit{startContainer(t, "rabbitmq", rabbitImage, []string{"5672", "15672"},
		[]string{"-u", "rabbitmq", "-e", "RABBITMQ_DEFAULT_USER=" + rabbitUser, "-e", "RABBITMQ_DEFAULT_PASS=" + rabbitPass}, nil)}
	deadline := time.Now().Add(120 * time.Second)
	for time.Now().Before(deadline) {
		if exec.CommandContext(t.Context(), "docker", "exec", r.name, "rabbitmq-diagnostics", "-q", "check_port_connectivity").Run() == nil {
			if _, err := r.api(t, http.MethodGet, "/api/overview", ""); err == nil {
				return r
			}
		}
		time.Sleep(time.Second)
	}
	t.Fatal("RabbitMQ did not become ready")
	return nil
}

func (r *rabbit) api(tb testing.TB, method, path, body string) (string, error) {
	tb.Helper()
	req, err := http.NewRequestWithContext(tb.Context(), method, "http://"+r.addr(tb, "15672")+path, strings.NewReader(body))
	if err != nil {
		tb.Fatal(err)
	}
	req.SetBasicAuth(rabbitUser, rabbitPass)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	buf := make([]byte, 4096)
	n, _ := resp.Body.Read(buf)
	if resp.StatusCode >= 300 {
		return string(buf[:n]), fmt.Errorf("%s %s: %d", method, path, resp.StatusCode)
	}
	return string(buf[:n]), nil
}

// amqp1EvidenceEntry is the amqp_1 input as the tests run it.
func amqp1EvidenceEntry() *entry {
	return &entry{
		Name: "amqp_1", Class: ClassA,
		Fields: map[string]fieldCheck{
			"urls": checkStringList(true), "source_address": checkStaticString, "auto_replay_nacks": checkBoolFalse,
		},
		Required: []string{"urls", "source_address"},
		Forced:   map[string]any{"auto_replay_nacks": false},
		Identity: []string{"urls", "source_address"},
	}
}

// TestAMQP1QuorumQueueDropsAfterDeliveryLimit is the evidence for refusing amqp_1.
// A RabbitMQ 4 quorum queue (the queue type its documentation recommends) drops a
// message that was delivered more than its delivery limit (20) without dead-
// lettering it, unless the queue was declared with a dead-letter exchange. A
// connection that dies while holding a message counts as a delivery. One message is
// held and abandoned by a killed process until the broker stops delivering it: the
// 21st delivery is the last, then the queue is empty and nothing was acknowledged.
// The adapter cannot see the queue's type or limit through Bento, so it cannot know
// whether continuing is safe: a restart loop (a crash-looping pipeline, a deploy
// that kills the process again and again) deletes the record.
func TestAMQP1QuorumQueueDropsAfterDeliveryLimit(t *testing.T) {
	is := is.New(t)
	r := startRabbit(t)
	if _, err := r.api(t, http.MethodPut, "/api/queues/%2F/q", `{"durable":true,"arguments":{"x-queue-type":"quorum"}}`); err != nil {
		t.Fatal(err)
	}
	if _, err := r.api(t, http.MethodPost, "/api/exchanges/%2F/amq.default/publish",
		`{"properties":{},"routing_key":"q","payload":"the-one","payload_encoding":"string"}`); err != nil {
		t.Fatal(err)
	}
	cfg := fmt.Sprintf("urls: [\"amqp://%s:%s@%s/\"]\nsource_address: /queues/q\n", rabbitUser, rabbitPass, r.addr(t, "5672"))
	out := filepath.Join(t.TempDir(), "out.log")

	delivered := 0
	for range 30 {
		h := startHelper(t, append([]string{envInType + "=amqp_1", envInConfig + "=" + cfg, envOutPath + "=" + out, envSettle + "=300"}, envWritePause+"=1")...)
		select {
		case <-h.done:
			// The pipeline ended without a delivery: the broker has dropped the message.
		case <-h.paused:
			delivered++
			h.killAtPause(t)
			time.Sleep(300 * time.Millisecond) // let the broker see the connection close
			continue
		case <-time.After(60 * time.Second):
			t.Fatal("the pipeline neither paused nor exited")
		}
		break
	}
	t.Logf("delivered %d times, then the broker stopped delivering it", delivered)
	is.True(delivered >= 2 && delivered <= 25) // 1 + the default limit of 20; never acknowledged
	// Nothing acknowledged it, nothing dead-lettered it, and it is gone.
	body, err := r.api(t, http.MethodGet, "/api/queues/%2F/q", "")
	is.NoErr(err)
	is.True(strings.Contains(body, `"messages":0`))
}

// TestAMQP1RefusedByProduction: the shipped manifest refuses the amqp_1 input with
// its reason.
func TestAMQP1RefusedByProduction(t *testing.T) {
	is := is.New(t)
	_, err := productionManifest().admitInput("amqp_1", "urls: [\"amqp://h/\"]\nsource_address: /queues/q\n")
	is.Equal(CodeOf(err), CodeInputClassRefused)
	is.True(strings.Contains(err.Error(), "delivery limit"))
}
