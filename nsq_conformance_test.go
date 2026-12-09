// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package bento

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matryer/is"
	// The nsq component is registered in the test binary only: production refuses it.
	_ "github.com/warpstreamlabs/bento/public/components/nsq"
)

// Conformance tests for the nsq input, against a real nsqd (nsqio/nsq v1.3.0).
// Every claim in nsqInputEntry's Why is shown here.

const nsqImage = "nsqio/nsq:v1.3.0"

// nsqEvidenceEntry is the nsq input as the tests run it. It is not in the
// production manifest: the input is refused (see refusedInputs). The tests
// below are the evidence for the refusal, and run the real Bento input through
// the connector to show what an admitted entry would face.
func nsqEvidenceEntry(forceMaxAttempts bool) *entry {
	e := &entry{
		Name:  "nsq",
		Class: ClassA,
		Fields: map[string]fieldCheck{
			"nsqd_tcp_addresses":     checkStringList(false),
			"lookupd_http_addresses": checkStringList(false),
			"topic":                  checkStaticString,
			"channel":                checkStaticString,
			"max_attempts":           func(string, any) *Error { return nil },
			"auto_replay_nacks":      checkBoolFalse,
		},
		Required: []string{"nsqd_tcp_addresses", "lookupd_http_addresses", "topic", "channel"},
		Forced:   map[string]any{"auto_replay_nacks": false},
		Identity: []string{"nsqd_tcp_addresses", "topic", "channel"},
	}
	if forceMaxAttempts {
		e.Forced["max_attempts"] = 0
	}
	return e
}

type nsqd struct {
	*container
}

func startNSQD(t *testing.T, dataDir string) *nsqd {
	t.Helper()
	requireDocker(t)
	var options []string
	// nsqd does not requeue what a dead client held until --msg-timeout (60s by
	// default) passes. The tests shorten it so a kill and a redelivery fit in a
	// test. Production keeps the broker's setting: a restart waits that long.
	cmd := []string{"/nsqd", "--msg-timeout=2s"}
	if dataDir != "" {
		options = []string{"-v", dataDir + ":/data"}
		cmd = append(cmd, "--data-path=/data")
	}
	n := &nsqd{startContainer(t, "nsqd", nsqImage, []string{"4150", "4151"}, options, cmd)}
	n.waitReady(t)
	return n
}

func (n *nsqd) waitReady(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + n.addr(t, "4151") + "/ping") //nolint:noctx // test
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("nsqd did not become ready")
}

func (n *nsqd) http(t testing.TB, method, path string, body string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+n.addr(t, "4151")+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("nsqd %s %s: %d %s", method, path, resp.StatusCode, b)
	}
	return b
}

// createChannel makes the channel exist before anything is published, so a
// published message has a channel to wait in.
func (n *nsqd) createChannel(t testing.TB, topic, channel string) {
	t.Helper()
	n.http(t, http.MethodPost, "/topic/create?topic="+topic, "")
	n.http(t, http.MethodPost, "/channel/create?topic="+topic+"&channel="+channel, "")
}

func (n *nsqd) publish(t testing.TB, topic string, bodies ...string) {
	t.Helper()
	for _, b := range bodies {
		n.http(t, http.MethodPost, "/pub?topic="+topic, b)
	}
}

type nsqChannelStats struct {
	Depth        int64  `json:"depth"`
	InFlight     int    `json:"in_flight_count"`
	Deferred     int    `json:"deferred_count"`
	Finished     int64  `json:"finish_count"`
	Requeued     int64  `json:"requeue_count"`
	ClientCount  int    `json:"client_count"`
	MessageCount int64  `json:"message_count"`
	TimeoutCount int64  `json:"timeout_count"`
	BackendDepth int64  `json:"backend_depth"`
	ChannelName  string `json:"channel_name"`
}

// pending is every message the channel still holds: queued, in flight or deferred.
func (c nsqChannelStats) pending() int { return int(c.Depth) + c.InFlight + c.Deferred }

type nsqTopicStats struct {
	TopicName string            `json:"topic_name"`
	Depth     int64             `json:"depth"`
	Channels  []nsqChannelStats `json:"channels"`
}

func (n *nsqd) topicStats(t testing.TB, topic string) (nsqTopicStats, bool) {
	t.Helper()
	var out struct {
		Topics []nsqTopicStats `json:"topics"`
	}
	if err := json.Unmarshal(n.http(t, http.MethodGet, "/stats?format=json&topic="+topic, ""), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Topics) == 0 {
		return nsqTopicStats{}, false
	}
	return out.Topics[0], true
}

func (n *nsqd) channelStats(t testing.TB, topic, channel string) nsqChannelStats {
	t.Helper()
	ts, ok := n.topicStats(t, topic)
	if !ok {
		t.Fatalf("topic %q does not exist", topic)
	}
	for _, c := range ts.Channels {
		if c.ChannelName == channel {
			return c
		}
	}
	t.Fatalf("channel %q does not exist on topic %q", channel, topic)
	return nsqChannelStats{}
}

// waitPending waits until the channel holds exactly want messages.
func (n *nsqd) waitPending(t testing.TB, topic, channel string, want int) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var got int
	for time.Now().Before(deadline) {
		got = n.channelStats(t, topic, channel).pending()
		if got == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("channel %s/%s holds %d messages, want %d", topic, channel, got, want)
}

func (n *nsqd) inputConfig(t testing.TB, topic, channel string) string {
	t.Helper()
	return fmt.Sprintf("nsqd_tcp_addresses: [%q]\nlookupd_http_addresses: []\ntopic: %s\nchannel: %s\n", n.addr(t, "4150"), topic, channel)
}

func openNSQSource(t *testing.T, cfg string, forceMaxAttempts bool) *Source {
	t.Helper()
	is := is.New(t)
	s := &Source{newReader: buildInput}
	s.config.Input = InputConfig{Type: "nsq", Config: cfg}
	s.config.MaxPending, s.config.ShutdownGrace = 1000, 10*time.Second
	m := productionManifest()
	m.inputs["nsq"] = nsqEvidenceEntry(forceMaxAttempts)
	is.NoErr(s.config.validate(m))
	is.NoErr(s.Open(context.Background(), nil))
	return s
}

func nsqTopic(t *testing.T) string {
	name := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		return '_'
	}, strings.ToLower(t.Name()))
	return name[max(0, len(name)-60):]
}

// nsqEnv is the helper child's environment for a nsq pipeline into a file.
func nsqEnv(cfg, out string) []string {
	return []string{envInType + "=nsq", envInConfig + "=" + cfg, envOutPath + "=" + out, envSettle + "=300"}
}

func perBodyCounts(t *testing.T, out string) map[string]int {
	t.Helper()
	m := map[string]int{}
	for line, c := range countLines(t, out) {
		m[bodyOf(t, line)] += c
	}
	return m
}

// nsqRawConsumer speaks the nsqd TCP protocol directly: it subscribes, takes n
// messages without finishing any, and drops the connection. go-nsq would hold
// the connection open until its handlers respond.
func nsqRawConsumer(t *testing.T, addr, topic, channel string, n int) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(15 * time.Second))
	frame := func() (int32, []byte) {
		var size, ftype int32
		if err := binary.Read(conn, binary.BigEndian, &size); err != nil {
			t.Fatal(err)
		}
		if err := binary.Read(conn, binary.BigEndian, &ftype); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, size-4)
		if _, err := io.ReadFull(conn, data); err != nil {
			t.Fatal(err)
		}
		return ftype, data
	}
	fmt.Fprint(conn, "  V2")
	fmt.Fprintf(conn, "SUB %s %s\n", topic, channel)
	if _, data := frame(); string(data) != "OK" {
		t.Fatalf("SUB answered %q", data)
	}
	fmt.Fprintf(conn, "RDY %d\n", n)
	for got := 0; got < n; {
		if ftype, _ := frame(); ftype == 2 { // a message
			got++
		}
	}
}

// TestNSQEphemeralChannelDeletedOnDisconnect is the evidence for refusing
// #ephemeral names: nsqd deletes an ephemeral channel when its last consumer
// disconnects, and the messages the consumer held go with it.
func TestNSQEphemeralChannelDeletedOnDisconnect(t *testing.T) {
	n := startNSQD(t, "")
	topic, channel := nsqTopic(t), "c#ephemeral"
	n.http(t, http.MethodPost, "/topic/create?topic="+topic, "")

	// A durable channel on the same topic, as the control: it keeps its messages.
	n.createChannel(t, topic, "durable")
	n.publish(t, topic, "x", "y", "z")

	// The ephemeral channel exists only while a consumer is subscribed; messages
	// published before it was created do not reach it, so publish again once the
	// subscription is in place.
	conn, err := net.DialTimeout("tcp", n.addr(t, "4150"), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	go func() {
		time.Sleep(500 * time.Millisecond)
		n.publish(t, topic, "p", "q", "r")
	}()
	nsqRawConsumer(t, n.addr(t, "4150"), topic, channel, 3)

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ts, ok := n.topicStats(t, topic)
		if ok {
			names := map[string]bool{}
			for _, c := range ts.Channels {
				names[c.ChannelName] = true
			}
			if !names[channel] && names["durable"] {
				return // the ephemeral channel is gone with its three unfinished messages; the durable one stays
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("the ephemeral channel still exists after its last consumer left")
}

// TestNSQOutputLosesAcknowledgedMessagesOnBrokerKill is the evidence for refusing
// the nsq output. nsqd answers OK to a publish while the message is in its memory
// queue; a SIGKILL of nsqd afterwards loses it. A destination that reported such
// a write as done would make Conduit acknowledge the record upstream (invariant 1).
// The control shows a graceful stop keeps the messages: the loss is the missing
// fsync before the reply, not the data path.
func TestNSQOutputLosesAcknowledgedMessagesOnBrokerKill(t *testing.T) {
	is := is.New(t)
	for _, tc := range []struct {
		name     string
		stop     func(testing.TB, *container)
		wantKept int64
	}{
		{"sigkill", func(t testing.TB, c *container) { c.kill(t) }, 0},
		{"graceful_stop_control", func(t testing.TB, c *container) { c.stop(t) }, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			n := startNSQD(t, dir)
			topic, channel := nsqTopic(t), "c"
			n.createChannel(t, topic, channel)
			n.publish(t, topic, "1", "2", "3", "4", "5") // each answered 200 OK
			tc.stop(t, n.container)
			n.start(t)
			n.waitReady(t)
			// The topic is recreated lazily; count what survived on the channel.
			kept := int64(0)
			if _, ok := n.topicStats(t, topic); ok {
				kept = n.channelStatsOr(t, topic, channel)
			}
			is.Equal(kept, tc.wantKept)
		})
	}
}

// channelStatsOr returns the pending count of a channel that may not exist.
func (n *nsqd) channelStatsOr(t testing.TB, topic, channel string) int64 {
	t.Helper()
	ts, _ := n.topicStats(t, topic)
	var total int64 = ts.Depth
	for _, c := range ts.Channels {
		if c.ChannelName == channel {
			total += int64(c.pending())
		}
	}
	return total
}

// TestNSQChannelDeletedWhileRunningStallsThenSkips is the evidence that nsq is
// not class A. A second consumer group (channel) on the topic is the ordinary NSQ
// fan-out setup. The operator deletes the channel this source reads (nsqadmin has
// a button for it) while producers keep publishing:
//
//   - the Bento input's client does not subscribe again: the source idles, with no
//     error, and delivers nothing from then on;
//   - after a restart the channel is created anew, at the current end of the
//     topic, so every record published since the deletion never reaches it.
//
// The records are not lost from the topic, but this consumer skips them without
// an error (invariants 3 and 6), and nothing in the Bento input lets the adapter
// notice. The message count of the old channel is gone with the channel.
func TestNSQChannelDeletedWhileRunningStallsThenSkips(t *testing.T) {
	is := is.New(t)
	n := startNSQD(t, "")
	topic, channel := nsqTopic(t), "c"
	n.createChannel(t, topic, channel)
	n.createChannel(t, topic, "other")
	n.publish(t, topic, "before-1", "before-2")
	cfg := n.inputConfig(t, topic, channel)

	s := openNSQSource(t, cfg, true)
	recs := readAll(t, s, 2, 2)
	for _, r := range recs {
		is.NoErr(s.Ack(context.Background(), r.Position))
	}
	n.waitPending(t, topic, channel, 0)

	n.http(t, http.MethodPost, "/channel/delete?topic="+topic+"&channel="+channel, "")
	n.publish(t, topic, "gap-1", "gap-2", "gap-3")

	// Stalled: nothing arrives and nothing fails, and the channel stays gone.
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_, err := s.ReadN(ctx, 10)
	is.True(errors.Is(err, context.DeadlineExceeded)) // idle, not failed
	ts, _ := n.topicStats(t, topic)
	for _, c := range ts.Channels {
		is.True(c.ChannelName != channel) // the client never subscribed again
	}
	is.NoErr(s.Teardown(context.Background()))

	// Restart: the channel exists again, from the end of the topic.
	s2 := openNSQSource(t, cfg, true)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ts, ok := n.topicStats(t, topic); ok && len(ts.Channels) == 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	n.publish(t, topic, "after-1")
	got := bodies(readAll(t, s2, 1, 1))
	t.Logf("delivered after the restart: %v (the gap records gap-1..gap-3 are in the topic and in the other channel)", got)
	is.Equal(got, []string{"after-1"}) // gap-1..3 skipped
	is.NoErr(s2.Teardown(context.Background()))
}

// TestNSQDefaultMaxAttemptsDropsMessage: Bento defaults max_attempts to 5 and
// go-nsq finishes, which deletes at nsqd, a message delivered more often than
// that. A message abandoned by a killed process six times is not delivered a
// seventh time: a second silent path for loss on this input.
func TestNSQDefaultMaxAttemptsDropsMessage(t *testing.T) {
	is := is.New(t)
	n := startNSQD(t, "")
	topic, channel := nsqTopic(t), "c"
	n.createChannel(t, topic, channel)
	n.publish(t, topic, "the-one")
	cfg := n.inputConfig(t, topic, channel)
	out := filepath.Join(t.TempDir(), "out.log")

	delivered := 0
	for i := 0; i < 8; i++ {
		h := startHelper(t, append(nsqEnv(cfg, out), envWritePause+"=1")...)
		select {
		case <-h.done:
		case <-h.paused:
			delivered++
			h.killAtPause(t)
			continue
		case <-time.After(60 * time.Second):
			t.Fatal("the pipeline neither paused nor exited")
		}
		break // exited without a delivery: the message is gone
	}
	t.Logf("the message was delivered %d times before the client stopped delivering it", delivered)
	is.True(delivered <= 6) // max_attempts=5 allows 6 deliveries, then the client deletes it
	n.waitPending(t, topic, channel, 0)
}

// TestNSQRefusedByProduction: the shipped manifest refuses the nsq input and
// output with a class and the reason.
func TestNSQRefusedByProduction(t *testing.T) {
	is := is.New(t)
	m := productionManifest()
	_, err := m.admitInput("nsq", "topic: t\nchannel: c\n")
	is.Equal(CodeOf(err), CodeInputClassRefused)
	is.True(strings.Contains(err.Error(), "stall"))
	_, err = m.admitOutput("nsq", "nsqd_tcp_address: h:1\ntopic: t\n")
	is.Equal(CodeOf(err), CodeOutputClassRefused)
}
