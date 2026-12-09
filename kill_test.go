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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// The kill tests run a miniature pipeline (source, destination, ack after
// write, the order Conduit uses) in a child process, kill the child with
// SIGKILL at a chosen point, start it again and check what is on disk. The child
// is this test binary, re-executed with helperEnv set (see TestMain).

const helperEnv = "BENTO_TEST_HELPER"

// Helper environment: what the child runs.
const (
	envInType     = "BENTO_H_IN_TYPE"
	envInConfig   = "BENTO_H_IN_CONFIG"
	envOutPath    = "BENTO_H_OUT"
	envAckPause   = "BENTO_H_ACK_PAUSE"   // block after this many acks
	envWritePause = "BENTO_H_WRITE_PAUSE" // block after this many writes, before the ack
	envSettle     = "BENTO_H_SETTLE"      // wait this long (ms) before pausing, so upstream acks settle
)

// runHelper is the child process. It prints "ACKED <body>" after each
// acknowledgement returned, "WRITTEN <body>" after each write returned, and
// "PAUSED" when it blocks to be killed.
func runHelper(mode string) int {
	if mode != "pipeline" {
		fmt.Fprintln(os.Stderr, "unknown helper mode", mode)
		return 2
	}
	pause := func(key string) int {
		n, err := strconv.Atoi(os.Getenv(key))
		if err != nil {
			return -1
		}
		return n
	}
	ackPause, writePause := pause(envAckPause), pause(envWritePause)
	// A nil return from a Bento ack function means the ack was handed to the
	// input, not that the upstream has it: the input applies it on its own
	// goroutine. A kill right after an ack can therefore redeliver that record.
	// The settled variants wait for the upstream before pausing.
	settle := time.Duration(max(pause(envSettle), 0)) * time.Millisecond

	src := &Source{newReader: buildInput}
	src.config.Input = InputConfig{Type: os.Getenv(envInType), Config: os.Getenv(envInConfig)}
	src.config.MaxPending, src.config.ShutdownGrace = 100, 5*time.Second
	dst := &Destination{newWriter: buildOutput}
	dst.config.Output = OutputConfig{Type: "file", Config: "path: " + os.Getenv(envOutPath)}
	dst.config.WriteTimeout, dst.config.ShutdownGrace = 10*time.Second, 5*time.Second
	ctx := context.Background()
	for _, err := range []error{src.config.validate(admissions), dst.config.validate(admissions)} {
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	if err := src.Open(ctx, nil); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := dst.Open(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	acked, written, idle := 0, 0, 0
	// A broker input needs a moment to connect and may deliver late, so before
	// the first record the child waits up to ~12 s; afterwards, three idle reads.
	for idle < 3 || (written == 0 && idle < 30) {
		rctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
		recs, err := src.ReadN(rctx, 1)
		cancel()
		switch {
		case errors.Is(err, sdk.ErrBackoffRetry):
			idle++
			time.Sleep(150 * time.Millisecond)
			continue
		case errors.Is(err, context.DeadlineExceeded):
			idle++
			continue
		case err != nil:
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		idle = 0

		n, err := dst.Write(ctx, recs)
		if err != nil || n != len(recs) {
			fmt.Fprintln(os.Stderr, "write:", n, err)
			return 1
		}
		for _, r := range recs {
			fmt.Printf("WRITTEN %s\n", r.Payload.After.Bytes())
		}
		written += len(recs)
		if writePause >= 0 && written >= writePause {
			time.Sleep(settle)
			fmt.Println("PAUSED")
			select {} // killed here: written, not acknowledged
		}
		for _, r := range recs {
			if err := src.Ack(ctx, r.Position); err != nil {
				fmt.Fprintln(os.Stderr, "ack:", err)
				return 1
			}
			fmt.Printf("ACKED %s\n", r.Payload.After.Bytes())
			acked++
		}
		if ackPause >= 0 && acked >= ackPause {
			time.Sleep(settle)
			fmt.Println("PAUSED")
			select {}
		}
	}
	if err := src.Teardown(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := dst.Teardown(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

// helperRun is one run of the child.
type helperRun struct {
	cmd    *exec.Cmd
	lines  []string
	done   chan struct{}
	paused chan struct{}
	stderr *strings.Builder
}

func startHelper(t *testing.T, env ...string) *helperRun {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), append([]string{helperEnv + "=pipeline"}, env...)...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	h := &helperRun{cmd: cmd, done: make(chan struct{}), paused: make(chan struct{}), stderr: &strings.Builder{}}
	cmd.Stderr = h.stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	go func() {
		defer close(h.done)
		sc := bufio.NewScanner(stdout)
		var once bool
		for sc.Scan() {
			h.lines = append(h.lines, sc.Text())
			if sc.Text() == "PAUSED" && !once {
				once = true
				close(h.paused)
			}
		}
	}()
	return h
}

// killAtPause waits for the child to block, then kills it with SIGKILL.
func (h *helperRun) killAtPause(t *testing.T) {
	t.Helper()
	select {
	case <-h.paused:
	case <-h.done:
		t.Fatalf("helper exited before pausing: %s", h.stderr.String())
	case <-time.After(30 * time.Second):
		t.Fatal("helper did not pause")
	}
	if err := h.cmd.Process.Kill(); err != nil { // SIGKILL: no teardown, no flush
		t.Fatal(err)
	}
	_ = h.cmd.Wait()
	<-h.done
}

// finish waits for a clean exit.
func (h *helperRun) finish(t *testing.T) {
	t.Helper()
	select {
	case <-h.done:
	case <-time.After(60 * time.Second):
		t.Fatal("helper did not finish")
	}
	if err := h.cmd.Wait(); err != nil {
		t.Fatalf("helper failed: %v: %s", err, h.stderr.String())
	}
}

func (h *helperRun) with(prefix string) []string {
	var out []string
	for _, l := range h.lines {
		if rest, ok := strings.CutPrefix(l, prefix+" "); ok {
			out = append(out, rest)
		}
	}
	return out
}

func countLines(t *testing.T, path string) map[string]int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if l != "" {
			counts[l]++
		}
	}
	return counts
}

// bodyOf extracts the payload text from the destination's OpenCDC JSON line.
func bodyOf(t *testing.T, line string) string {
	t.Helper()
	var rec opencdc.Record
	if err := json.Unmarshal([]byte(line), &rec); err != nil {
		t.Fatalf("not an OpenCDC record %q: %v", line, err)
	}
	return string(rec.Payload.After.Bytes())
}

// TestKill9AtLeastOnce kills the pipeline with SIGKILL after a write and before
// its ack, and again after acks, and shows at-least-once delivery on a class A
// input (a directory queue that removes a message when it is acknowledged):
//
//   - nothing is lost: every message is in the output;
//   - a message acknowledged before a kill is not delivered again;
//   - the message written but not acknowledged at the first kill is delivered
//     again (a counted duplicate), and the output holds it twice.
func TestKill9AtLeastOnce(t *testing.T) {
	is := is.New(t)
	const total = 40
	dir := t.TempDir()
	for i := range total {
		is.NoErr(spoolPush(dir, i, fmt.Sprintf("m-%03d", i)))
	}
	out := filepath.Join(t.TempDir(), "out.log")
	env := []string{envInType + "=test_spool", envInConfig + "=dir: " + dir, envOutPath + "=" + out, envSettle + "=300"}

	// Run 1: ack 10 messages, write the 11th, die before acknowledging it.
	h1 := startHelper(t, append(env, envWritePause+"=11")...)
	h1.killAtPause(t)
	acked1 := h1.with("ACKED")
	is.Equal(len(acked1), 10)
	written1 := h1.with("WRITTEN")
	is.Equal(len(written1), 11)
	unacked := written1[10]

	// The 11th is in the output although it was never acknowledged: Write
	// returned only after the output stored it.
	found := 0
	for line, c := range countLines(t, out) {
		if bodyOf(t, line) == unacked {
			found += c
		}
	}
	is.Equal(found, 1)

	// Run 2: acknowledge 10 more, then die again right after an ack.
	h2 := startHelper(t, append(env, envAckPause+"=10")...)
	h2.killAtPause(t)
	acked2 := h2.with("ACKED")
	is.Equal(len(acked2), 10)

	// Run 3: finish.
	h3 := startHelper(t, env...)
	h3.finish(t)

	// Nothing is left in the queue.
	left, _ := filepath.Glob(filepath.Join(dir, "*.msg"))
	is.Equal(len(left), 0)

	// Every message is in the output.
	perBody := map[string]int{}
	for line, c := range countLines(t, out) {
		perBody[bodyOf(t, line)] += c
	}
	for i := range total {
		is.True(perBody[fmt.Sprintf("m-%03d", i)] >= 1) // lost record
	}
	// Acknowledged before a kill: delivered exactly once. (The one message
	// written before the first kill and acknowledged by the second run is the
	// duplicate counted below.)
	for _, b := range append(append([]string{}, acked1...), acked2...) {
		if b != unacked {
			is.Equal(perBody[b], 1)
		}
	}
	// Written, never acknowledged at the first kill: delivered again.
	is.Equal(perBody[unacked], 2)

	dups := 0
	for _, c := range perBody {
		dups += c - 1
	}
	for b, c := range perBody {
		if c > 1 {
			t.Logf("delivered %d times: %s", c, b)
		}
	}
	t.Logf("SIGKILL x2: %d messages, 0 lost, %d duplicate deliveries (the unacknowledged write)", total, dups)
	is.Equal(dups, 1)
}

// TestKill9RightAfterAck kills the pipeline immediately after an acknowledgement
// returned, without waiting for the upstream to apply it. A Bento ack function
// returning nil does not mean the upstream has the ack, so acknowledged records
// can come again (counted, never lost). This is the bound the README states.
func TestKill9RightAfterAck(t *testing.T) {
	is := is.New(t)
	const total = 30
	dir := t.TempDir()
	for i := range total {
		is.NoErr(spoolPush(dir, i, fmt.Sprintf("m-%03d", i)))
	}
	out := filepath.Join(t.TempDir(), "out.log")
	env := make([]string, 0, 5)
	env = append(env, envInType+"=test_spool", envInConfig+"=dir: "+dir, envOutPath+"="+out)

	h1 := startHelper(t, append(env, envAckPause+"=12")...)
	h1.killAtPause(t)
	h2 := startHelper(t, env...)
	h2.finish(t)

	perBody := map[string]int{}
	for line, c := range countLines(t, out) {
		perBody[bodyOf(t, line)] += c
	}
	dups := 0
	for i := range total {
		c := perBody[fmt.Sprintf("m-%03d", i)]
		is.True(c >= 1) // lost record
		dups += c - 1
	}
	left, _ := filepath.Glob(filepath.Join(dir, "*.msg"))
	is.Equal(len(left), 0)
	t.Logf("SIGKILL right after 12 acks: %d messages, 0 lost, %d redelivered (acknowledged but not yet applied upstream)", total, dups)
	is.True(dups <= 3)
}

// TestKill9FileReplay: the file input has no cursor, so after a SIGKILL the next
// run reads the file from its first line. Nothing is lost; the records that were
// already delivered come again (class R).
func TestKill9FileReplay(t *testing.T) {
	is := is.New(t)
	const total = 25
	var sb strings.Builder
	for i := range total {
		fmt.Fprintf(&sb, "line-%03d\n", i)
	}
	inFile := filepath.Join(t.TempDir(), "in.txt")
	is.NoErr(os.WriteFile(inFile, []byte(sb.String()), 0o600))
	out := filepath.Join(t.TempDir(), "out.log")
	env := make([]string, 0, 5)
	env = append(env, envInType+"=file", envInConfig+"=paths: ["+inFile+"]", envOutPath+"="+out)

	h1 := startHelper(t, append(env, envAckPause+"=10")...)
	h1.killAtPause(t)
	is.True(len(h1.with("ACKED")) >= 10)

	h2 := startHelper(t, env...)
	h2.finish(t)

	perBody := map[string]int{}
	for line, c := range countLines(t, out) {
		perBody[bodyOf(t, line)] += c
	}
	for i := range total {
		is.True(perBody[fmt.Sprintf("line-%03d", i)] >= 1) // lost record
	}
	dups := 0
	for _, c := range perBody {
		dups += c - 1
	}
	t.Logf("SIGKILL then restart on the file input: %d lines, 0 lost, %d replayed", total, dups)
	is.True(dups >= 10) // the records delivered before the kill came again
}
