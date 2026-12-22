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
	"context"
	"maps"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"go.uber.org/goleak"
)

// SDK v0.18.4 waits for Read in Teardown and skips the connector's Teardown
// when Read has not returned 30 s after its context ended. ReadN must return as
// soon as its context ends in every phase where it can block: the wait on the
// Bento input and the wait for room under maxPending. The source runs behind
// the real middleware chain, so ReadN runs in the SDK's read-ahead goroutine.
//
// A case only proves something if the read-ahead goroutine is inside the
// blocking call when Teardown runs; blockedIn is asserted on the goroutine
// stacks before Teardown.
func TestTeardown_WhileReadIsBlocked(t *testing.T) {
	tests := []struct {
		name       string
		maxPending int
		batches    [][]string
		// readN is the number of Reads that complete before the blocked one.
		readN     int
		blockedIn string
	}{
		{name: "waiting on the input", maxPending: 100, readN: 0, blockedIn: "(*fakeReader).ReadBatch"},
		{name: "waiting for room under maxPending", maxPending: 1, batches: scripted(1, 1), readN: 1, blockedIn: "(*Source).waitForRoom"},
	}
	// Batching off (sdk.batch.size 0 and sdk.batch.delay 0) is passthrough mode and
	// batching on goes through the SDK's read-ahead; the contract is the same
	// since SDK v0.18.5.
	modes := map[string]map[string]string{
		"passthrough": {"sdk.batch.size": "0", "sdk.batch.delay": "0"},
		"batching":    {"sdk.batch.size": "10", "sdk.batch.delay": "10ms"},
	}
	for _, tc := range tests {
		for mode, extra := range modes {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				defer goleak.VerifyNone(t, goleak.IgnoreCurrent())
				is := is.New(t)
				ctx := context.Background()

				f := &fakeReader{batches: tc.batches}
				s := sdk.SourceWithMiddleware(&Source{newReader: func(*admitted) (inputReader, error) { return f, nil }})
				cfg := map[string]string{
					"input.type": "test_memory", "input.config": "queue: fake",
					"maxPending": strconv.Itoa(tc.maxPending), "shutdownGrace": "2s",
				}
				maps.Copy(cfg, extra)
				is.NoErr(sdk.Util.ParseConfig(ctx, cfg, s.Config(), Connector.NewSpecification().SourceParams))
				is.NoErr(s.Open(ctx, nil))

				for range tc.readN {
					_, err := s.Read(ctx)
					is.NoErr(err)
				}
				readCtx, cancelRead := context.WithCancel(ctx)
				defer cancelRead()
				readDone := make(chan struct{})
				if extra["sdk.batch.size"] == "0" {
					// Passthrough has no read-ahead goroutine: the caller's
					// Read blocks in the connector. The SDK cancels the Read
					// context at Stop and Teardown; the test does the same.
					go func() {
						defer close(readDone)
						_, _ = s.Read(readCtx)
					}()
				} else {
					// Batching: the SDK's read-ahead goroutine blocks inside
					// ReadN on its own and Teardown stops it.
					close(readDone)
				}
				waitForStack(t, tc.blockedIn)
				cancelRead()
				select {
				case <-readDone:
				case <-time.After(5 * time.Second):
					t.Fatal("Read did not return after its context ended")
				}

				teardownDone := make(chan error, 1)
				go func() { teardownDone <- s.Teardown(ctx) }()
				select {
				case err := <-teardownDone:
					is.NoErr(err)
				case <-time.After(5 * time.Second):
					t.Fatal("Teardown did not return")
				}
				f.mu.Lock()
				is.True(f.closed) // the connector's Teardown ran (not skipped)
				f.mu.Unlock()
				// Invariant 1: teardown hands batches back, it never acks them.
				is.Equal(len(f.nilAcks()), 0)

				is.True(s.Open(ctx, nil) != nil) // Open after Teardown errors
			})
		}
	}
}

// Teardown without Open, and after a failed Open, must not fail or panic.
func TestTeardown_WithoutOpen(t *testing.T) {
	is.New(t).NoErr(NewSource().Teardown(context.Background()))
}

func TestTeardown_AfterFailedOpen(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	s := sdk.SourceWithMiddleware(&Source{newReader: func(*admitted) (inputReader, error) {
		return nil, newErr(CodeSourceStart, kindInput, "boom", "the input cannot start")
	}})
	cfg := map[string]string{"input.type": "test_memory", "input.config": "queue: fake"}
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, s.Config(), Connector.NewSpecification().SourceParams))
	is.True(s.Open(ctx, nil) != nil)
	is.NoErr(s.Teardown(ctx))
}

// waitForStack fails the test unless fn shows up on some goroutine's stack
// within 5 s.
func waitForStack(t *testing.T, fn string) {
	t.Helper()
	buf := make([]byte, 1<<20)
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.Stack(buf, true)
		if strings.Contains(string(buf[:n]), fn) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("no goroutine is blocked in %s; the case does not exercise it\n%s", fn, buf[:n])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Code that calls Source.Read directly (the SDK acceptance harness) failed with
// "action Read is not implemented" before Source.Read existed. A record read
// through Read is acknowledged upstream only after Conduit acks it.
func TestPassthroughRead_DeliversAndAcksAfterConduit(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	f := &fakeReader{batches: scripted(1)}
	s := sdk.SourceWithMiddleware(&Source{newReader: func(*admitted) (inputReader, error) { return f, nil }})
	cfg := map[string]string{
		"input.type": "test_memory", "input.config": "queue: fake",
		"sdk.batch.size": "0", "sdk.batch.delay": "0",
	}
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, s.Config(), Connector.NewSpecification().SourceParams))
	is.NoErr(s.Open(ctx, nil))

	rec, err := s.Read(ctx)
	is.NoErr(err)
	is.Equal(len(f.nilAcks()), 0) // Invariant 1: not acked on read
	is.NoErr(s.Ack(ctx, rec.Position))
	is.Equal(f.nilAcks(), []int{0})
	is.NoErr(s.Teardown(ctx))
}
