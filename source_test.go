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
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/warpstreamlabs/bento/public/service"
)

// ackCall is one call into a Bento ack function.
type ackCall struct {
	batch int
	err   error
}

// fakeReader stands in for a Bento input. Every ack function it hands out
// records its argument, so a test can prove when (and with what) it was called.
type fakeReader struct {
	mu      sync.Mutex
	batches [][]string // scripted batches of message bodies
	next    int
	calls   []ackCall
	// readErr is returned once the script is used up, instead of blocking.
	readErr error
	// closeBlocks makes Close wait for its context.
	closeBlocks bool
	closed      bool
	// closedAfterCalls is len(calls) at the moment Close ran.
	closedAfterCalls int
	reads            int
}

func (f *fakeReader) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	f.mu.Lock()
	if f.next >= len(f.batches) {
		err := f.readErr
		f.mu.Unlock()
		if err != nil {
			return nil, nil, err
		}
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	idx := f.next
	f.next++
	f.reads++
	bodies := f.batches[idx]
	f.mu.Unlock()

	batch := make(service.MessageBatch, len(bodies))
	for i, b := range bodies {
		batch[i] = service.NewMessage([]byte(b))
		batch[i].MetaSetMut("n", "v")
	}
	return batch, func(_ context.Context, err error) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.calls = append(f.calls, ackCall{batch: idx, err: err})
		return nil
	}, nil
}

func (f *fakeReader) Close(ctx context.Context) error {
	f.mu.Lock()
	f.closed = true
	f.closedAfterCalls = len(f.calls)
	block := f.closeBlocks
	f.mu.Unlock()
	if block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (f *fakeReader) snapshot() []ackCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ackCall(nil), f.calls...)
}

func (f *fakeReader) nilAcks() []int {
	var out []int
	for _, c := range f.snapshot() {
		if c.err == nil {
			out = append(out, c.batch)
		}
	}
	return out
}

func scripted(sizes ...int) [][]string {
	out := make([][]string, len(sizes))
	for i, n := range sizes {
		out[i] = make([]string, n)
		for j := range out[i] {
			out[i][j] = "m"
		}
	}
	return out
}

// openFake returns an opened source reading from f.
func openFake(t *testing.T, f *fakeReader, mutate ...func(*SourceConfig)) *Source {
	t.Helper()
	is := is.New(t)
	s := &Source{newReader: func(*admitted) (inputReader, error) { return f, nil }}
	s.config.Input = InputConfig{Type: "test_memory", Config: "queue: fake"}
	s.config.MaxPending = 1 << 20
	s.config.ShutdownGrace = 2 * time.Second
	for _, m := range mutate {
		m(&s.config)
	}
	is.NoErr(s.config.validate(admissions))
	is.NoErr(s.Open(context.Background(), nil))
	return s
}

// readAll reads n records with ReadN calls of the given size.
func readAll(t *testing.T, s *Source, n, per int) []opencdc.Record {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var out []opencdc.Record
	for len(out) < n {
		recs, err := s.ReadN(ctx, per)
		if err != nil {
			t.Fatalf("ReadN after %d records: %v", len(out), err)
		}
		out = append(out, recs...)
	}
	return out
}

// TestSourceNeverAcksOnRead reads a thousand batches without a single Conduit
// ack and asserts the Bento input saw no ack call at all. Reading, buffering,
// a full ledger and time passing never acknowledge (invariant 1).
func TestSourceNeverAcksOnRead(t *testing.T) {
	is := is.New(t)
	sizes := make([]int, 1000)
	for i := range sizes {
		sizes[i] = 1 + i%3
	}
	f := &fakeReader{batches: scripted(sizes...)}
	s := openFake(t, f)

	total := 0
	for _, n := range sizes {
		total += n
	}
	recs := readAll(t, s, total, 7)
	is.Equal(len(recs), total)
	time.Sleep(20 * time.Millisecond)
	is.Equal(len(f.snapshot()), 0) // Bento saw an ack call with no Conduit ack

	// Teardown hands every batch back, and none of those calls is an ack.
	is.NoErr(s.Teardown(context.Background()))
	calls := f.snapshot()
	is.Equal(len(calls), 1000)
	for _, c := range calls {
		is.True(c.err != nil) // teardown must nack, never ack
	}
}

// TestAckWaitsForEveryRecord: a batch is acknowledged upstream when its last
// record is acknowledged by Conduit, not before.
func TestAckWaitsForEveryRecord(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(3)}
	s := openFake(t, f)
	recs := readAll(t, s, 3, 3)

	ctx := context.Background()
	is.NoErr(s.Ack(ctx, recs[0].Position))
	is.NoErr(s.Ack(ctx, recs[2].Position))
	is.Equal(len(f.nilAcks()), 0)          // record 1 is still open
	is.NoErr(s.Ack(ctx, recs[2].Position)) // a repeated ack changes nothing
	is.Equal(len(f.nilAcks()), 0)
	is.NoErr(s.Ack(ctx, recs[1].Position))
	is.Equal(f.nilAcks(), []int{0})
	is.NoErr(s.Ack(ctx, recs[1].Position)) // acks after settlement are ignored
	is.Equal(f.nilAcks(), []int{0})
}

// TestAckReleasesInReadOrder: Bento is acknowledged in read order even when
// Conduit acknowledges out of order.
func TestAckReleasesInReadOrder(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(1, 1, 1)}
	s := openFake(t, f)
	recs := readAll(t, s, 3, 1)

	ctx := context.Background()
	is.NoErr(s.Ack(ctx, recs[1].Position))
	is.NoErr(s.Ack(ctx, recs[2].Position))
	is.Equal(len(f.nilAcks()), 0) // batch 0 is still open: nothing may be acked
	is.NoErr(s.Ack(ctx, recs[0].Position))
	is.Equal(f.nilAcks(), []int{0, 1, 2})
}

// TestTeardownNacksOpenBatches: batches Conduit acknowledged are acked, the
// rest are nacked with a non-nil error, and the input is closed after the nacks
// (Close waits for outstanding acks, so the order is required).
func TestTeardownNacksOpenBatches(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(1, 1, 1, 1, 1)}
	s := openFake(t, f)
	recs := readAll(t, s, 5, 5)

	ctx := context.Background()
	is.NoErr(s.Ack(ctx, recs[0].Position))
	is.NoErr(s.Ack(ctx, recs[1].Position))
	is.NoErr(s.Teardown(ctx))

	calls := f.snapshot()
	is.Equal(len(calls), 5)
	is.Equal(f.nilAcks(), []int{0, 1}) // only what Conduit acknowledged
	for _, c := range calls[2:] {
		is.True(errors.Is(c.err, errNack)) // the rest are nacks
	}
	is.True(f.closed)
	is.Equal(f.closedAfterCalls, 5) // closed after every batch was settled
}

// TestTeardownReportsUncleanClose: an input that does not close within the
// grace period is a coded error, not a hang.
func TestTeardownReportsUncleanClose(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(1), closeBlocks: true}
	s := openFake(t, f, func(c *SourceConfig) { c.ShutdownGrace = 50 * time.Millisecond })
	readAll(t, s, 1, 1)

	start := time.Now()
	err := s.Teardown(context.Background())
	is.Equal(CodeOf(err), CodeShutdownUnclean)
	is.True(time.Since(start) < 2*time.Second)
	is.Equal(len(f.nilAcks()), 0) // the unclean close acked nothing
}

// TestMaxPendingBoundsReads: with maxPending records open the source stops
// calling ReadBatch until Conduit acknowledges.
func TestMaxPendingBoundsReads(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(1, 1, 1, 1, 1, 1)}
	s := openFake(t, f, func(c *SourceConfig) { c.MaxPending = 3 })

	recs := readAll(t, s, 3, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := s.ReadN(ctx, 1)
	is.True(errors.Is(err, context.DeadlineExceeded)) // blocked, not read
	is.Equal(f.reads, 3)                              // the input was not read past the bound

	is.NoErr(s.Ack(context.Background(), recs[0].Position))
	more := readAll(t, s, 1, 1)
	is.Equal(len(more), 1)
	is.Equal(f.reads, 4)
}

// TestReadErrorIsNotIdle: an input that fails must surface, not look idle.
func TestReadErrorIsNotIdle(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{readErr: errors.New("connection lost")}
	s := openFake(t, f)
	_, err := s.ReadN(context.Background(), 1)
	is.Equal(CodeOf(err), CodeSourceRead)
	is.True(!errors.Is(err, sdk.ErrBackoffRetry))
}

// TestEndOfInputIsIdle: an input that finished (a file read to its end) idles.
func TestEndOfInputIsIdle(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(2), readErr: service.ErrEndOfInput}
	s := openFake(t, f)
	recs := readAll(t, s, 2, 10)
	is.Equal(len(recs), 2)
	_, err := s.ReadN(context.Background(), 1)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
	// Still not acked: the end of the input does not acknowledge anything.
	is.Equal(len(f.nilAcks()), 0)
}

// TestReadNReturnsAtMostN: a batch larger than n is returned over several calls.
func TestReadNReturnsAtMostN(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: scripted(5)}
	s := openFake(t, f)
	ctx := context.Background()
	a, err := s.ReadN(ctx, 2)
	is.NoErr(err)
	b, err := s.ReadN(ctx, 2)
	is.NoErr(err)
	c, err := s.ReadN(ctx, 2)
	is.NoErr(err)
	is.Equal([]int{len(a), len(b), len(c)}, []int{2, 2, 1})
	is.Equal(f.reads, 1)
	all := append(append(a, b...), c...)
	for _, r := range all[:4] {
		is.NoErr(s.Ack(ctx, r.Position))
	}
	is.Equal(len(f.nilAcks()), 0) // the fifth record is still open
	is.NoErr(s.Ack(ctx, all[4].Position))
	is.Equal(f.nilAcks(), []int{0})
}

// TestAckFailureSurfacesAndIsNotRetried: when Bento refuses an ack the error is
// coded, and teardown does not hand the already consumed ack function back.
func TestAckFailureSurfacesAndIsNotRetried(t *testing.T) {
	is := is.New(t)
	calls := 0
	f := &fakeReader{}
	s := &Source{newReader: func(*admitted) (inputReader, error) { return failingAckReader{fakeReader: f, calls: &calls}, nil }}
	s.config.Input = InputConfig{Type: "test_memory", Config: "queue: fake"}
	s.config.MaxPending, s.config.ShutdownGrace = 10, time.Second
	is.NoErr(s.config.validate(admissions))
	is.NoErr(s.Open(context.Background(), nil))

	recs := readAll(t, s, 1, 1)
	err := s.Ack(context.Background(), recs[0].Position)
	is.Equal(CodeOf(err), CodeSourceAck)
	is.NoErr(s.Teardown(context.Background()))
	is.Equal(calls, 1) // not nacked again
}

type failingAckReader struct {
	*fakeReader
	calls *int
}

func (r failingAckReader) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	r.mu.Lock()
	if r.next > 0 {
		r.mu.Unlock()
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	r.next++
	r.mu.Unlock()
	return service.MessageBatch{service.NewMessage([]byte("x"))}, func(context.Context, error) error {
		*r.calls++
		return errors.New("ack refused")
	}, nil
}

// TestOpenRefusesIdentityChange: a stored position that belongs to another
// input stops the source, unless the new identity is accepted explicitly.
func TestOpenRefusesIdentityChange(t *testing.T) {
	is := is.New(t)
	newSource := func(queue, accept string) *Source {
		s := &Source{newReader: func(*admitted) (inputReader, error) { return &fakeReader{}, nil }}
		s.config.Input = InputConfig{Type: "test_memory", Config: "queue: " + queue}
		s.config.MaxPending, s.config.ShutdownGrace = 10, time.Second
		s.config.AcceptIdentityChange = accept
		is.NoErr(s.config.validate(admissions))
		return s
	}

	old := newSource("old-queue", "")
	pos := position{Session: "s", Type: "test_memory", Identity: old.config.admitted.identity}.encode()

	// Same input: resumes.
	is.NoErr(old.Open(context.Background(), pos))

	// Different queue: refused, and the error names the hash to accept.
	changed := newSource("new-queue", "")
	err := changed.Open(context.Background(), pos)
	is.Equal(CodeOf(err), CodeIdentityChanged)
	var e *Error
	is.True(errors.As(err, &e))
	is.True(containsStr(e.Fix, changed.config.admitted.identity))

	// A wrong hash is still refused.
	is.Equal(CodeOf(newSource("new-queue", "deadbeef").Open(context.Background(), pos)), CodeIdentityChanged)

	// The right hash accepts it.
	accepted := newSource("new-queue", changed.config.admitted.identity)
	is.NoErr(accepted.Open(context.Background(), pos))
}

func containsStr(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// TestOpenRefusesBadPositions: unknown versions and garbage are refused with
// codes, never misread.
func TestOpenRefusesBadPositions(t *testing.T) {
	is := is.New(t)
	s := &Source{newReader: func(*admitted) (inputReader, error) { return &fakeReader{}, nil }}
	s.config.Input = InputConfig{Type: "test_memory", Config: "queue: q"}
	s.config.MaxPending, s.config.ShutdownGrace = 10, time.Second
	is.NoErr(s.config.validate(admissions))

	is.Equal(CodeOf(s.Open(context.Background(), opencdc.Position(`{"v":2}`))), CodePositionVersion)
	is.Equal(CodeOf(s.Open(context.Background(), opencdc.Position(`not json`))), CodePositionInvalid)
}

// TestRecordShape: payload is the raw message body, Bento metadata is
// prefixed, the position names the input.
func TestRecordShape(t *testing.T) {
	is := is.New(t)
	f := &fakeReader{batches: [][]string{{"hello"}}}
	s := openFake(t, f)
	recs := readAll(t, s, 1, 1)
	r := recs[0]
	is.Equal(r.Operation, opencdc.OperationCreate)
	is.Equal(string(r.Payload.After.Bytes()), "hello")
	is.Equal(r.Metadata["bento.meta.n"], "v")
	is.Equal(r.Metadata["bento.input.type"], "test_memory")
	p, err := decodePosition(r.Position)
	is.NoErr(err)
	is.Equal(p.Type, "test_memory")
	is.Equal(p.Identity, s.config.admitted.identity)
}
