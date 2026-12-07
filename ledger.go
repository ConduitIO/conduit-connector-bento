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
	"fmt"
	"sync"
	"time"
)

// ackFunc is Bento's acknowledgement function (service.AckFunc): nil acks the
// batch upstream, a non-nil error nacks it.
type ackFunc = func(ctx context.Context, err error) error

// errNack is the cause passed to Bento when the connector gives a batch back
// (teardown, failure). A nack is never nil, so it can never become an ack.
var errNack = errors.New("bento adapter: batch handed back unacknowledged")

// batchEntry is one batch the Bento input handed out, with the ack function that
// is the only way to acknowledge it.
type batchEntry struct {
	seq       uint64
	ack       ackFunc
	n         int
	done      []bool
	remaining int
	readAt    time.Time
}

// ledger tracks the batches that were read from the Bento input and not yet
// acknowledged upstream.
//
// Invariant 1 (never acknowledge a record upstream before it is durably handled
// downstream): the only call that passes nil to a Bento ack function is in
// [ledger.releaseReady], and it runs only for entries whose every record was
// acknowledged by Conduit through Source.Ack. Bento acks are called in read
// order, one at a time.
type ledger struct {
	// ackMu serializes calls into Bento ack functions so that they happen in
	// read order even when Conduit acks from several goroutines. Lock order:
	// ackMu before mu.
	ackMu sync.Mutex

	mu      sync.Mutex
	entries []*batchEntry // not yet settled, ascending seq
	next    uint64        // seq of the next batch
	pending int           // records in entries
	wake    chan struct{} // signalled when pending shrinks
}

func newLedger() *ledger {
	return &ledger{wake: make(chan struct{}, 1)}
}

// hasRoom reports whether another batch may be read: pending records are below
// max. It bounds memory and how far the connector reads ahead of Conduit.
func (l *ledger) hasRoom(maxPending int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.pending < maxPending
}

// add records a batch of n records and returns its sequence number.
func (l *ledger) add(ack ackFunc, n int) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	seq := l.next
	l.next++
	l.entries = append(l.entries, &batchEntry{
		seq:       seq,
		ack:       ack,
		n:         n,
		done:      make([]bool, n),
		remaining: n,
		readAt:    time.Now(),
	})
	l.pending += n
	return seq
}

// complete marks record idx of batch seq as acknowledged by Conduit. Marking a
// record twice is harmless. A seq that was already settled is ignored; a seq
// that was never handed out is an error.
func (l *ledger) complete(seq uint64, idx int) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq >= l.next {
		return newErr(CodePositionInvalid, "", "do not edit stored positions",
			"position refers to batch %d, which was never read in this session", seq)
	}
	for _, e := range l.entries {
		if e.seq != seq {
			continue
		}
		if idx < 0 || idx >= e.n {
			return newErr(CodePositionInvalid, "", "do not edit stored positions",
				"position refers to record %d of a batch of %d", idx, e.n)
		}
		if !e.done[idx] {
			e.done[idx] = true
			e.remaining--
		}
		return nil
	}
	return nil // already settled
}

// releaseReady acknowledges upstream every leading batch whose records Conduit
// has all acknowledged, in read order. It is the only place a Bento ack function
// is called with nil.
//
// An error from a Bento ack function stops the cascade and is returned. The
// failed batch is settled (it is not nacked again at teardown, because Bento
// already consumed its ack function) and the upstream still holds it: the
// error ends the pipeline, and the restart redelivers.
func (l *ledger) releaseReady(ctx context.Context) error {
	l.ackMu.Lock()
	defer l.ackMu.Unlock()
	for {
		l.mu.Lock()
		if len(l.entries) == 0 || l.entries[0].remaining != 0 {
			l.mu.Unlock()
			return nil
		}
		head := l.entries[0]
		l.entries = l.entries[1:]
		l.pending -= head.n
		l.mu.Unlock()
		l.signal()

		// Invariant 1: a Bento ack is called only from here, after every record
		// of the batch was acknowledged by Conduit.
		// guard: bento-ack-only-after-ack tests=TestSourceNeverAcksOnRead|TestAckWaitsForEveryRecord|TestAckReleasesInReadOrder
		if err := head.ack(ctx, nil); err != nil {
			return &Error{
				Code: CodeSourceAck, Msg: fmt.Sprintf("the Bento input refused the ack of batch %d", head.seq),
				Fix: "the upstream still holds the records and redelivers them after a restart; check the input's connection",
				Err: err,
			}
		}
	}
}

// nackAll hands every batch that is still open back to the Bento input with a
// non-nil error. Nothing here ever passes nil.
func (l *ledger) nackAll(ctx context.Context) (nacked int, err error) {
	l.ackMu.Lock()
	defer l.ackMu.Unlock()
	l.mu.Lock()
	open := l.entries
	l.entries = nil
	l.pending = 0
	l.mu.Unlock()

	var errs []error
	for _, e := range open {
		// Invariant 1 and 7: teardown gives records back, it never confirms them.
		// guard: bento-nack-never-acks tests=TestTeardownNacksOpenBatches|TestSourceNeverAcksOnRead
		if nerr := e.ack(ctx, errNack); nerr != nil {
			errs = append(errs, nerr)
		}
		nacked++
	}
	return nacked, errors.Join(errs...)
}

// stats is a snapshot for logs and stall diagnosis.
func (l *ledger) stats() (batches, records int, oldest time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.entries) > 0 {
		oldest = time.Since(l.entries[0].readAt)
	}
	return len(l.entries), l.pending, oldest
}

func (l *ledger) signal() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}
