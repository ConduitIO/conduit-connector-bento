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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/warpstreamlabs/bento/public/service"
)

// metaPrefix is put in front of every Bento message metadata key, so Bento
// metadata cannot collide with opencdc.* or conduit.* keys.
const metaPrefix = "bento.meta."

// Source runs one admitted Bento input as a Conduit source.
//
// The source drives the input through service.OwnedInput only (see host.go) and
// keeps every batch's ack function in a [ledger]. The ack function is called
// with nil only from Source.Ack's path, after Conduit acknowledged every record
// of the batch (invariant 1). There is no consumer function, no output component
// and no stream between the input and this type, so nothing can acknowledge on
// the connector's behalf.
type Source struct {
	sdk.UnimplementedSource

	config SourceConfig

	// newReader builds the Bento input. A field so tests can stand in a
	// component that records ack calls.
	newReader func(*admitted) (inputReader, error)

	check   *fileCheck
	session string
	reader  inputReader
	ledger  *ledger

	// mu guards carry, ended and stalled; ReadN is called by one goroutine at a
	// time, Ack runs concurrently but touches only the ledger.
	mu      sync.Mutex
	carry   []opencdc.Record
	ended   bool
	stalled bool
}

// NewSource returns the source wrapped in the default middleware.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{newReader: buildInput})
}

// Config returns the source configuration.
func (s *Source) Config() sdk.SourceConfig { return &s.config }

// Open builds the Bento input. A position from an earlier run is checked
// against the configured input: if the input's identity changed, the source
// refuses to start unless acceptIdentityChange carries the new identity.
func (s *Source) Open(ctx context.Context, pos opencdc.Position) error {
	a := s.config.admitted
	if a == nil {
		return newErr(CodeConfigInvalid, kindInput, "configure the connector before opening it", "the source was not validated")
	}

	if len(pos) > 0 {
		p, err := decodePosition(pos)
		if err != nil {
			return err
		}
		// Invariant 2: a position names the input it belongs to. A changed
		// topic, queue or path is a different stream, and continuing would
		// silently start somewhere else.
		// guard: bento-identity-change-refused tests=TestOpenRefusesIdentityChange
		if (p.Type != a.entry.Name || p.Identity != a.identity) && s.config.AcceptIdentityChange != a.identity {
			return newErr(CodeIdentityChanged, "input.config",
				fmt.Sprintf("if the change is intended, set acceptIdentityChange to %q once; otherwise restore the previous input configuration", a.identity),
				"the stored position belongs to a different input than the configured %q (identity changed)", a.entry.Name)
		}
	}

	if a.entry.Check != nil {
		s.check = a.entry.Check(a.cfg)
		if err := s.verifyInput(); err != nil {
			return err
		}
	}
	reader, err := s.newReader(a)
	if err != nil {
		return err
	}
	var sid [8]byte
	if _, err := rand.Read(sid[:]); err != nil {
		_ = reader.Close(context.WithoutCancel(ctx))
		return fmt.Errorf("bento: session id: %w", err)
	}
	s.session = hex.EncodeToString(sid[:])
	s.reader = reader
	s.ledger = newLedger()
	return nil
}

// Read returns one record. The SDK's pipeline path reads through ReadN even
// with batching off, but code that calls Source.Read directly (the SDK
// acceptance harness, passthrough-mode callers) got "action Read is not
// implemented" without it. It shares ReadN's ledger and ack path, so
// invariant 1 holds on both paths.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	recs, err := s.ReadN(ctx, 1)
	if err != nil {
		return opencdc.Record{}, err
	}
	return recs[0], nil
}

// ReadN returns up to n records. It blocks until there is one, the context is
// cancelled or the input fails. When the context is cancelled it first returns
// records it already holds, then the context error (graceful stop).
func (s *Source) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for {
		if len(s.carry) > 0 {
			k := min(n, len(s.carry))
			out := s.carry[:k:k]
			s.carry = s.carry[k:]
			return out, nil
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.ended {
			// A finished input (a file that was read to its end) is idle, not
			// failed. Errors never turn into this path.
			return nil, sdk.ErrBackoffRetry
		}

		if !s.ledger.hasRoom(s.config.MaxPending) {
			if err := s.waitForRoom(ctx); err != nil {
				return nil, err
			}
			continue
		}

		batch, ack, err := s.reader.ReadBatch(ctx)
		switch {
		case err == nil:
		case errors.Is(err, service.ErrEndOfInput):
			// Bento's file input reports the end after a scanner error as well.
			// Check the files again before going idle.
			if verr := s.finishInput(); verr != nil {
				return nil, verr
			}
			s.ended = true
			continue
		case ctx.Err() != nil && errors.Is(err, ctx.Err()):
			return nil, ctx.Err()
		default:
			// An input that died must not look idle: the error is returned,
			// never converted to ErrBackoffRetry.
			return nil, s.config.admitted.redact(&Error{
				Code: CodeSourceRead, Path: kindInput, Msg: "the Bento input " + s.config.admitted.entry.Name + " failed while reading",
				Fix: "the upstream still holds every record that was not acknowledged; fix the input and restart the pipeline", Err: err,
			})
		}

		seq := s.ledger.add(ack, len(batch))
		recs, err := s.records(seq, batch)
		if err != nil {
			// The batch stays in the ledger and is handed back at teardown.
			return nil, err
		}
		s.carry = recs
		if len(batch) == 0 {
			// Nothing to deliver and nothing for Conduit to acknowledge.
			if err := s.ledger.releaseReady(ctx); err != nil {
				return nil, err
			}
		}
	}
}

// finishInput runs the entry's check at the end of the input.
func (s *Source) finishInput() error {
	if s.check == nil {
		return nil
	}
	if err := s.check.finish(); err != nil {
		var e *Error
		if errors.As(err, &e) {
			return s.config.admitted.redact(e)
		}
		return err
	}
	return nil
}

// verifyInput runs the entry's independent file check, if it has one.
func (s *Source) verifyInput() error {
	if s.check == nil {
		return nil
	}
	if err := s.check.verify(); err != nil {
		var e *Error
		if errors.As(err, &e) {
			return s.config.admitted.redact(e)
		}
		return err
	}
	return nil
}

// waitForRoom blocks until an ack frees room or the context is done. The first
// time it blocks per stall it logs why, so a stalled pipeline is not silent.
func (s *Source) waitForRoom(ctx context.Context) error {
	if !s.stalled {
		s.stalled = true
		batches, records, oldest := s.ledger.stats()
		sdk.Logger(ctx).Warn().
			Int("pending_batches", batches).Int("pending_records", records).
			Dur("oldest_pending", oldest.Round(time.Millisecond)).Int("maxPending", s.config.MaxPending).
			Msg("bento source is waiting for Conduit to acknowledge records (maxPending reached)")
	}
	select {
	case <-s.ledger.wake:
		s.stalled = false
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// records converts a batch to records. Every record gets a position that names
// its place in the ledger.
func (s *Source) records(seq uint64, batch service.MessageBatch) ([]opencdc.Record, error) {
	a := s.config.admitted
	out := make([]opencdc.Record, len(batch))
	for i, m := range batch {
		// AsBytes can return the message's own buffer; the SDK takes ownership
		// of what we return, so copy.
		body, err := m.AsBytes()
		if err != nil {
			// Never deliver an empty payload in place of a message that cannot
			// be rendered (invariant 6): stop the pipeline instead.
			return nil, &Error{
				Code: CodeSourceRead, Path: kindInput, Msg: fmt.Sprintf("a message of input %s has no byte form", a.entry.Name),
				Fix: "the batch is handed back to the upstream at teardown", Err: err,
			}
		}
		meta := opencdc.Metadata{"bento.input.type": a.entry.Name}
		_ = m.MetaWalk(func(k, v string) error {
			meta[metaPrefix+k] = v
			return nil
		})
		if s.check != nil {
			s.check.deliver(meta[metaPrefix+"path"])
		}
		pos := position{Session: s.session, Seq: seq, Idx: i, Type: a.entry.Name, Identity: a.identity}.encode()
		out[i] = sdk.Util.Source.NewRecordCreate(pos, meta, nil, opencdc.RawData(bytes.Clone(body)))
	}
	return out, nil
}

// Ack records that Conduit acknowledged the record at pos. When that completes
// the oldest open batches, they are acknowledged upstream, in read order.
func (s *Source) Ack(ctx context.Context, pos opencdc.Position) error {
	p, err := decodePosition(pos)
	if err != nil {
		return err
	}
	if p.Session != s.session {
		// A position from another run cannot belong to a batch of this run.
		// This is not an error: after a restart Conduit does not ack old
		// positions, so reaching this means a duplicate or stale ack.
		return nil
	}
	if err := s.ledger.complete(p.Seq, p.Idx); err != nil {
		return err
	}
	return s.ledger.releaseReady(ctx)
}

// Teardown hands every batch that is still open back to the input with a nack,
// then closes the input. A nack is never an ack, so records Conduit did not
// acknowledge stay with the upstream. If the input does not close within
// shutdownGrace the error is returned (the upstream still holds the records;
// this is slow, not lossy).
func (s *Source) Teardown(ctx context.Context) error {
	if s.reader == nil {
		return nil
	}
	log := sdk.Logger(ctx)
	nacked, nerr := s.ledger.nackAll(ctx)
	if nerr != nil {
		log.Warn().Err(nerr).Int("batches", nacked).Msg("bento input reported errors while batches were handed back")
	}

	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.config.ShutdownGrace)
	defer cancel()
	if err := s.reader.Close(cctx); err != nil {
		return &Error{
			Code: CodeShutdownUnclean, Path: kindInput, Msg: "the Bento input did not close within shutdownGrace",
			Fix: "the upstream still holds every unacknowledged record; restart the pipeline, and raise shutdownGrace if the input needs longer", Err: err,
		}
	}
	return nil
}
