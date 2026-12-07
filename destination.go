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
	"errors"
	"fmt"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/warpstreamlabs/bento/public/service"
)

// Destination runs one admitted Bento output as a Conduit destination.
//
// Write converts the records to Bento messages (the serialized record, in the
// format of sdk.record.format, OpenCDC JSON by default) and calls the output's
// WriteBatch, which blocks until the output reports success or failure. Batching
// is Conduit's (sdk.batch.size, sdk.batch.delay); Bento's own batching is not
// available.
type Destination struct {
	sdk.UnimplementedDestination

	config DestinationConfig

	// newWriter builds the Bento output. A field so tests can stand in a fake.
	newWriter func(*admitted) (outputWriter, error)
	writer    outputWriter
	// broken is the failure that made the output unusable (TornWrites outputs).
	broken error
}

// NewDestination returns the destination wrapped in the default middleware.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{newWriter: buildOutput})
}

// Config returns the destination configuration.
func (d *Destination) Config() sdk.DestinationConfig { return &d.config }

// Open builds the Bento output.
func (d *Destination) Open(context.Context) error {
	a := d.config.admitted
	if a == nil {
		return newErr(CodeConfigInvalid, kindOutput, "configure the connector before opening it", "the destination was not validated")
	}
	if a.entry.Prepare != nil {
		if err := a.entry.Prepare(a.cfg); err != nil {
			return err
		}
	}
	w, err := d.newWriter(a)
	if err != nil {
		return err
	}
	d.writer = w
	d.broken = nil
	return nil
}

// Write writes the records and returns how many, from the start of recs, are
// stored. It returns only after the output has reported a result for them
// (invariant 1: Conduit acknowledges upstream only after Write returns).
//
// Return mapping: nil from the output means every record is written. A batch
// error that names failed messages returns the length of the longest prefix
// with no failure, because Conduit treats records after the first failure as
// not written even when the output wrote some of them (they are written again
// after the retry: duplicates, not loss). Any other error returns 0.
func (d *Destination) Write(ctx context.Context, recs []opencdc.Record) (int, error) {
	if len(recs) == 0 {
		return 0, nil
	}
	a0 := d.config.admitted
	entry := a0.entry
	if d.broken != nil {
		return 0, &Error{
			Code: CodeOutputUnusable, Path: kindOutput, Msg: "an earlier write failed and may have left a partial message in the output",
			Fix: "restart the connector: opening it again repairs the tail; nothing is reported as written until then", Err: d.broken,
		}
	}
	msgs := make(service.MessageBatch, len(recs))
	for i := range recs {
		msg := service.NewMessage(recs[i].Bytes())
		for k, v := range recs[i].Metadata {
			msg.MetaSetMut(k, v)
		}
		msgs[i] = msg
	}

	wctx, cancel := context.WithTimeout(ctx, d.config.WriteTimeout)
	defer cancel()
	// Invariant 1: this call returns only after the output reported a result.
	err := d.writeMessages(wctx, entry, msgs)
	if err != nil && entry.TornWrites {
		d.broken = err
	}
	if err == nil {
		return d.makeDurable(len(recs), entry)
	}
	if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		return 0, a0.redact(&Error{
			Code: CodeWriteTimeout, Path: "writeTimeout", Msg: fmt.Sprintf("the output did not report a result within %s", d.config.WriteTimeout),
			Fix: "check that the destination system is reachable, or raise writeTimeout", Err: err,
		})
	}

	var be *service.BatchError
	if !entry.TornWrites && errors.As(err, &be) {
		if prefix, ok := failedPrefix(be, msgs); ok && prefix > 0 {
			return prefix, a0.redact(&Error{
				Code: CodePartialWrite, Path: kindOutput,
				Msg: fmt.Sprintf("the output wrote the first %d of %d records and failed on the rest", prefix, len(recs)),
				Fix: "the failed records are retried by the pipeline; fix the cause shown", Err: err,
			})
		}
	}
	return 0, a0.redact(&Error{Code: CodeWriteFailed, Path: kindOutput, Msg: "the output failed the write", Fix: "the records are retried by the pipeline; fix the cause shown", Err: err})
}

// makeDurable runs the entry's AfterWrite hook (fsync) and reports n records
// written only if it succeeds.
func (d *Destination) makeDurable(n int, e *entry) (int, error) {
	if e.AfterWrite == nil {
		return n, nil
	}
	if serr := e.AfterWrite(d.config.admitted.cfg); serr != nil {
		if e.TornWrites {
			d.broken = serr
		}
		return 0, d.config.admitted.redact(&Error{
			Code: CodeSyncFailed, Path: kindOutput, Msg: "the output wrote the records but they could not be made durable",
			Fix: "nothing is reported as written; the pipeline retries after the cause (disk, permissions) is fixed", Err: serr,
		})
	}
	return n, nil
}

// writeMessages sends the batch to the output. An output with TornWrites gets one
// message per call and no message after the first failure: Bento's batch wrapper
// keeps writing after a failure, which would put later messages behind a torn one.
func (d *Destination) writeMessages(ctx context.Context, e *entry, msgs service.MessageBatch) error {
	if !e.TornWrites {
		return d.writer.WriteBatch(ctx, msgs) //nolint:wrapcheck // classified by the caller
	}
	for i := range msgs {
		if err := d.writer.WriteBatch(ctx, msgs[i:i+1]); err != nil {
			return err //nolint:wrapcheck // classified by the caller
		}
	}
	return nil
}

// failedPrefix reads a batch error and returns the length of the longest prefix
// of msgs with no failure. It reports ok=false when it cannot attribute every
// failure to a message of this batch; the caller then treats the whole batch as
// failed. Reporting a record as written when the output failed it would make
// Conduit acknowledge it upstream (invariant 1), so any doubt resolves to
// "nothing written".
//
// Bento's indexed walk (WalkMessagesIndexedBy) finds nothing when the output
// wrappers copied the messages, which they do for the single-message outputs, so
// the naive walk is used and cross-checked: the number of failed indexes must
// equal the number of indexed errors, and the message at each failed index must
// carry the body this call sent.
func failedPrefix(be *service.BatchError, msgs service.MessageBatch) (prefix int, ok bool) {
	want := be.IndexedErrors()
	if want == 0 {
		return 0, false
	}
	failed := map[int]struct{}{}
	consistent := true
	//nolint:staticcheck // WalkMessages is the only walk that works on copied messages; the result is cross-checked below.
	be.WalkMessages(func(i int, m *service.Message, merr error) bool {
		if merr == nil {
			return true
		}
		if i < 0 || i >= len(msgs) {
			consistent = false
			return false
		}
		got, gerr := m.AsBytes()
		sent, serr := msgs[i].AsBytes()
		if gerr != nil || serr != nil || !bytes.Equal(got, sent) {
			consistent = false
			return false
		}
		failed[i] = struct{}{}
		return true
	})
	if !consistent || len(failed) == 0 || len(failed) != want {
		return 0, false
	}
	prefix = len(msgs)
	for i := range failed {
		prefix = min(prefix, i)
	}
	return prefix, true
}

// Teardown closes the Bento output.
func (d *Destination) Teardown(ctx context.Context) error {
	if d.writer == nil {
		return nil
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.config.ShutdownGrace)
	defer cancel()
	if err := d.writer.Close(cctx); err != nil {
		return &Error{
			Code: CodeDestinationClose, Path: kindOutput, Msg: "the Bento output did not close within shutdownGrace",
			Fix: "raise shutdownGrace if the output needs longer to flush", Err: err,
		}
	}
	return nil
}
