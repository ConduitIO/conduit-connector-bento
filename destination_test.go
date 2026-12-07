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
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matryer/is"
	"github.com/warpstreamlabs/bento/public/service"
)

// fakeWriter stands in for a Bento output.
type fakeWriter struct {
	writeFn func(ctx context.Context, b service.MessageBatch) error
	closed  bool
}

func (f *fakeWriter) WriteBatch(ctx context.Context, b service.MessageBatch) error {
	return f.writeFn(ctx, b)
}

func (f *fakeWriter) Close(context.Context) error { f.closed = true; return nil }

func openFakeDestination(t *testing.T, w *fakeWriter, mutate ...func(*DestinationConfig)) *Destination {
	t.Helper()
	is := is.New(t)
	d := &Destination{newWriter: func(*admitted) (outputWriter, error) { return w, nil }}
	d.config.Output = OutputConfig{Type: "test_memory", Config: "store: fake"}
	d.config.WriteTimeout, d.config.ShutdownGrace = 2*time.Second, time.Second
	for _, m := range mutate {
		m(&d.config)
	}
	is.NoErr(d.config.validate(admissions))
	is.NoErr(d.Open(context.Background()))
	return d
}

// failAt returns a writer whose batch fails at the given indexes.
func failAt(idx ...int) *fakeWriter {
	return &fakeWriter{writeFn: func(_ context.Context, b service.MessageBatch) error {
		be := service.NewBatchError(b, errors.New("boom"))
		for _, i := range idx {
			be.Failed(i, fmt.Errorf("record %d refused", i))
		}
		return be
	}}
}

// TestWriteReturnsOnlyAfterOutput: Write does not return while the output has
// not reported (invariant 1).
func TestWriteReturnsOnlyAfterOutput(t *testing.T) {
	is := is.New(t)
	release := make(chan struct{})
	w := &fakeWriter{writeFn: func(ctx context.Context, _ service.MessageBatch) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	d := openFakeDestination(t, w)

	done := make(chan int, 1)
	go func() {
		n, _ := d.Write(context.Background(), testRecords(3, "r"))
		done <- n
	}()
	select {
	case <-done:
		t.Fatal("Write returned before the output reported a result")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)
	is.Equal(<-done, 3)
}

func TestWriteSuccessCountsAll(t *testing.T) {
	is := is.New(t)
	d := openFakeDestination(t, &fakeWriter{writeFn: func(context.Context, service.MessageBatch) error { return nil }})
	n, err := d.Write(context.Background(), testRecords(5, "r"))
	is.NoErr(err)
	is.Equal(n, 5)
	n, err = d.Write(context.Background(), nil)
	is.NoErr(err)
	is.Equal(n, 0)
}

// TestWriteReportsLongestSuccessfulPrefix: records after the first failure are
// not reported as written, even when the output stored some of them.
func TestWriteReportsLongestSuccessfulPrefix(t *testing.T) {
	tests := []struct {
		name string
		fail []int
		want int
		code string
	}{
		{"fail in the middle", []int{3}, 3, CodePartialWrite},
		{"two failures, first counts", []int{5, 2}, 2, CodePartialWrite},
		{"fail the last", []int{9}, 9, CodePartialWrite},
		{"fail the first", []int{0}, 0, CodeWriteFailed},
		{"fail all", []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, CodeWriteFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is := is.New(t)
			d := openFakeDestination(t, failAt(tt.fail...))
			n, err := d.Write(context.Background(), testRecords(10, "r"))
			is.Equal(n, tt.want)
			is.Equal(CodeOf(err), tt.code)
		})
	}
}

// TestWriteUnattributedFailureWritesNothing: a batch error that names no
// message, a plain error and a cancelled context all report zero records.
func TestWriteUnattributedFailureWritesNothing(t *testing.T) {
	is := is.New(t)
	d := openFakeDestination(t, &fakeWriter{writeFn: func(_ context.Context, b service.MessageBatch) error {
		return service.NewBatchError(b, errors.New("whole batch failed"))
	}})
	n, err := d.Write(context.Background(), testRecords(4, "r"))
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeWriteFailed)

	d = openFakeDestination(t, &fakeWriter{writeFn: func(context.Context, service.MessageBatch) error { return errors.New("plain") }})
	n, err = d.Write(context.Background(), testRecords(4, "r"))
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeWriteFailed)
}

// TestWriteTimeout: an output that never answers fails the write with a code.
func TestWriteTimeout(t *testing.T) {
	is := is.New(t)
	d := openFakeDestination(t, &fakeWriter{writeFn: func(ctx context.Context, _ service.MessageBatch) error {
		<-ctx.Done()
		return ctx.Err()
	}}, func(c *DestinationConfig) { c.WriteTimeout = 50 * time.Millisecond })
	n, err := d.Write(context.Background(), testRecords(2, "r"))
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeWriteTimeout)
}

// TestWritePartialThroughRealBento sends a batch with one poison record through
// Bento's own output machinery (not a fake) and checks the count. The output's
// error comes back with copied messages, so this fails if the connector reads
// the batch error in a way that finds no failed message.
func TestWritePartialThroughRealBento(t *testing.T) {
	is := is.New(t)
	resetQueues()
	d := &Destination{newWriter: buildOutput}
	d.config.Output = OutputConfig{Type: "test_memory", Config: "store: partial"}
	d.config.WriteTimeout, d.config.ShutdownGrace = 5*time.Second, 5*time.Second
	is.NoErr(d.config.validate(admissions))
	is.NoErr(d.Open(context.Background()))

	recs := testRecords(6, "r")
	recs[3].Metadata[poisonMetaKey] = "true"
	n, err := d.Write(context.Background(), recs)
	is.Equal(n, 3)
	is.Equal(CodeOf(err), CodePartialWrite)
	is.NoErr(d.Teardown(context.Background()))
}

// TestRealOutputFailureWritesNothing: a failing Bento output (the file output
// with a parent that is a regular file) must never report a record as written.
// Regression test: reading the batch error with Bento's indexed walk finds no
// failed message for this output, and the first version of Write then returned
// n == len(recs) together with the error.
func TestRealOutputFailureWritesNothing(t *testing.T) {
	is := is.New(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "out.log")
	d := openFileDestination(t, path) // "sub" does not exist yet
	// Open created "sub"; replace it with a regular file.
	is.NoErr(os.Remove(filepath.Join(dir, "sub")))
	is.NoErr(os.WriteFile(filepath.Join(dir, "sub"), []byte("a file, not a directory"), 0o600))

	n, err := d.Write(context.Background(), testRecords(2, "x"))
	is.True(err != nil)
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeWriteFailed)
	_ = d.Teardown(context.Background())
}

// TestAckOnlyAfterSync: the file output's data is made durable before Write
// returns, so Conduit acknowledges upstream only after the sync (invariant 1).
// The fake sync call records two things at the moment it runs: the data is
// already in the file (the output wrote first) and Write has not returned.
func TestAckOnlyAfterSync(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	d := openFileDestination(t, path)

	var syncedBeforeReturn, returned bool
	var linesAtSync int
	orig := syncPath
	t.Cleanup(func() { syncPath = orig })
	syncPath = func(p string) error {
		syncedBeforeReturn = !returned
		linesAtSync = len(countLines(t, p))
		return orig(p)
	}

	n, err := d.Write(context.Background(), testRecords(4, "s"))
	returned = true
	is.NoErr(err)
	is.Equal(n, 4)
	is.True(syncedBeforeReturn) // sync did not run before Write returned: no sync, or after
	is.Equal(linesAtSync, 4)    // the data was written before the sync
	is.NoErr(d.Teardown(context.Background()))
}

// TestSyncFailureWritesNothing: when the sync fails nothing is reported as
// written, so nothing is acknowledged upstream.
func TestSyncFailureWritesNothing(t *testing.T) {
	is := is.New(t)
	d := openFileDestination(t, filepath.Join(t.TempDir(), "out.log"))
	orig := syncPath
	t.Cleanup(func() { syncPath = orig })
	syncPath = func(string) error { return errors.New("disk on fire") }

	n, err := d.Write(context.Background(), testRecords(3, "s"))
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeSyncFailed)
	_ = d.Teardown(context.Background())
}
