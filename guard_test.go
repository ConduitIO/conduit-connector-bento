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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/warpstreamlabs/bento/public/service"
)

// readUntilStop reads records until ReadN fails or the deadline passes, and
// returns the error it stopped with.
func readUntilStop(t *testing.T, s *Source) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for {
		recs, err := s.ReadN(ctx, 10)
		for _, r := range recs {
			if aerr := s.Ack(context.Background(), r.Position); aerr != nil {
				t.Fatalf("ack: %v", aerr)
			}
		}
		if err != nil {
			return err
		}
	}
}

func writeFile(t *testing.T, content []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(p, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// requireFailsClosed asserts that a source on cfg never goes idle over a file it
// cannot read: Open or ReadN fails with a coded read error, and the error does
// not repeat the path.
func requireFailsClosed(t *testing.T, cfg, path string) {
	t.Helper()
	s := &Source{newReader: buildInput}
	s.config.Input = InputConfig{Type: "file", Config: cfg}
	s.config.MaxPending, s.config.ShutdownGrace = 1000, 5*time.Second
	if err := s.config.validate(admissions); err != nil {
		t.Fatal(err)
	}
	err := s.Open(context.Background(), nil)
	if err == nil {
		err = readUntilStop(t, s)
		_ = s.Teardown(context.Background())
	}
	if errors.Is(err, sdk.ErrBackoffRetry) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the source went idle instead of failing: %v", err)
	}
	if got := CodeOf(err); got != CodeSourceRead {
		t.Fatalf("code %q, want %q: %v", got, CodeSourceRead, err)
	}
	if strings.Contains(err.Error(), path) || strings.Contains(err.Error(), filepath.Base(filepath.Dir(path))) {
		t.Fatalf("the error repeats the path: %v", err)
	}
}

// TestFileInputLongLineFailsClosed is the review's case: a line longer than the
// scanner's buffer used to end the file silently and leave the source idle with
// the lines after it never delivered. It must stop the pipeline with a coded
// error, whatever the scanner, and again after a restart.
func TestFileInputLongLineFailsClosed(t *testing.T) {
	long := strings.Repeat("x", 70000)
	tests := []struct {
		name    string
		content string
		scanner string
	}{
		{"default buffer, line over 64 KiB", "a\nb\n" + long + "\nc\nd\n", ""},
		{"max_buffer_size 1024, line of 2000", "a\nb\n" + strings.Repeat("y", 2000) + "\nc\n", "scanner: {lines: {max_buffer_size: 1024}}"},
		{"malformed JSON document", "{\"a\":1}\n{\"b\":\n{\"c\":3}\n", "scanner: {json_documents: {}}"},
		{"truncated JSON document at the end", "{\"a\":1}\n{\"b\":", "scanner: {json_documents: {}}"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, []byte(tt.content))
			cfg := fmt.Sprintf("paths: [%q]\n", path) + tt.scanner

			requireFailsClosed(t, cfg, path)
			requireFailsClosed(t, cfg, path) // a restart does not skip the file or go idle either
		})
	}
}

// TestFileInputLongLineLaterPathFailsClosed: a bad file after a good one stops
// the pipeline too, and a bad file is not skipped to reach the next.
func TestFileInputLongLineLaterPathFailsClosed(t *testing.T) {
	is := is.New(t)
	dir := t.TempDir()
	good := filepath.Join(dir, "1good.txt")
	bad := filepath.Join(dir, "2bad.txt")
	last := filepath.Join(dir, "3last.txt")
	is.NoErr(os.WriteFile(good, []byte("g1\ng2\n"), 0o600))
	is.NoErr(os.WriteFile(bad, []byte("b1\n"+strings.Repeat("z", 70000)+"\n"), 0o600))
	is.NoErr(os.WriteFile(last, []byte("l1\n"), 0o600))

	requireFailsClosed(t, fmt.Sprintf("paths: [%q, %q, %q]", good, bad, last), bad)
	_ = is
}

// TestFileInputAtTheLimitIsRead: a line exactly at the limit and a file that
// ends without a newline are read in full; the guard refuses only what the
// scanner cannot read.
func TestFileInputAtTheLimitIsRead(t *testing.T) {
	is := is.New(t)
	line := strings.Repeat("k", 1000) // below max_buffer_size 1024
	path := writeFile(t, []byte(line+"\nlast-without-newline"))
	s := openFileSource(t, fmt.Sprintf("paths: [%q]\nscanner: {lines: {max_buffer_size: 1024}}", path), nil)
	recs := readAll(t, s, 2, 10)
	is.Equal(len(recs), 2)
	is.NoErr(s.Teardown(context.Background()))
}

// TestFileInputGrownLongLineFailsClosed: the runtime half. A file that passed
// the check at Open and then grew a long line is caught at the end of the input,
// before the source goes idle.
func TestFileInputGrownLongLineFailsClosed(t *testing.T) {
	is := is.New(t)
	path := writeFile(t, []byte("a\nb\n"))
	s := openFileSource(t, fmt.Sprintf("paths: [%q]", path), nil) // check at Open passes

	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	is.NoErr(err)
	_, err = f.WriteString(strings.Repeat("g", 70000) + "\nafter\n")
	is.NoErr(err)
	is.NoErr(f.Close())

	err = readUntilStop(t, s)
	is.Equal(CodeOf(err), CodeSourceRead)
	_ = s.Teardown(context.Background())
}

// TestCheckRefusesNonRegularFiles: a pipe cannot be checked and read.
func TestCheckRefusesNonRegularFiles(t *testing.T) {
	is := is.New(t)
	err := newFileInputCheck(map[string]any{"paths": []any{t.TempDir()}}).verify() // a directory
	is.Equal(CodeOf(err), CodeSourceRead)
}

// TestFailureAtMessageIStopsThere: a fake output that fails message i. The
// destination must call it once per message and stop at i, on every platform.
func TestFailureAtMessageIStopsThere(t *testing.T) {
	is := is.New(t)
	const failAtIdx = 2
	var calls []int
	w := &fakeWriter{writeFn: func(_ context.Context, b service.MessageBatch) error {
		calls = append(calls, len(b))
		body, _ := b[0].AsBytes()
		if bytes.Contains(body, []byte(`"bad":"yes"`)) {
			return errors.New("refused")
		}
		return nil
	}}
	d := openFakeDestination(t, w)
	e := *d.config.admitted.entry
	e.TornWrites = true
	d.config.admitted.entry = &e

	recs := testRecords(5, "tom")
	recs[failAtIdx].Metadata["bad"] = "yes"
	n, err := d.Write(context.Background(), recs)
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeWriteFailed)
	is.Equal(calls, []int{1, 1, 1}) // one message per call, nothing after message i

	// And it is unusable afterwards.
	n, err = d.Write(context.Background(), testRecords(1, "later"))
	is.Equal(n, 0)
	is.Equal(CodeOf(err), CodeOutputUnusable)
	is.Equal(len(calls), 3)
}

// TestErrorsHideRelativePathsAndPathsWithSpaces: configured paths are removed
// from the text of errors from Bento, whatever their shape.
func TestErrorsHideRelativePathsAndPathsWithSpaces(t *testing.T) {
	is := is.New(t)
	t.Chdir(t.TempDir())
	path := "tenant acme/out.log" // relative, with a space
	d := openFileDestination(t, path)
	is.NoErr(os.RemoveAll("tenant acme"))
	is.NoErr(os.WriteFile("tenant acme", []byte("a file, not a directory"), 0o600))

	n, err := d.Write(context.Background(), testRecords(1, "x"))
	is.Equal(n, 0)
	is.True(err != nil)
	is.True(!strings.Contains(err.Error(), "tenant"))
	is.True(!strings.Contains(err.Error(), "acme"))
	_ = d.Teardown(context.Background())
}
