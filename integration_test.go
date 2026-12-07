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
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// The tests in this file run the real Bento `file` input and output through the
// connector. They need no external system.

func openFileSource(t *testing.T, cfg string, pos opencdc.Position) *Source {
	t.Helper()
	is := is.New(t)
	s := &Source{newReader: buildInput}
	s.config.Input = InputConfig{Type: "file", Config: cfg}
	s.config.MaxPending, s.config.ShutdownGrace = 1000, 5*time.Second
	is.NoErr(s.config.validate(admissions))
	is.NoErr(s.Open(context.Background(), pos))
	return s
}

func writeLines(t *testing.T, path string, n int) {
	t.Helper()
	var sb strings.Builder
	for i := range n {
		fmt.Fprintf(&sb, "line-%03d\n", i)
	}
	if err := os.WriteFile(path, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

func bodies(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Payload.After.Bytes())
	}
	return out
}

// TestFileInputReplaysFromStart documents and proves the file input's
// resume behavior (class R): it keeps no cursor, so a restart, even one that
// passes the position of an acknowledged record, reads the file from its first
// line. Duplicates, no loss, and the file is never modified.
func TestFileInputReplaysFromStart(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "in.txt")
	writeLines(t, path, 10)
	cfg := "paths: [" + path + "]"

	s := openFileSource(t, cfg, nil)
	recs := readAll(t, s, 10, 100)
	is.Equal(bodies(recs)[0], "line-000")
	is.Equal(bodies(recs)[9], "line-009")

	ctx := context.Background()
	for _, r := range recs[:4] {
		is.NoErr(s.Ack(ctx, r.Position))
	}
	is.NoErr(s.Teardown(ctx))

	// Restart from the position of the last acknowledged record.
	again := openFileSource(t, cfg, recs[3].Position)
	recs2 := readAll(t, again, 10, 100)
	is.Equal(bodies(recs2), bodies(recs)) // every line again, from the start
	is.NoErr(again.Teardown(ctx))

	// The input never deleted or changed the file.
	b, err := os.ReadFile(path)
	is.NoErr(err)
	is.Equal(strings.Count(string(b), "\n"), 10)
}

// TestFileInputIdleAfterEnd: Bento reports the end of a file only after every
// batch was acknowledged, so until Conduit acks, the source blocks (idle) and
// acknowledges nothing by itself. After the last ack the source idles with a
// backoff, it does not fail.
func TestFileInputIdleAfterEnd(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "in.txt")
	writeLines(t, path, 3)
	s := openFileSource(t, "paths: ["+path+"]", nil)
	recs := readAll(t, s, 3, 10)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	_, err := s.ReadN(ctx, 1)
	cancel()
	is.True(errors.Is(err, context.DeadlineExceeded)) // waiting, not failed

	for _, r := range recs {
		is.NoErr(s.Ack(context.Background(), r.Position))
	}
	rctx, rcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rcancel()
	_, err = s.ReadN(rctx, 1)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))
	is.NoErr(s.Teardown(context.Background()))
}

func openFileDestination(t *testing.T, path string) *Destination {
	t.Helper()
	is := is.New(t)
	d := &Destination{newWriter: buildOutput}
	d.config.Output = OutputConfig{Type: "file", Config: "path: " + path}
	d.config.WriteTimeout, d.config.ShutdownGrace = 10*time.Second, 5*time.Second
	is.NoErr(d.config.validate(admissions))
	is.NoErr(d.Open(context.Background()))
	return d
}

func testRecords(n int, prefix string) []opencdc.Record {
	out := make([]opencdc.Record, n)
	for i := range out {
		out[i] = opencdc.Record{
			Position:  opencdc.Position(fmt.Sprintf("%s-%d", prefix, i)),
			Operation: opencdc.OperationCreate,
			Metadata:  opencdc.Metadata{"k": "v"},
			Key:       opencdc.RawData(fmt.Sprintf("key-%d", i)),
			Payload:   opencdc.Change{After: opencdc.RawData(fmt.Sprintf("%s-%03d", prefix, i))},
		}
	}
	return out
}

// TestFileOutputWritesBeforeReturn: Write returns only after the output has
// stored the records. Without a teardown, flush or close, the file already holds
// every record when Write returns (invariant 1: Conduit acknowledges upstream
// only after Write returns).
func TestFileOutputWritesBeforeReturn(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	d := openFileDestination(t, path)

	recs := testRecords(25, "rec")
	n, err := d.Write(context.Background(), recs)
	is.NoErr(err)
	is.Equal(n, 25)

	counts := countLines(t, path) // no Teardown yet
	is.Equal(len(counts), 25)
	for _, r := range recs {
		is.Equal(counts[string(r.Bytes())], 1) // the whole record, as OpenCDC JSON
	}
	is.NoErr(d.Teardown(context.Background()))
}

// TestFileOutputAppendsAcrossWrites: a second Write appends; nothing is
// truncated (the codec is forced to lines).
func TestFileOutputAppendsAcrossWrites(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	d := openFileDestination(t, path)
	for i := range 3 {
		n, err := d.Write(context.Background(), testRecords(2, fmt.Sprintf("w%d", i)))
		is.NoErr(err)
		is.Equal(n, 2)
	}
	is.NoErr(d.Teardown(context.Background()))
	is.Equal(len(countLines(t, path)), 6)

	// A new run of the destination appends to the same file.
	d2 := openFileDestination(t, path)
	_, err := d2.Write(context.Background(), testRecords(1, "later"))
	is.NoErr(err)
	is.NoErr(d2.Teardown(context.Background()))
	is.Equal(len(countLines(t, path)), 7)
}

// TestFileOutputOpenFailureIsReported: an output file that cannot be used stops
// the destination at Open with a code; nothing is written or acknowledged.
func TestFileOutputOpenFailureIsReported(t *testing.T) {
	is := is.New(t)
	d := &Destination{newWriter: buildOutput}
	d.config.Output = OutputConfig{Type: "file", Config: "path: " + t.TempDir()} // a directory
	d.config.WriteTimeout, d.config.ShutdownGrace = time.Second, time.Second
	is.NoErr(d.config.validate(admissions))
	is.Equal(CodeOf(d.Open(context.Background())), CodeDestinationStart)
}

// TestFileOutputEndsTornLine: a kill between the two writes of a message leaves
// a line without its newline. The next run must not append onto it.
func TestFileOutputEndsTornLine(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	is.NoErr(os.WriteFile(path, []byte("whole line\n{\"torn"), 0o600))

	d := openFileDestination(t, path)
	_, err := d.Write(context.Background(), testRecords(1, "after"))
	is.NoErr(err)
	is.NoErr(d.Teardown(context.Background()))

	b, err := os.ReadFile(path)
	is.NoErr(err)
	lines := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	is.Equal(len(lines), 3)
	is.Equal(lines[1], `{"torn`)                         // the torn line stays a line of its own
	is.True(strings.HasPrefix(lines[2], `{"position":`)) // the new record is intact
}

// TestConfigureRefusals runs the refusals through the SDK's Configure, the way
// Conduit configures the connector.
func TestConfigureRefusals(t *testing.T) {
	ctx := context.Background()
	spec := Connector.NewSpecification()
	src := func(c config.Config) error {
		return sdk.Util.ParseConfig(ctx, c, NewSource().Config(), spec.SourceParams)
	}
	dst := func(c config.Config) error {
		return sdk.Util.ParseConfig(ctx, c, NewDestination().Config(), spec.DestinationParams)
	}

	tests := []struct {
		name string
		run  func() error
		want string
	}{
		{"source ok", func() error { return src(config.Config{"input.type": "file", "input.config": "paths: [/tmp/x]"}) }, ""},
		{"source generate", func() error { return src(config.Config{"input.type": "generate", "input.config": "mapping: root = 1"}) }, CodeInputClassRefused},
		{"source http_server", func() error { return src(config.Config{"input.type": "http_server"}) }, CodeInputClassRefused},
		{"source unknown", func() error { return src(config.Config{"input.type": "nope"}) }, CodeInputNotAdmitted},
		{"source bloblang", func() error {
			return src(config.Config{"input.type": "file", "input.config": "paths: [a]\nprocessors: []"})
		}, CodeBloblangUnsupported},
		{"source missing type", func() error { return src(config.Config{}) }, "required"},
		{"destination ok", func() error {
			return dst(config.Config{"output.type": "file", "output.config": "path: /tmp/o"})
		}, ""},
		{"destination stdout", func() error { return dst(config.Config{"output.type": "stdout"}) }, CodeOutputClassRefused},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is := is.New(t)
			err := tt.run()
			if tt.want == "" {
				is.NoErr(err)
				return
			}
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), tt.want)) // the code is in the message
		})
	}
}

// TestNewDirectoriesAreSynced: the directories the connector creates for the
// output path are fsynced from the deepest up, and so is the first directory
// that already existed, so a power loss cannot drop the entry of a new
// directory and the acknowledged records inside it.
func TestNewDirectoriesAreSynced(t *testing.T) {
	is := is.New(t)
	root := t.TempDir()
	path := filepath.Join(root, "new", "sub", "out.log")

	var synced []string
	orig := syncDir
	t.Cleanup(func() { syncDir = orig })
	syncDir = func(dir string) error {
		synced = append(synced, dir)
		return orig(dir)
	}
	d := openFileDestination(t, path)
	is.Equal(synced, []string{filepath.Join(root, "new", "sub"), filepath.Join(root, "new"), root})

	synced = nil
	_, err := d.Write(context.Background(), testRecords(1, "x"))
	is.NoErr(err)
	is.Equal(synced, []string{filepath.Join(root, "new", "sub")}) // the file's directory, as before
	is.NoErr(d.Teardown(context.Background()))
}

// TestScannerFieldsAreAllowListed: scanner sub-fields are checked when the
// connector is configured, not when Bento builds the input.
func TestScannerFieldsAreAllowListed(t *testing.T) {
	m := productionManifest()
	tests := []struct {
		cfg  string
		code string
	}{
		{"paths: [a]\nscanner: {lines: {max_buffer_size: 1024}}", ""},
		{"paths: [a]\nscanner: {lines: {max_buffer_size: 1023}}", CodeRequireViolated},
		{"paths: [a]\nscanner: {lines: {max_buffer_size: -1}}", CodeRequireViolated},
		{"paths: [a]\nscanner: {lines: {max_buffer_size: 0}}", CodeRequireViolated},
		{"paths: [a]\nscanner: {lines: {max_buffer_size: 67108865}}", CodeRequireViolated},
		{"paths: [a]\nscanner: {lines: {custom_delimiter: ';'}}", CodeFieldNotAdmitted},
		{"paths: [a]\nscanner: {lines: {omit_empty: true}}", CodeFieldNotAdmitted},
		{"paths: [a]\nscanner: {to_the_end: {}}", ""},
		{"paths: [a]\nscanner: {json_documents: {x: 1}}", CodeFieldNotAdmitted},
		{"paths: [a]\nscanner: {lines: {max_buffer_size: big}}", CodeConfigInvalid},
		{"paths: [a]\nscanner: {lines: {nope: 1}}", CodeFieldNotAdmitted},
		{"paths: [a]\nscanner: {lines: [1]}", CodeConfigInvalid},
	}
	for _, tt := range tests {
		_, err := m.admitInput("file", tt.cfg)
		if got := CodeOf(err); got != tt.code {
			t.Errorf("%q: code %q, want %q (%v)", tt.cfg, got, tt.code, err)
		}
	}
}

// TestOSErrorsCarryNoPath: a configured path can name a user or tenant; the text
// of errors from the operating system does not repeat it.
func TestOSErrorsCarryNoPath(t *testing.T) {
	is := is.New(t)
	dir := filepath.Join(t.TempDir(), "tenant-acme")
	is.NoErr(os.Mkdir(dir, 0o700))
	err := prepareFileOutput(map[string]any{"path": dir}) // a directory, not a file
	is.True(err != nil)
	is.True(!strings.Contains(err.Error(), "tenant-acme"))
	e := &Error{Code: CodeWriteFailed, Msg: "x", Err: errors.New("write /var/data/tenant-acme/out.log: file too large")}
	is.True(!strings.Contains(e.Error(), "tenant-acme"))
	is.True(strings.Contains(e.Error(), "file too large"))
}
