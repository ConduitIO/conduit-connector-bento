//go:build unix

package bento

import (
	"bytes"
	"context"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/matryer/is"
)

// limitFileSize sets RLIMIT_FSIZE so that writes past n bytes fail with EFBIG,
// and returns a function that lifts it. SIGXFSZ is ignored so the failure is an
// error and not a signal.
func limitFileSize(t *testing.T, n uint64) (lift func()) {
	t.Helper()
	signal.Ignore(syscall.SIGXFSZ)
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Skipf("no RLIMIT_FSIZE: %v", err)
	}
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: n, Max: old.Max}); err != nil {
		t.Skipf("cannot set RLIMIT_FSIZE: %v", err)
	}
	restored := false
	lift = func() {
		if !restored {
			restored = true
			_ = syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old)
		}
	}
	t.Cleanup(lift)
	return lift
}

// TestTornWriteFailsClosed reproduces the review's case: the first record's body
// fits under the file size limit and its newline does not. The output is left
// with a torn line. Every later Write, in the same batch or in a later one (a
// pipeline whose DLQ tolerates nacks keeps writing), must fail with n=0 and no
// later record may be glued onto the torn line and acknowledged. After the
// destination is opened again the tail is mended and writing continues.
func TestTornWriteFailsClosed(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	d := openFileDestination(t, path)

	first := testRecords(3, "first")
	lift := limitFileSize(t, uint64(len(first[0].Bytes()))) // body fits, newline does not

	// Inside one batch: the first message fails; the others must not be written.
	n, err := d.Write(context.Background(), first)
	is.Equal(n, 0)
	is.True(err != nil)
	lift()
	b, _ := os.ReadFile(path)
	is.Equal(strings.Count(string(b), "\n"), 0) // only the torn body, nothing after it
	is.Equal(len(b), len(first[0].Bytes()))

	// Across batches, with the limit gone: refused, nothing written.
	for range 3 {
		n, err = d.Write(context.Background(), testRecords(2, "later"))
		is.Equal(n, 0)
		is.Equal(CodeOf(err), CodeOutputUnusable)
	}
	after, _ := os.ReadFile(path)
	is.Equal(string(after), string(b)) // not one byte more

	// Opened again: the torn tail is ended and new records are intact lines.
	_ = d.Teardown(context.Background())
	d2 := openFileDestination(t, path)
	n, err = d2.Write(context.Background(), testRecords(2, "again"))
	is.NoErr(err)
	is.Equal(n, 2)
	is.NoErr(d2.Teardown(context.Background()))
	lines := strings.Split(strings.TrimSuffix(string(mustRead(t, path)), "\n"), "\n")
	is.Equal(len(lines), 3)
	for _, l := range lines[1:] {
		is.True(strings.HasPrefix(l, `{"position":`) && strings.HasSuffix(l, "}")) // no glued line
	}
}

// TestFailureMidBatchStopsAtTheFirstMessage: the failing message is the third of
// five. The first two are written but are not reported (n=0, they are sent again
// after a restart: duplicates), and the fourth and fifth are never written.
func TestFailureMidBatchStopsAtTheFirstMessage(t *testing.T) {
	is := is.New(t)
	path := filepath.Join(t.TempDir(), "out.log")
	d := openFileDestination(t, path)
	recs := testRecords(5, "mid")
	limit := len(recs[0].Bytes()) + 1 + len(recs[1].Bytes()) + 1 + len(recs[2].Bytes())
	limitFileSize(t, uint64(limit))

	n, err := d.Write(context.Background(), recs)
	is.Equal(n, 0)
	is.True(err != nil)
	b := mustRead(t, path)
	is.True(bytes.Contains(b, recs[2].Bytes()))
	is.True(!bytes.Contains(b, recs[3].Bytes()))
	is.True(!bytes.Contains(b, recs[4].Bytes()))
	_ = d.Teardown(context.Background())
}

func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
