//go:build unix

package bento

import (
	"context"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/matryer/is"
)

// TestFIFOInPathsIsRefusedWithoutBlocking: opening a FIFO blocks until a writer
// shows up, so the path is stat'ed first and refused as not regular.
func TestFIFOInPathsIsRefusedWithoutBlocking(t *testing.T) {
	is := is.New(t)
	fifo := filepath.Join(t.TempDir(), "pipe")
	is.NoErr(syscall.Mkfifo(fifo, 0o600))

	s := &Source{newReader: buildInput}
	s.config.Input = InputConfig{Type: "file", Config: "paths: [" + fifo + "]"}
	s.config.MaxPending, s.config.ShutdownGrace = 10, time.Second
	is.NoErr(s.config.validate(admissions))

	done := make(chan error, 1)
	go func() { done <- s.Open(context.Background(), nil) }()
	select {
	case err := <-done:
		is.Equal(CodeOf(err), CodeSourceRead)
	case <-time.After(5 * time.Second):
		t.Fatal("Open blocked on a FIFO")
	}
}
