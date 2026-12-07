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
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// TestPositionRoundTripProperty: every position decodes to what was encoded.
func TestPositionRoundTripProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := position{
			Session:  rapid.String().Draw(t, "session"),
			Seq:      rapid.Uint64().Draw(t, "seq"),
			Idx:      rapid.IntRange(0, 1<<20).Draw(t, "idx"),
			Type:     rapid.String().Draw(t, "type"),
			Identity: rapid.String().Draw(t, "identity"),
		}
		got, err := decodePosition(p.encode())
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		p.V = positionVersion
		if got != p {
			t.Fatalf("round trip changed the position: %+v != %+v", got, p)
		}
	})
}

// TestLedgerNeverAcksAheadProperty: for any batch sizes, any order of Conduit
// acks (with repeats) and any point where the source is torn down, a Bento ack
// function is called with nil exactly for the longest prefix of batches whose
// records Conduit has all acknowledged, in read order, never twice, and every
// other batch is handed back with a non-nil error at teardown.
func TestLedgerNeverAcksAheadProperty(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		sizes := rapid.SliceOfN(rapid.IntRange(0, 4), 1, 12).Draw(t, "sizes")

		l := newLedger()
		type call struct {
			batch int
			err   error
		}
		var calls []call
		type rec struct {
			seq uint64
			idx int
		}
		var all []rec
		for b, n := range sizes {
			seq := l.add(func(_ context.Context, err error) error {
				calls = append(calls, call{b, err})
				return nil
			}, n)
			for i := range n {
				all = append(all, rec{seq, i})
			}
		}

		acked := map[rec]bool{}
		steps := rapid.IntRange(0, 2*len(all)+1).Draw(t, "steps")
		ctx := context.Background()
		for range steps {
			if len(all) == 0 {
				break
			}
			r := all[rapid.IntRange(0, len(all)-1).Draw(t, "which")]
			if err := l.complete(r.seq, r.idx); err != nil {
				t.Fatalf("complete: %v", err)
			}
			acked[r] = true
			if err := l.releaseReady(ctx); err != nil {
				t.Fatalf("releaseReady: %v", err)
			}

			// Model: the longest prefix of batches that are fully acknowledged.
			want := 0
			for b, n := range sizes {
				full := true
				for i := range n {
					if !acked[rec{uint64(b), i}] {
						full = false
					}
				}
				if !full {
					break
				}
				want = b + 1
			}
			if len(calls) != want {
				t.Fatalf("after %d acks Bento saw %d ack calls, the model says %d", len(acked), len(calls), want)
			}
			for i, c := range calls {
				if c.err != nil || c.batch != i {
					t.Fatalf("call %d is %+v: acks must be nil and in read order", i, c)
				}
			}
		}

		acksBefore := len(calls)
		nacked, err := l.nackAll(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if nacked != len(sizes)-acksBefore || len(calls) != len(sizes) {
			t.Fatalf("teardown handed back %d batches, want %d", nacked, len(sizes)-acksBefore)
		}
		for _, c := range calls[acksBefore:] {
			if c.err == nil {
				t.Fatalf("batch %d was acked at teardown", c.batch)
			}
		}
	})
}

func FuzzDecodePosition(f *testing.F) {
	f.Add([]byte(`{"v":1,"s":"a","q":1,"i":2,"t":"file","h":"x"}`))
	f.Add([]byte(`{"v":2}`))
	f.Add([]byte(`{`))
	f.Add([]byte(``))
	f.Fuzz(func(t *testing.T, b []byte) {
		p, err := decodePosition(opencdc.Position(b))
		if err != nil {
			if c := CodeOf(err); c != CodePositionInvalid && c != CodePositionVersion {
				t.Fatalf("decode error without a position code: %v", err)
			}
			return
		}
		if p.V != positionVersion {
			t.Fatalf("accepted version %d", p.V)
		}
		back, err := decodePosition(p.encode())
		if err != nil || back != p {
			t.Fatalf("re-encode changed the position: %v", err)
		}
	})
}

func FuzzAdmitInputConfig(f *testing.F) {
	f.Add("paths: [/tmp/a]")
	f.Add("paths: [a]\nprocessors: []")
	f.Add("paths: ['${! x }']")
	f.Add("delete_on_finish: true")
	f.Add("{{{")
	m := productionManifest()
	f.Fuzz(func(t *testing.T, cfg string) {
		a, err := m.admitInput("file", cfg)
		if err != nil {
			var e *Error
			if !errors.As(err, &e) || e.Code == "" {
				t.Fatalf("refusal without a code: %v", err)
			}
			return
		}
		// Whatever is admitted is static and has the forced fields.
		if a.cfg["delete_on_finish"] != false || a.cfg["auto_replay_nacks"] != false {
			t.Fatalf("admitted without forced fields: %v", a.cfg)
		}
		if strings.Contains(stringify(a.cfg), interpolationMarker) {
			t.Fatalf("admitted an interpolation: %v", a.cfg)
		}
	})
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []any:
		var sb strings.Builder
		for _, e := range t {
			sb.WriteString(stringify(e))
		}
		return sb.String()
	case map[string]any:
		var sb strings.Builder
		for k, e := range t {
			sb.WriteString(k)
			sb.WriteString(stringify(e))
		}
		return sb.String()
	default:
		return ""
	}
}
