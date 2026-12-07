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
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"go.uber.org/goleak"
)

// bentoDriver runs the Conduit acceptance suite v2 against the connector with
// the test_memory components: an input with class A semantics (unacknowledged
// messages come back, acknowledged ones do not) and an output that stores
// messages. The suite therefore exercises the connector's own code: the ledger,
// positions, ack propagation, teardown nacks and the write count contract.
//
// The shipped connector cannot run test_memory (it has no production manifest
// entry); see TestProductionManifestHasNoTestComponents.
type bentoDriver struct {
	sdk.ConfigurableAcceptanceTestDriver
}

func (d *bentoDriver) queue(t *testing.T) string {
	t.Helper()
	// One queue per test, shared by the source config and WriteToSource.
	return strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
}

// SourceConfig raises maxPending above the suite's largest batch. SRC-02 and
// SRC-09 read MaxBatchSize (10000) records before acknowledging the first one,
// and the connector, by design, stops reading when maxPending records are
// unacknowledged (default 1024). A pipeline acknowledges as it writes, so the
// default holds there; the suite does not, so the driver sets the bound it needs.
func (d *bentoDriver) SourceConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		"input.type":   "test_memory",
		"input.config": "queue: " + d.queue(t),
		"maxPending":   "20000",
	}
}

// BeforeTest and AfterTest give every test (and every kill point inside DST-04)
// an empty queue and an empty store.
func (d *bentoDriver) BeforeTest(t *testing.T) {
	t.Helper()
	dropQueue(d.queue(t))
}

func (d *bentoDriver) AfterTest(t *testing.T) {
	t.Helper()
	dropQueue(d.queue(t))
}

func (d *bentoDriver) DestinationConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{
		"output.type":   "test_memory",
		"output.config": "store: " + d.queue(t),
	}
}

// WriteToSource puts the records, as whole OpenCDC JSON documents, into the
// queue the source reads from. The source delivers them as raw payloads, which
// the suite accepts as "the payload holds the whole expected record".
func (d *bentoDriver) WriteToSource(t *testing.T, recs []opencdc.Record) []opencdc.Record {
	t.Helper()
	q := getQueue(d.queue(t))
	for _, r := range recs {
		q.push(r.Bytes(), nil)
	}
	return recs
}

// ReadFromDestination returns what the output stored, as raw payloads holding
// the serialized records.
func (d *bentoDriver) ReadFromDestination(t *testing.T, _ []opencdc.Record) []opencdc.Record {
	t.Helper()
	return d.ReadAllFromDestination(t)
}

// ReadAllFromDestination returns everything stored, duplicates included.
func (d *bentoDriver) ReadAllFromDestination(t *testing.T) []opencdc.Record {
	t.Helper()
	stored := getStore(d.queue(t)).all()
	out := make([]opencdc.Record, 0, len(stored))
	for i, b := range stored {
		out = append(out, opencdc.Record{
			Position:  opencdc.Position(fmt.Sprintf("read-%d", i)),
			Operation: opencdc.OperationCreate,
			Payload:   opencdc.Change{After: opencdc.RawData(b)},
		})
	}
	return out
}

// GeneratePoisonRecord returns a record the test_memory output refuses every
// time (DST-12).
func (d *bentoDriver) GeneratePoisonRecord(t *testing.T, op opencdc.Operation) opencdc.Record {
	t.Helper()
	r := d.GenerateRecord(t, op)
	r.Metadata[poisonMetaKey] = "true"
	return r
}

func TestAcceptanceV2(t *testing.T) {
	if testing.Short() {
		t.Skip("the acceptance suite takes minutes; run without -short")
	}
	resetQueues()
	sdk.AcceptanceTestV2(t, &bentoDriver{
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				SourceConfig:      config.Config{"input.type": "test_memory", "input.config": "queue: unused"},
				DestinationConfig: config.Config{"output.type": "test_memory", "output.config": "store: unused"},
				// Bento components start goroutines of their own, and the suite
				// kills sources without a teardown; ignore what is running when
				// a test starts and anything Bento keeps for a closed component.
				GoleakOptions: []goleak.Option{
					goleak.IgnoreAnyFunction("github.com/Jeffail/shutdown.(*Signaller).HardStopCtx.func1"),
					goleak.IgnoreAnyFunction("github.com/Jeffail/shutdown.(*Signaller).SoftStopCtx.func1"),
				},
				Capabilities: sdk.AcceptanceCapabilities{
					Destination: sdk.DestinationCapabilities{Idempotence: sdk.IdempotenceNo},
				},
			},
		},
	})
}

// fileOutputDriver runs the destination cases of the suite against the shipped
// `file` output (Bento's own output plus the connector's fsync and torn-write
// handling), not a test double. The source cases are skipped: the shipped `file`
// input replays from the start (class R), which SRC-03 and SRC-07 correctly
// reject; those cases run against the class A test input in TestAcceptanceV2.
//
// DST-12 needs a record the destination refuses every time. The `file` output
// refuses nothing it is given, so the driver has no poison record and DST-12 is
// skipped here; its contract (n reports only what is durably written, 0 after a
// failure, nothing written after a failure) is covered against the shipped
// output by TestTornWriteFailsClosed, TestFailureMidBatchStopsAtTheFirstMessage
// and TestRealOutputFailureWritesNothing, which force real write failures.
type fileOutputDriver struct {
	sdk.ConfigurableAcceptanceTestDriver
	dir string
}

func (d *fileOutputDriver) path(t *testing.T) string {
	t.Helper()
	return filepath.Join(d.dir, strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())+".log")
}

func (d *fileOutputDriver) SourceConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{"input.type": "file", "input.config": "paths: [" + d.path(t) + "]"}
}

func (d *fileOutputDriver) DestinationConfig(t *testing.T) config.Config {
	t.Helper()
	return config.Config{"output.type": "file", "output.config": "path: " + d.path(t)}
}

func (d *fileOutputDriver) BeforeTest(t *testing.T) {
	t.Helper()
	if strings.Contains(t.Name(), "/SRC-") {
		t.Skip("source cases run against the class A test input; the file input replays from the start")
	}
	_ = os.Remove(d.path(t))
}

func (d *fileOutputDriver) AfterTest(t *testing.T) { t.Helper() }

func (d *fileOutputDriver) ReadFromDestination(t *testing.T, _ []opencdc.Record) []opencdc.Record {
	t.Helper()
	return d.ReadAllFromDestination(t)
}

func (d *fileOutputDriver) ReadAllFromDestination(t *testing.T) []opencdc.Record {
	t.Helper()
	b, err := os.ReadFile(d.path(t))
	if err != nil {
		return nil
	}
	var out []opencdc.Record
	for i, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		if line == "" {
			continue
		}
		out = append(out, opencdc.Record{
			Position:  opencdc.Position(fmt.Sprintf("read-%d", i)),
			Operation: opencdc.OperationCreate,
			Payload:   opencdc.Change{After: opencdc.RawData(line)},
		})
	}
	return out
}

func TestAcceptanceV2FileOutput(t *testing.T) {
	if testing.Short() {
		t.Skip("the acceptance suite takes minutes; run without -short")
	}
	sdk.AcceptanceTestV2(t, &fileOutputDriver{
		dir: t.TempDir(),
		ConfigurableAcceptanceTestDriver: sdk.ConfigurableAcceptanceTestDriver{
			Config: sdk.ConfigurableAcceptanceTestDriverConfig{
				Connector:         Connector,
				SourceConfig:      config.Config{"input.type": "file", "input.config": "paths: [/nonexistent]"},
				DestinationConfig: config.Config{"output.type": "file", "output.config": "path: /nonexistent/x"},
				GoleakOptions: []goleak.Option{
					goleak.IgnoreAnyFunction("github.com/Jeffail/shutdown.(*Signaller).HardStopCtx.func1"),
					goleak.IgnoreAnyFunction("github.com/Jeffail/shutdown.(*Signaller).SoftStopCtx.func1"),
				},
				Capabilities: sdk.AcceptanceCapabilities{
					// The file output appends: replayed records are stored twice.
					Destination: sdk.DestinationCapabilities{Idempotence: sdk.IdempotenceNo},
				},
			},
		},
	})
}
