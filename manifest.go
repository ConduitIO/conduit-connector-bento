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
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
)

// Class is the delivery class of an admitted component. A component is
// admitted only with a class and only with the evidence that proves it, see
// docs/design.md ("Admission manifest").
type Class string

const (
	// ClassA is an input where the upstream owns the delivery state and moves
	// it on ack: a record that is not acked is redelivered after a restart.
	// Resume is the upstream's job. At-least-once.
	ClassA Class = "A"
	// ClassR is an input that keeps no cursor anywhere: every start reads from
	// the beginning. Nothing is skipped, so there is no loss, but every restart
	// delivers records again. At-least-once, with replay from the start.
	ClassR Class = "R"
	// ClassD is an output that has stored the message, to the level the
	// entry's Why states, when a write returns successfully.
	ClassD Class = "D"
)

// fieldCheck validates one top-level field of a component configuration. path
// is the full configuration path of the field, for the error.
type fieldCheck func(path string, v any) *Error

// entry is one admitted component.
type entry struct {
	// Name is the Bento component type, as it appears in a Bento config.
	Name string
	// Class is the delivery class.
	Class Class
	// Fields lists the top-level fields that may be set. Anything else is
	// refused: the allow-list is the Bloblang and processor ban by
	// construction, because none of those fields are listed.
	Fields map[string]fieldCheck
	// Required lists fields that must be set.
	Required []string
	// Forced are fields the adapter sets itself. A user value that differs is
	// refused (CodeRequireViolated); an absent value is filled in.
	Forced map[string]any
	// Identity lists the fields that say which upstream stream this is. Their
	// values are hashed into the position, so a changed topic, queue or path is
	// refused instead of silently starting somewhere else.
	Identity []string
	// AfterWrite runs after the output reported success and before Write
	// returns. It makes what the output wrote durable. A failure fails the
	// write: nothing is reported as written, so Conduit does not acknowledge
	// upstream (invariant 1).
	AfterWrite func(cfg map[string]any) error
	// Check returns an independent check of the files an input reads, see
	// fileCheck. It is built from the validated configuration.
	Check func(cfg map[string]any) *fileCheck
	// TornWrites marks an output whose failed write can leave part of a message
	// behind (the file output writes a message and its newline with two calls).
	// For such an output the destination writes one message per call, stops at
	// the first failure, reports 0 written, and refuses every later Write until
	// it is opened again, because a later write would be glued onto the torn
	// tail and then acknowledged (invariants 1 and 6).
	TornWrites bool
	// Prepare runs once before the component is built, for outputs whose
	// previous run can leave state that would corrupt the next write.
	Prepare func(cfg map[string]any) error
	// Why is the evidence line for the entry: what the code does, where, and
	// the test that shows it.
	Why string
}

// refusal explains why a known component is not hosted.
type refusal struct {
	Class  string
	Reason string
}

// manifest is the admission manifest: the only components that can run.
type manifest struct {
	inputs  map[string]*entry
	outputs map[string]*entry

	refusedInputs  map[string]refusal
	refusedOutputs map[string]refusal
}

// Component kinds, as they appear in configuration paths.
const (
	kindInput  = "input"
	kindOutput = "output"
)

const (
	scannerLines = "lines"
	typeFile     = "file"
	fieldPaths   = "paths"
)

// productionManifest returns the components the connector ships with. Every
// entry has a conformance test in this repository (integration_test.go,
// kill_test.go) that the entry's Why names.
func productionManifest() *manifest {
	return &manifest{
		inputs:         map[string]*entry{typeFile: fileInputEntry()},
		outputs:        map[string]*entry{typeFile: fileOutputEntry()},
		refusedInputs:  refusedInputs(),
		refusedOutputs: refusedOutputs(),
	}
}

func fileInputEntry() *entry {
	return &entry{
		Name:  typeFile,
		Class: ClassR,
		Fields: map[string]fieldCheck{
			fieldPaths:          checkStringList(true),
			"scanner":           checkScanner,
			"delete_on_finish":  checkBoolFalse,
			"auto_replay_nacks": checkBoolFalse,
		},
		Check:    newFileInputCheck,
		Required: []string{fieldPaths},
		Forced:   map[string]any{"delete_on_finish": false, "auto_replay_nacks": false},
		Identity: []string{fieldPaths},
		Why: "Bento file input (internal/impl/io/input_file.go) reads each path from the start and keeps no cursor; " +
			"delete_on_finish is forced off so nothing is removed on read. Replays every record on restart " +
			"(duplicates, no loss). Test: TestFileInputReplaysFromStart, TestKill9FileReplay.",
	}
}

func fileOutputEntry() *entry {
	return &entry{
		Name:  typeFile,
		Class: ClassD,
		Fields: map[string]fieldCheck{
			"path":  checkStaticString,
			"codec": checkStringIn(scannerLines),
		},
		Required:   []string{"path"},
		Forced:     map[string]any{"codec": scannerLines},
		Prepare:    prepareFileOutput,
		TornWrites: true,
		AfterWrite: syncFileOutput,
		Why: "Bento file output (internal/impl/io/output_file.go) appends one line per message with write(2) and returns; " +
			"the connector then fsyncs the file (AfterWrite) before Write returns. codec lines only: all-bytes truncates the file " +
			"on every message. Test: TestFileOutputWritesBeforeReturn, TestAckOnlyAfterSync.",
	}
}

const reasonConsumes = "reading consumes the byte stream"

func refusedInputs() map[string]refusal {
	return map[string]refusal{
		"generate":      {"C", "synthesizes messages; nothing upstream to redeliver"},
		"http_server":   {"C", "an HTTP request that times out is answered 408 after the message was already handed on (it keeps flowing), and the sender may or may not retry"},
		"http_client":   {"C", "polls or streams an endpoint; a message that is not acked is not asked for again"},
		"stdin":         {"C", reasonConsumes},
		"socket":        {"C", reasonConsumes},
		"socket_server": {"C", reasonConsumes},
		"websocket":     {"C", "reading consumes the stream; no replay"},
		"file_tail":     {"C", "has no stored offset: a restart starts at the end and skips what was written meanwhile"},
		"nats":          {"C", "core NATS has no persistence; a crash after the read loses the message"},
		"mqtt":          {"C", "QoS 0 delivery is at-most-once"},
		"redis_list":    {"C", "BLPOP removes the element on read, before any ack"},
		"redis_pubsub":  {"C", "Redis pub/sub has no persistence"},
		"kafka_franz":   {"A-with-silent-reset", "resets silently to the start or end when the committed offset has expired (start_from_oldest); use the native Kafka connector"},
		"nsq": {"A-with-silent-stall", "nsqd deletes a channel's messages with the channel, and the input never subscribes again after that: it idles with no error, and the next start creates the channel anew at the current end of the topic, skipping what was published in between (verified against nsqd v1.3.0, TestNSQChannelDeletedWhileRunningStallsThenSkips); " +
			"the client also deletes a message after max_attempts deliveries (default 5, TestNSQDefaultMaxAttemptsDropsMessage)"},
		"amqp_1":                 {"A-conditional", "on RabbitMQ 4 a quorum queue deletes a message after its delivery limit (20 by default; a connection that dies while holding it counts) unless the queue has a dead-letter exchange, and the adapter cannot see the queue's type or limit through Bento (verified against RabbitMQ 4.1.8, TestAMQP1QuorumQueueDropsAfterDeliveryLimit)"},
		"kafka":                  {"A-with-silent-reset", "same offset reset behavior as kafka_franz; use the native Kafka connector"},
		"cockroachdb_changefeed": {"B", "resume state lives in a Bento cache resource that Conduit's checkpoint does not cover"},
		"aws_kinesis":            {"B", "resume state lives in a DynamoDB checkpoint that Conduit's checkpoint does not cover"},
		"gcp_spanner_cdc":        {"B", "resume state lives outside the Conduit checkpoint"},
	}
}

func refusedOutputs() map[string]refusal {
	return map[string]refusal{
		"drop":           {"E", "discards every message and reports success"},
		"drop_on":        {"E", "can discard messages and report success"},
		"reject":         {"E", "reports every message as failed"},
		"reject_errored": {"E", "conditional failure inside the stream"},
		"stdout":         {"E", "a successful return means the bytes reached a pipe, which no one is required to read"},
		"inproc":         {"E", "hands the message to another stream component; this adapter runs no stream"},
		"broker":         {"E", "fan-out wrapper; hides which child owns a failure"},
		"switch":         {"E", "routing needs Bloblang"},
		"fallback":       {"E", "wrapper; hides which child owns a failure"},
		"retry":          {"E", "wrapper; hides which child owns a failure"},
		"nsq":            {"E", "nsqd answers a publish from its memory queue and does not fsync before it replies, so a record the output reports as written is lost if nsqd is killed; use a broker that stores before it replies"},
	}
}

func (m *manifest) inputNames() []string  { return sortedKeys(m.inputs) }
func (m *manifest) outputNames() []string { return sortedKeys(m.outputs) }

func sortedKeys(m map[string]*entry) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// -- field checks ---------------------------------------------------------------

func checkStringList(nonEmpty bool) fieldCheck {
	return func(path string, v any) *Error {
		list, ok := v.([]any)
		if !ok {
			return newErr(CodeConfigInvalid, path, "set it to a list of strings", "expected a list of strings")
		}
		if nonEmpty && len(list) == 0 {
			return newErr(CodeConfigInvalid, path, "list at least one value", "the list is empty")
		}
		for i, e := range list {
			if s, ok := e.(string); ok && strings.Contains(s, "**") {
				return newErr(CodeRequireViolated, fmt.Sprintf("%s[%d]", path, i), "use plain globs (*, ?, [..]) without **",
					"recursive globs (**) are not admitted: the connector checks the matched files itself and cannot expand them the way Bento does")
			}
			if _, ok := e.(string); !ok {
				return newErr(CodeConfigInvalid, fmt.Sprintf("%s[%d]", path, i), "use strings only", "expected a string")
			}
		}
		return nil
	}
}

// checkStaticString accepts a non-empty string. Interpolation is refused by the
// tree scan before any field check runs.
func checkStaticString(path string, v any) *Error {
	s, ok := v.(string)
	if !ok {
		return newErr(CodeConfigInvalid, path, "set it to a string", "expected a string")
	}
	if s == "" {
		return newErr(CodeConfigInvalid, path, "set a value", "the value is empty")
	}
	return nil
}

func checkStringIn(allowed ...string) fieldCheck {
	return func(path string, v any) *Error {
		s, ok := v.(string)
		if !ok {
			return newErr(CodeConfigInvalid, path, "set it to a string", "expected a string")
		}
		for _, a := range allowed {
			if s == a {
				return nil
			}
		}
		return newErr(CodeRequireViolated, path, "use one of: "+strings.Join(allowed, ", "),
			"value %q is not admitted", s)
	}
}

// checkBoolFalse accepts the value false: the adapter forces these fields off
// (delete_on_finish, auto_replay_nacks) and refuses a user who sets them on.
func checkBoolFalse(path string, v any) *Error {
	b, ok := v.(bool)
	if !ok {
		return newErr(CodeConfigInvalid, path, "set it to false or remove it", "expected a boolean")
	}
	if b {
		return newErr(CodeRequireViolated, path, "set it to false or remove it", "the adapter requires this field to be false")
	}
	return nil
}

// admittedScanners are the Bento scanners the file input may use, with the
// fields each accepts. They carry no Bloblang and no processors.
var admittedScanners = map[string]map[string]fieldCheck{
	scannerLines: {"max_buffer_size": checkBufferSize},
	"to_the_end": {},
}

func checkScanner(path string, v any) *Error {
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return newErr(CodeConfigInvalid, path, "set exactly one scanner, for example scanner: {lines: {}}",
			"expected an object with exactly one scanner")
	}
	for name, sub := range m {
		fields, ok := admittedScanners[name]
		if !ok {
			return newErr(CodeFieldNotAdmitted, path+"."+name,
				"use one of: lines, to_the_end (json_documents is not in this preview)", "scanner %q is not admitted in the preview", name)
		}
		opts, ok := sub.(map[string]any)
		if sub != nil && !ok {
			return newErr(CodeConfigInvalid, path+"."+name, "set it to an object, for example {}", "expected an object")
		}
		for k, val := range opts {
			check, listed := fields[k]
			if !listed {
				return newErr(CodeFieldNotAdmitted, path+"."+name+"."+k, "remove it", "field %q is not admitted for scanner %q", k, name)
			}
			if err := check(path+"."+name+"."+k, val); err != nil {
				return err
			}
		}
	}
	return nil
}

// Bounds of scanner.lines.max_buffer_size. Below the floor a line of ordinary
// size ends the scanner; -1 and 0 mean something else to Bento's scanner than a
// limit.
const (
	minBufferSize = 1024
	maxBufferSize = 64 << 20
)

func checkBufferSize(path string, v any) *Error {
	n, ok := v.(int)
	if !ok {
		return newErr(CodeConfigInvalid, path, "set it to an integer", "expected an integer")
	}
	if n < minBufferSize || n > maxBufferSize {
		return newErr(CodeRequireViolated, path, fmt.Sprintf("use a value from %d to %d, or remove it for the default (%d)", minBufferSize, maxBufferSize, defaultMaxBufferSize),
			"max_buffer_size is out of range")
	}
	return nil
}

// syncDir fsyncs a directory. A variable so tests can see which directories
// are synced. Some platforms refuse to fsync a directory; that is not a
// durability failure.
var syncDir = func(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open directory for sync: %w", osCause(err))
	}
	defer d.Close()
	if err := d.Sync(); err != nil && !errors.Is(err, os.ErrInvalid) && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOTSUP) {
		return fmt.Errorf("fsync directory: %w", osCause(err))
	}
	return nil
}

// osCause drops the path from an operating system error, so the message does not
// carry a configured path.
func osCause(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// ensureParentDirs creates the missing directories above the output file and
// fsyncs each one it created, deepest first, and then the first directory that
// already existed, which holds the entry of the topmost new one. Bento would
// create them itself without syncing, and a power loss could then drop a
// directory entry and with it every acknowledged record (invariant 1).
func ensureParentDirs(dir string) error {
	var missing []string
	existing := dir
	for {
		if _, err := os.Stat(existing); err == nil {
			break
		}
		missing = append(missing, existing)
		parent := filepath.Dir(existing)
		if parent == existing {
			break
		}
		existing = parent
	}
	if len(missing) == 0 {
		return nil
	}
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return newErr(CodeDestinationStart, "output.config.path", "check the directory's permissions", "cannot create the output directory: %v", osCause(err))
	}
	// guard: bento-sync-dir-chain tests=TestNewDirectoriesAreSynced
	for _, d := range missing {
		if err := syncDir(d); err != nil {
			return newErr(CodeDestinationStart, "output.config.path", "check the disk", "cannot sync the output directory: %v", err)
		}
	}
	if err := syncDir(existing); err != nil {
		return newErr(CodeDestinationStart, "output.config.path", "check the disk", "cannot sync the output directory: %v", err)
	}
	return nil
}

// prepareFileOutput makes the output directory chain durable, then ends an
// unterminated last line. The Bento file output writes a message and its newline
// with two write calls, so a kill (or a failed second write) leaves a torn
// line; the next run would append onto it and corrupt a good record (invariant
// 6). Terminating the torn line keeps it a bad line of its own.
func prepareFileOutput(cfg map[string]any) error {
	path, _ := cfg["path"].(string)
	path = filepath.Clean(path)
	if err := ensureParentDirs(filepath.Dir(path)); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return newErr(CodeDestinationStart, "output.config.path", "check the file's permissions", "cannot open the output file: %v", osCause(err))
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil || st.Size() == 0 {
		return nil
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, st.Size()-1); err != nil && !errors.Is(err, io.EOF) {
		return newErr(CodeDestinationStart, "output.config.path", "check the file", "cannot read the output file: %v", osCause(err))
	}
	if last[0] != '\n' {
		if _, err := f.Write([]byte{'\n'}); err != nil {
			return newErr(CodeDestinationStart, "output.config.path", "check the file's permissions", "cannot terminate a torn last line: %v", osCause(err))
		}
		if err := f.Sync(); err != nil {
			return newErr(CodeDestinationStart, "output.config.path", "check the disk", "cannot sync the mended file: %v", osCause(err))
		}
	}
	return nil
}

// syncPath is the durability call for outputs written to a local path. A
// variable so tests can observe and fail it.
var syncPath = func(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("open for sync: %w", osCause(err))
	}
	// fsync flushes the inode's dirty pages whichever descriptor asks, so a
	// second descriptor covers what Bento's own handle wrote.
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("fsync: %w", osCause(err))
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	return syncDir(filepath.Dir(path))
}

// syncFileOutput makes the file output's data durable before Write returns.
// Invariant 1: Conduit acknowledges upstream only after Write returns, so what
// it acknowledges is on stable storage.
// guard: bento-sync-before-return tests=TestAckOnlyAfterSync|TestSyncFailureWritesNothing
func syncFileOutput(cfg map[string]any) error {
	path, _ := cfg["path"].(string)
	return syncPath(filepath.Clean(path))
}
