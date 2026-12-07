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
	"regexp"
	"strings"
)

// Stable error codes. They are a public contract: agents and runbooks match on
// them, so a code is never renamed or reused.
const (
	// CodeInputNotAdmitted: the input type has no entry in the admission
	// manifest. Default deny.
	CodeInputNotAdmitted = "bento.input.not_admitted"
	// CodeInputClassRefused: the input type is known and refused because of
	// what it does to records (it consumes them on read, or keeps resume state
	// outside the Conduit checkpoint).
	CodeInputClassRefused = "bento.input.class_refused"
	// CodeOutputNotAdmitted: the output type has no entry in the manifest.
	CodeOutputNotAdmitted = "bento.output.not_admitted"
	// CodeOutputClassRefused: the output type is known and refused because a
	// successful return does not mean the data was written.
	CodeOutputClassRefused = "bento.output.class_refused"
	// CodeBloblangUnsupported: the component configuration contains Bloblang,
	// an interpolation, a processor list or a batch policy.
	CodeBloblangUnsupported = "bento.config.bloblang_unsupported"
	// CodeRequireViolated: a field has a value the manifest forbids.
	CodeRequireViolated = "bento.config.require_violated"
	// CodeFieldNotAdmitted: the configuration sets a field that the manifest
	// entry does not list.
	CodeFieldNotAdmitted = "bento.config.field_not_admitted"
	// CodeConfigInvalid: the component configuration is not valid YAML, has
	// the wrong shape or was rejected by Bento's own parser.
	CodeConfigInvalid = "bento.config.invalid"
	// CodeIdentityChanged: the stored position belongs to a different input
	// than the configured one.
	CodeIdentityChanged = "bento.source.identity_changed"
	// CodePositionInvalid: the position cannot be decoded.
	CodePositionInvalid = "bento.source.position_invalid"
	// CodePositionVersion: the position was written by a codec this build
	// does not know.
	CodePositionVersion = "bento.source.position_version"
	// CodeShutdownUnclean: the Bento input did not close within the grace
	// period.
	CodeShutdownUnclean = "bento.source.shutdown_unclean"
	// CodeSourceStart: the Bento input could not be built.
	CodeSourceStart = "bento.source.start_failed"
	// CodeSourceRead: the Bento input failed while reading.
	CodeSourceRead = "bento.source.read_failed"
	// CodeSourceAck: the Bento input refused the acknowledgement.
	CodeSourceAck = "bento.source.ack_failed"
	// CodeDestinationStart: the Bento output could not be built.
	CodeDestinationStart = "bento.destination.start_failed"
	// CodePartialWrite: the output wrote a prefix of the batch and failed on
	// the rest.
	CodePartialWrite = "bento.destination.partial_write"
	// CodeWriteFailed: the output failed the whole batch.
	CodeWriteFailed = "bento.destination.write_failed"
	// CodeWriteTimeout: the output did not report a result in writeTimeout.
	CodeWriteTimeout = "bento.destination.write_timeout"
	// CodeSyncFailed: the output wrote the records but they could not be made
	// durable (fsync failed). Nothing is reported as written.
	CodeSyncFailed = "bento.destination.sync_failed"
	// CodeOutputUnusable: an earlier write failed and may have left a partial
	// message in the output; the destination refuses every write until it is
	// opened again (which repairs the tail).
	CodeOutputUnusable = "bento.destination.output_unusable"
	// CodeDestinationClose: the Bento output did not close in the grace
	// period.
	CodeDestinationClose = "bento.destination.shutdown_unclean"
)

// Error is a user-facing error with a stable code, the failing configuration
// path and a suggested fix. The connector's own text never contains
// configuration values; the text of a wrapped Bento error has its quoted spans
// removed (see scrub), so a secret in a component configuration does not reach a
// log through an error.
type Error struct {
	// Code is one of the Code constants.
	Code string
	// Path is the configuration path that failed, such as "input.config.paths".
	// It is empty when the error is not about one setting.
	Path string
	// Msg says what is wrong.
	Msg string
	// Fix says what to change.
	Fix string
	// Err is the cause, if any.
	Err error
	// Redact lists configured values (file paths) removed from the cause's text.
	Redact []string
}

// Error implements error. The format is stable:
// "<code>: <msg> (<path>); fix: <fix>".
func (e *Error) Error() string {
	s := e.Code + ": " + e.Msg
	if e.Path != "" {
		s += " (" + e.Path + ")"
	}
	if e.Fix != "" {
		s += "; fix: " + e.Fix
	}
	if e.Err != nil {
		txt := e.Err.Error()
		for _, r := range e.Redact {
			if r != "" {
				txt = strings.ReplaceAll(txt, r, "[path removed]")
			}
		}
		s += ": " + scrub(txt)
	}
	return s
}

var quotedValue = regexp.MustCompile("`[^`]*`|\"[^\"]*\"")

// scrub removes backtick- and double-quoted spans from the text of an error that
// came from Bento or the operating system. Bento's parser quotes the offending
// value in a type error ("cannot unmarshal !!str `s3cr3tv...` into int"), and a
// component configuration can hold credentials. Field names, which Bento puts in
// single quotes, stay.
func scrub(s string) string {
	s = quotedValue.ReplaceAllString(s, "[value removed]")
	return absPath.ReplaceAllString(s, "$1[path removed]")
}

// absPath matches absolute file paths in OS error text ("write /data/out.log:
// file too large"). A configured path can carry a user or tenant name.
var absPath = regexp.MustCompile(`(^|[\s(:])/[^\s:;)]+`)

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Err }

func newErr(code, path, fix, format string, args ...any) *Error {
	return &Error{Code: code, Path: path, Fix: fix, Msg: fmt.Sprintf(format, args...)}
}

// CodeOf returns the code of the first *Error in err's chain, or "".
func CodeOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}
