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
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/warpstreamlabs/bento/public/service"
)

// Bento's file input hides scanner failures. When its scanner returns an error
// (a line longer than max_buffer_size, a malformed JSON document) the input
// closes that file, logs the error, and goes on to the next path; at the end it
// reports the end of input, so a source that relied on that signal would idle
// with the rest of the file never delivered and no error (invariants 3 and 6).
// Bento's public API gives the connector no way to see that error (the logger
// and the file system of a directly built component are not injectable), so the
// connector checks the files itself, independently, with the splitting limits of
// the configured scanner:
//
//   - at Open, before anything is read: a file the scanner cannot read to its end
//     stops the source from starting, and nothing from it is delivered;
//   - at the end of the input, again: a file that changed after the first check
//     (a long line appended) is caught before the source goes idle.
//
// A file that changes between the end-of-input check and the end of the process
// is the same as data appended after a read, which a later run delivers.
type fileCheck struct {
	// paths are the configured path patterns.
	paths []string
	// scanner is "lines", "json_documents" or "to_the_end".
	scanner string
	// maxToken is the lines scanner's max_buffer_size.
	maxToken int
}

// pathsField is the configuration path of the file input's paths.
const pathsField = "input.config.paths"

const defaultMaxBufferSize = bufio.MaxScanTokenSize

// newFileInputCheck builds the check for the file input's configuration.
func newFileInputCheck(cfg map[string]any) *fileCheck {
	c := &fileCheck{scanner: scannerLines, maxToken: defaultMaxBufferSize}
	if l, ok := cfg["paths"].([]any); ok {
		for _, e := range l {
			if p, ok := e.(string); ok {
				c.paths = append(c.paths, p)
			}
		}
	}
	if sc, ok := cfg["scanner"].(map[string]any); ok {
		for name, sub := range sc {
			c.scanner = name
			if opts, ok := sub.(map[string]any); ok {
				if n, ok := opts["max_buffer_size"].(int); ok {
					c.maxToken = n
				}
			}
		}
	}
	return c
}

// verify checks every file the patterns match.
func (c *fileCheck) verify() error {
	var files []string
	seen := map[string]struct{}{}
	for _, p := range c.paths {
		matches := []string{p}
		if strings.ContainsAny(p, `*?[\`) {
			var err error
			if matches, err = filepath.Glob(p); err != nil {
				return &Error{Code: CodeSourceRead, Path: pathsField, Msg: "a path pattern cannot be expanded", Fix: "check the pattern", Err: err}
			}
		}
		for _, m := range matches {
			if _, dup := seen[m]; !dup {
				seen[m] = struct{}{}
				files = append(files, m)
			}
		}
	}
	for _, name := range files {
		if err := c.verifyFile(name); err != nil {
			return err
		}
	}
	return nil
}

func (c *fileCheck) verifyFile(name string) error {
	f, err := service.OSFS().Open(name)
	if err != nil {
		// Bento's own open reports a missing or unreadable file.
		return nil
	}
	defer f.Close()
	if st, serr := f.Stat(); serr == nil && !st.Mode().IsRegular() {
		return &Error{
			Code: CodeSourceRead, Path: pathsField, Msg: "the file input reads regular files only",
			Fix: "point paths at regular files; a pipe or device cannot be checked and read",
		}
	}
	return c.scan(f)
}

func (c *fileCheck) scan(f fs.File) error {
	switch c.scanner {
	case scannerLines:
		sc := bufio.NewScanner(f)
		if c.maxToken != defaultMaxBufferSize {
			sc.Buffer([]byte{}, c.maxToken)
		}
		for sc.Scan() {
		}
		if err := sc.Err(); err != nil {
			if errors.Is(err, bufio.ErrTooLong) {
				// Invariant 3: a line the scanner cannot read would end the file
				// early and silently; refuse instead.
				// guard: bento-file-read-to-end tests=TestFileInputLongLineFailsClosed|TestFileInputGrownLongLineFailsClosed
				return &Error{
					Code: CodeSourceRead, Path: "input.config.scanner.lines.max_buffer_size",
					Msg: fmt.Sprintf("a line of an input file is longer than max_buffer_size (%d bytes); the scanner cannot read past it", c.maxToken),
					Fix: "raise scanner.lines.max_buffer_size above the longest line, or fix the file",
				}
			}
			return &Error{Code: CodeSourceRead, Path: pathsField, Msg: "an input file cannot be read to its end", Fix: "check the file and the disk", Err: osCause(err)}
		}
	case "json_documents":
		dec := json.NewDecoder(f)
		for {
			var v json.RawMessage
			err := dec.Decode(&v)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return &Error{
					Code: CodeSourceRead, Path: "input.config.scanner.json_documents",
					Msg: "an input file holds a malformed JSON document; the scanner cannot read past it",
					Fix: "fix the file",
				}
			}
		}
	default: // to_the_end reads everything or fails on I/O
		if _, err := io.Copy(io.Discard, f); err != nil {
			return &Error{Code: CodeSourceRead, Path: pathsField, Msg: "an input file cannot be read to its end", Fix: "check the file and the disk", Err: osCause(err)}
		}
	}
	return nil
}
