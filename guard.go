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
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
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
//   - at the end of the input, again: the files are scanned once more, each file
//     must still be the file that was checked (same device and inode), and the
//     number of records Bento delivered from each file (its "path" metadata) must
//     equal the number of tokens the scan counts in it, for every scanner. The
//     count is the structural backstop: wherever the mirror and Bento disagree
//     about a document, or a read fails (EIO) in a way the mirror does not
//     reproduce, fewer records arrive than the scan counts and the source stops.
//
// A file that grows or shrinks after Bento finished with it also mismatches. That
// fails closed, and the restart replays the file from the start, which is the
// safe direction (class R).
type fileCheck struct {
	// paths are the configured path patterns.
	paths []string
	// scanner is "lines", "json_documents" or "to_the_end".
	scanner string
	// maxToken is the lines scanner's max_buffer_size.
	maxToken int

	mu        sync.Mutex
	files     []string               // matched files, in order
	snapshot  map[string]fs.FileInfo // identity at Open, by cleaned path
	delivered map[string]int         // records Bento delivered, by cleaned path
}

// pathsField is the configuration path of the file input's paths.
const pathsField = "input.config.paths"

const defaultMaxBufferSize = bufio.MaxScanTokenSize

// newFileInputCheck builds the check for the file input's configuration.
func newFileInputCheck(cfg map[string]any) *fileCheck {
	c := &fileCheck{scanner: scannerLines, maxToken: defaultMaxBufferSize, delivered: map[string]int{}}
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

func readFail(msg, fix string, cause error) *Error {
	return &Error{Code: CodeSourceRead, Path: pathsField, Msg: msg, Fix: fix, Err: cause}
}

// expand returns the files the patterns match, in order, without duplicates.
func (c *fileCheck) expand() ([]string, error) {
	var files []string
	seen := map[string]struct{}{}
	for _, p := range c.paths {
		matches := []string{p}
		if strings.ContainsAny(p, `*?[\`) {
			var err error
			if matches, err = filepath.Glob(p); err != nil {
				return nil, readFail("a path pattern cannot be expanded", "check the pattern", err)
			}
		}
		for _, m := range matches {
			if _, dup := seen[m]; !dup {
				seen[m] = struct{}{}
				files = append(files, m)
			}
		}
	}
	return files, nil
}

// verify is the check at Open: every matched file must exist, be a regular file
// (it is stat'ed by path before it is opened, so a FIFO cannot block the open) and
// be readable to its end by the configured scanner. It records each file's
// identity for the check at the end of the input.
func (c *fileCheck) verify() error {
	files, err := c.expand()
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return readFail("the path patterns match no file", "the patterns are expanded once, when the source starts; create the files first", nil)
	}
	snapshot := make(map[string]fs.FileInfo, len(files))
	for _, name := range files {
		st, _, err := c.scanFile(name)
		if err != nil {
			return err
		}
		snapshot[filepath.Clean(name)] = st
	}
	c.mu.Lock()
	c.files, c.snapshot = files, snapshot
	c.mu.Unlock()
	return nil
}

// deliver counts a record Bento delivered from a file.
func (c *fileCheck) deliver(path string) {
	c.mu.Lock()
	c.delivered[filepath.Clean(path)]++
	c.mu.Unlock()
}

// finish is the check at the end of the input.
func (c *fileCheck) finish() error {
	c.mu.Lock()
	files, snapshot := c.files, c.snapshot
	delivered := make(map[string]int, len(c.delivered))
	for k, v := range c.delivered {
		delivered[k] = v
	}
	c.mu.Unlock()

	for _, name := range files {
		key := filepath.Clean(name)
		st, n, err := c.scanFile(name)
		if err != nil {
			return err
		}
		if !os.SameFile(st, snapshot[key]) {
			return readFail("an input file was replaced while it was read", "it is read again from the start when the pipeline restarts", nil)
		}
		// Invariant 3: fewer records than the file holds means Bento dropped
		// some without saying so; more means the file changed under it. Either
		// way, stop.
		// guard: bento-file-count-check tests=TestFileInputCountCheckCatchesDroppedRecord|TestFileInputJSONNumberBeyondFloat64FailsClosed
		if got := delivered[key]; got != n {
			return readFail(fmt.Sprintf("the input delivered %d records from a file that holds %d", got, n),
				"records were dropped or the file changed while it was read; the pipeline restarts from the start of the file", nil)
		}
		delete(delivered, key)
	}
	if len(delivered) > 0 {
		return readFail("the input delivered records from a file that is not one of the matched files", "restart the pipeline", nil)
	}
	return nil
}

// scanFile stats name (refusing anything but a regular file before it is
// opened), reads it with the configured scanner's limits and returns its
// identity and the number of tokens the scanner yields.
func (c *fileCheck) scanFile(name string) (fs.FileInfo, int, error) {
	st, err := os.Stat(name)
	if err != nil {
		return nil, 0, readFail("an input file cannot be found or read", "check that the file exists and is readable", osCause(err))
	}
	if !st.Mode().IsRegular() {
		return nil, 0, readFail("the file input reads regular files only", "point paths at regular files; a pipe or device cannot be checked and read", nil)
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, 0, readFail("an input file cannot be opened", "check the file's permissions", osCause(err))
	}
	defer f.Close()
	n, err := c.scan(f)
	return st, n, err
}

// scan reads f the way the configured scanner does and returns the number of
// tokens. It fails on what makes the scanner give up.
func (c *fileCheck) scan(f io.Reader) (int, error) {
	n := 0
	switch c.scanner {
	case scannerLines:
		sc := bufio.NewScanner(f)
		if c.maxToken != defaultMaxBufferSize {
			sc.Buffer([]byte{}, c.maxToken)
		}
		for sc.Scan() {
			n++
		}
		if err := sc.Err(); err != nil {
			if errors.Is(err, bufio.ErrTooLong) {
				// Invariant 3: a line the scanner cannot read would end the file
				// early and silently; refuse instead.
				// guard: bento-file-read-to-end tests=TestFileInputLongLineFailsClosed|TestFileInputGrownLongLineFailsClosed
				return 0, &Error{
					Code: CodeSourceRead, Path: "input.config.scanner.lines.max_buffer_size",
					Msg: fmt.Sprintf("a line of an input file is longer than max_buffer_size (%d bytes); the scanner cannot read past it", c.maxToken),
					Fix: "raise scanner.lines.max_buffer_size above the longest line, or fix the file",
				}
			}
			return 0, readFail("an input file cannot be read to its end", "check the file and the disk", osCause(err))
		}
	case "json_documents":
		// Decoded into the same generic value Bento decodes into (any), so a
		// document Bento fails on (a number outside float64) fails here too;
		// numbers are read as json.Number to see them as written.
		dec := json.NewDecoder(f)
		dec.UseNumber()
		for {
			var v any
			err := dec.Decode(&v)
			if errors.Is(err, io.EOF) {
				return n, nil
			}
			if err != nil {
				return 0, &Error{
					Code: CodeSourceRead, Path: "input.config.scanner.json_documents",
					Msg: "an input file holds a JSON document the scanner cannot read; it cannot read past it",
					Fix: "fix the file",
				}
			}
			if nerr := checkNumbers(v); nerr != nil {
				return 0, nerr
			}
			n++
		}
	default: // to_the_end yields the whole file as one message
		b, err := io.Copy(io.Discard, f)
		if err != nil {
			return 0, readFail("an input file cannot be read to its end", "check the file and the disk", osCause(err))
		}
		if b > 0 {
			n = 1
		}
	}
	return n, nil
}

// checkNumbers refuses a number Bento would read wrongly. Bento decodes JSON
// numbers into float64, which fails outside its range and silently rounds a
// value with more digits than it holds (invariant 6). A number passes only when
// float64 keeps its value: the shortest decimal that parses back to the same
// float64 must equal the number as written, compared exactly (so 0.1, 1.5 and
// 1e10 pass, and 0.1000000000000000055511151231257827, a 20-digit integer and
// 1.00000000000000001e0 do not).
func checkNumbers(v any) *Error {
	switch t := v.(type) {
	case json.Number:
		if !floatKeepsValue(string(t)) {
			return numErr("a number that a float64 cannot hold exactly")
		}
	case map[string]any:
		for _, e := range t {
			if err := checkNumbers(e); err != nil {
				return err
			}
		}
	case []any:
		for _, e := range t {
			if err := checkNumbers(e); err != nil {
				return err
			}
		}
	}
	return nil
}

func numErr(what string) *Error {
	return &Error{
		Code: CodeSourceRead, Path: "input.config.scanner.json_documents",
		Msg: "an input file holds " + what + "; Bento's JSON scanner cannot deliver it unchanged",
		Fix: "fix the file, or carry the number as a string",
	}
}

// maxExponent bounds the exponent of a number before it is expanded: beyond it
// the value is out of float64 range or an underflow to zero, and expanding a
// huge power of ten would cost memory.
const maxExponent = 400

// floatKeepsValue reports whether the decimal literal s survives a round trip
// through float64 unchanged.
func floatKeepsValue(s string) bool {
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(strings.TrimPrefix(s[i+1:], "+"))
		if err != nil || exp > maxExponent || exp < -maxExponent {
			return false
		}
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsInf(f, 0) {
		return false
	}
	orig, ok := new(big.Rat).SetString(s)
	if !ok {
		return false
	}
	back, ok := new(big.Rat).SetString(strconv.FormatFloat(f, 'g', -1, 64))
	return ok && orig.Cmp(back) == 0
}
