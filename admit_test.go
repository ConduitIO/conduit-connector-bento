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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/matryer/is"
)

func TestAdmitInput(t *testing.T) {
	prod := productionManifest()
	tests := []struct {
		name string
		typ  string
		cfg  string
		code string // "" means admitted
	}{
		{"file ok", "file", "paths: [/tmp/a.txt]", ""},
		{"file scanner ok", "file", "paths: [/tmp/a.txt]\nscanner:\n  to_the_end: {}", ""},
		{"file explicit false ok", "file", "paths: [/tmp/a.txt]\ndelete_on_finish: false\nauto_replay_nacks: false", ""},
		{"unknown type", "no_such_input", "", CodeInputNotAdmitted},
		{"generate refused", "generate", "mapping: root = 1", CodeInputClassRefused},
		{"http_server refused", "http_server", "path: /post", CodeInputClassRefused},
		{"redis_list refused", "redis_list", "key: k", CodeInputClassRefused},
		{"kafka_franz refused", "kafka_franz", "", CodeInputClassRefused},
		{"cockroachdb_changefeed refused", "cockroachdb_changefeed", "", CodeInputClassRefused},
		{"delete_on_finish true", "file", "paths: [a]\ndelete_on_finish: true", CodeRequireViolated},
		{"auto_replay_nacks true", "file", "paths: [a]\nauto_replay_nacks: true", CodeRequireViolated},
		{"unlisted field", "file", "paths: [a]\nmax_buffer: 10", CodeFieldNotAdmitted},
		{"processors", "file", "paths: [a]\nprocessors: [{mapping: 'root = this'}]", CodeBloblangUnsupported},
		{"batching", "file", "paths: [a]\nbatching: {count: 3}", CodeBloblangUnsupported},
		{"interpolation", "file", "paths: ['/tmp/${! now() }.txt']", CodeBloblangUnsupported},
		{"interpolation in nested", "file", "paths: [a]\nscanner:\n  lines:\n    custom_delimiter: '${! x }'", CodeBloblangUnsupported},
		{"scanner not admitted", "file", "paths: [a]\nscanner:\n  switch: []", CodeFieldNotAdmitted},
		{"two scanners", "file", "paths: [a]\nscanner:\n  lines: {}\n  to_the_end: {}", CodeConfigInvalid},
		{"missing paths", "file", "", CodeConfigInvalid},
		{"empty paths", "file", "paths: []", CodeConfigInvalid},
		{"not yaml", "file", "paths: [", CodeConfigInvalid},
		{"not a mapping", "file", "- a", CodeConfigInvalid},
		{"wrapped in type key", "file", "file:\n  paths: [a]", CodeFieldNotAdmitted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is := is.New(t)
			_, err := prod.admitInput(tt.typ, tt.cfg)
			is.Equal(CodeOf(err), tt.code)
			if tt.code == "" {
				is.NoErr(err)
			}
		})
	}
}

func TestAdmitOutput(t *testing.T) {
	prod := productionManifest()
	tests := []struct {
		name string
		typ  string
		cfg  string
		opt  optIns
		code string
	}{
		{"file ok", "file", "path: /tmp/out.log", optIns{allowUnsyncedWrites: true}, ""},
		{"file without opt-in", "file", "path: /tmp/out.log", optIns{}, CodeOptInRequired},
		{"file all-bytes truncates", "file", "path: /tmp/o\ncodec: all-bytes", optIns{allowUnsyncedWrites: true}, CodeRequireViolated},
		{"file interpolated path", "file", "path: /tmp/${! json(\"id\") }.log", optIns{allowUnsyncedWrites: true}, CodeBloblangUnsupported},
		{"file missing path", "file", "", optIns{allowUnsyncedWrites: true}, CodeConfigInvalid},
		{"drop refused", "drop", "", optIns{}, CodeOutputClassRefused},
		{"stdout refused", "stdout", "", optIns{}, CodeOutputClassRefused},
		{"inproc refused", "inproc", "x", optIns{}, CodeOutputClassRefused},
		{"unknown", "no_such_output", "", optIns{}, CodeOutputNotAdmitted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is := is.New(t)
			_, err := prod.admitOutput(tt.typ, tt.cfg, tt.opt)
			is.Equal(CodeOf(err), tt.code)
		})
	}
}

// TestForcedFieldsAreApplied: auto_replay_nacks and delete_on_finish are forced
// off even when the user says nothing, because the Bento default for
// auto_replay_nacks is true (a nack would replay in-process and never reach the
// upstream).
func TestForcedFieldsAreApplied(t *testing.T) {
	is := is.New(t)
	a, err := productionManifest().admitInput("file", "paths: [x]")
	is.NoErr(err)
	is.Equal(a.cfg["auto_replay_nacks"], false)
	is.Equal(a.cfg["delete_on_finish"], false)
}

// TestIdentity: the identity hash follows the identity fields only.
func TestIdentity(t *testing.T) {
	is := is.New(t)
	m := productionManifest()
	a, _ := m.admitInput("file", "paths: [x]")
	b, _ := m.admitInput("file", "paths: [x]\nscanner: {to_the_end: {}}")
	c, _ := m.admitInput("file", "paths: [y]")
	is.Equal(a.identity, b.identity) // a scanner change is not a different stream
	is.True(a.identity != c.identity)
}

// TestErrorsCarryNoConfigValues: error text names paths, never values, so a
// secret in a component configuration cannot reach a log.
func TestErrorsCarryNoConfigValues(t *testing.T) {
	is := is.New(t)
	_, err := productionManifest().admitInput("file", "paths: [a]\ndelete_on_finish: s3cr3t-token")
	is.True(err != nil)
	is.True(!strings.Contains(err.Error(), "s3cr3t-token"))
	_, err = productionManifest().admitInput("file", "paths: [a, 's3cr3t-token'\n")
	is.True(err != nil)
	is.True(!strings.Contains(err.Error(), "s3cr3t-token"))
}

// TestProductionManifestHasNoTestComponents: the test components are
// registered in the test binary only.
func TestProductionManifestHasNoTestComponents(t *testing.T) {
	is := is.New(t)
	for _, n := range append(productionManifest().inputNames(), productionManifest().outputNames()...) {
		is.True(!strings.HasPrefix(n, "test_"))
	}
	is.Equal(productionManifest().inputNames(), []string{"file"})
	is.Equal(productionManifest().outputNames(), []string{"file"})
}

// TestManifestEntriesNameRealTests: an entry is valid only with the test that
// proves it. Every Test name in an entry's Why must exist in this package.
func TestManifestEntriesNameRealTests(t *testing.T) {
	is := is.New(t)
	existing := map[string]bool{}
	files, err := filepath.Glob("*_test.go")
	is.NoErr(err)
	fset := token.NewFileSet()
	for _, f := range files {
		af, err := parser.ParseFile(fset, f, nil, 0)
		is.NoErr(err)
		for _, d := range af.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil {
				existing[fn.Name.Name] = true
			}
		}
	}
	re := regexp.MustCompile(`\bTest[A-Z][A-Za-z0-9_]*`)
	m := productionManifest()
	for _, group := range []map[string]*entry{m.inputs, m.outputs} {
		for name, e := range group {
			names := re.FindAllString(e.Why, -1)
			is.True(len(names) > 0) // entry names no test: " + name
			for _, n := range names {
				if !existing[n] {
					t.Errorf("entry %q names test %s, which does not exist", name, n)
				}
			}
		}
	}
}

// TestNoStreamMode fails the build if the package (outside tests) touches a
// Bento stream. A stream acks its input when its consumer function returns nil,
// which is how the 2022 prototype lost records (invariant 1).
func TestNoStreamMode(t *testing.T) {
	forbidden := map[string]bool{
		"NewStreamBuilder": true, "StreamBuilder": true, "Stream": true,
		"AddConsumerFunc": true, "AddBatchConsumerFunc": true, "AddProducerFunc": true,
		"AddInputYAML": true, "AddOutputYAML": true, "AddProcessorYAML": true,
		"SetYAML": true, "AsYAML": true, "BuildStream": true,
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		af, err := parser.ParseFile(fset, f, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		ast.Inspect(af, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok && forbidden[sel.Sel.Name] {
				t.Errorf("%s: %s uses a Bento stream API (%s); the connector must drive components directly",
					fset.Position(sel.Pos()), f, sel.Sel.Name)
			}
			return true
		})
		for _, imp := range af.Imports {
			if strings.Contains(imp.Path.Value, "bento/internal") {
				t.Errorf("%s imports a Bento internal package", f)
			}
		}
	}
	if checked < 6 {
		t.Fatalf("TestNoStreamMode inspected only %d files: the walk is broken", checked)
	}
}

// TestBentoErrorTextIsScrubbed: Bento's own error for a bad value quotes the
// value; the connector's error must not repeat it.
func TestBentoErrorTextIsScrubbed(t *testing.T) {
	is := is.New(t)
	a, err := productionManifest().admitInput("file", "paths: [a]\nscanner:\n  lines:\n    max_buffer_size: s3cr3tvalue")
	is.NoErr(err)
	_, err = buildInput(a)
	is.Equal(CodeOf(err), CodeSourceStart)
	is.True(!strings.Contains(err.Error(), "s3cr3t"))
	is.True(strings.Contains(err.Error(), "max_buffer_size")) // the field name stays
}
