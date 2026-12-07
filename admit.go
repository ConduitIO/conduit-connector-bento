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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// bloblangKeys are field names that carry Bloblang, processors or batch
// policies in Bento components. They are refused by name with a Bloblang code
// even when a manifest entry does not list them, so the message tells the user
// what the real problem is.
var bloblangKeys = map[string]struct{}{
	"processors": {}, "batching": {}, "check": {}, "mapping": {}, "bloblang": {},
	"mutation": {}, "branches": {}, "cases": {}, "extract_headers": {},
}

// interpolationMarker starts a Bento interpolation function, "${! ... }".
const interpolationMarker = "${!"

// admitted is a component configuration that passed admission.
type admitted struct {
	entry *entry
	// kind is "input" or "output".
	kind string
	// cfg is the component configuration to hand to Bento, with the entry's
	// forced fields applied.
	cfg map[string]any
	// identity is a hash of the type and the identity fields, never of other
	// values. It is stored in positions.
	identity string
	// paths are the configured file paths, removed from error text.
	paths []string
}

// admitInput decides whether the input may run and returns the configuration to
// run it with. It does not construct anything.
func (m *manifest) admitInput(typ, configYAML string) (*admitted, error) {
	return m.admit(kindInput, typ, configYAML, m.inputs, m.refusedInputs)
}

// admitOutput is admitInput for outputs.
func (m *manifest) admitOutput(typ, configYAML string) (*admitted, error) {
	return m.admit(kindOutput, typ, configYAML, m.outputs, m.refusedOutputs)
}

func (m *manifest) admit(
	kind, typ, configYAML string,
	entries map[string]*entry,
	refused map[string]refusal,
) (*admitted, error) {
	typePath := kind + ".type"
	cfgPath := kind + ".config"

	e, ok := entries[typ]
	if !ok {
		return nil, m.notAdmitted(kind, typ, typePath, entries, refused)
	}

	cfg, err := parseComponentYAML(cfgPath, configYAML)
	if err != nil {
		return nil, err
	}

	if err := scanNoBloblang(cfgPath, cfg); err != nil {
		return nil, err
	}

	for _, k := range sortedMapKeys(cfg) {
		check, listed := e.Fields[k]
		if !listed {
			return nil, newErr(CodeFieldNotAdmitted, cfgPath+"."+k,
				fmt.Sprintf("remove it; admitted fields for %s %q: %s", kind, typ, strings.Join(sortedFieldNames(e), ", ")),
				"field %q is not admitted for %s %q", k, kind, typ)
		}
		if cerr := check(cfgPath+"."+k, cfg[k]); cerr != nil {
			return nil, cerr
		}
	}
	for _, k := range e.Required {
		if _, set := cfg[k]; !set {
			return nil, newErr(CodeConfigInvalid, cfgPath+"."+k, "set it", "required field %q is missing", k)
		}
	}
	for _, k := range sortedMapKeys(e.Forced) {
		cfg[k] = e.Forced[k]
	}

	return &admitted{entry: e, kind: kind, cfg: cfg, identity: identityHash(typ, e, cfg), paths: pathValues(cfg)}, nil
}

func (m *manifest) notAdmitted(kind, typ, path string, entries map[string]*entry, refused map[string]refusal) error {
	notAdmittedCode, refusedCode := CodeInputNotAdmitted, CodeInputClassRefused
	if kind == kindOutput {
		notAdmittedCode, refusedCode = CodeOutputNotAdmitted, CodeOutputClassRefused
	}
	names := sortedKeys(entries)
	if r, ok := refused[typ]; ok {
		return newErr(refusedCode, path,
			"use one of: "+strings.Join(names, ", ")+" (or the native Conduit connector for this system)",
			"%s %q is refused (class %s): %s", kind, typ, r.Class, r.Reason)
	}
	return newErr(notAdmittedCode, path, "use one of: "+strings.Join(names, ", "),
		"%s %q has no entry in the admission manifest", kind, typ)
}

// parseComponentYAML parses the component's own configuration object. An empty
// string is an empty configuration.
func parseComponentYAML(path, s string) (map[string]any, error) {
	if strings.TrimSpace(s) == "" {
		return map[string]any{}, nil
	}
	var v any
	if err := yaml.Unmarshal([]byte(s), &v); err != nil {
		// The YAML error text can quote the offending line, which can be a
		// secret. Report the position only.
		return nil, newErr(CodeConfigInvalid, path, "fix the YAML", "the value is not valid YAML")
	}
	if v == nil {
		return map[string]any{}, nil
	}
	m, ok := normalize(v).(map[string]any)
	if !ok {
		return nil, newErr(CodeConfigInvalid, path,
			"write the component's own fields as a YAML mapping, without the component name as a wrapper key",
			"expected a mapping")
	}
	return m, nil
}

// normalize turns the map[any]any values that older YAML decoders produce into
// map[string]any, recursively.
func normalize(v any) any {
	switch t := v.(type) {
	case map[string]any:
		for k, e := range t {
			t[k] = normalize(e)
		}
		return t
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, e := range t {
			out[fmt.Sprint(k)] = normalize(e)
		}
		return out
	case []any:
		for i, e := range t {
			t[i] = normalize(e)
		}
		return t
	default:
		return v
	}
}

// scanNoBloblang walks the whole configuration tree and refuses interpolation
// functions and Bloblang-carrying field names anywhere in it.
func scanNoBloblang(path string, v any) *Error {
	switch t := v.(type) {
	case map[string]any:
		for _, k := range sortedMapKeys(t) {
			if _, bad := bloblangKeys[k]; bad {
				return newErr(CodeBloblangUnsupported, path+"."+k,
					"remove it; route and transform records with Conduit processors instead",
					"field %q carries Bloblang, processors or a batch policy", k)
			}
			if err := scanNoBloblang(path+"."+k, t[k]); err != nil {
				return err
			}
		}
	case []any:
		for i, e := range t {
			if err := scanNoBloblang(fmt.Sprintf("%s[%d]", path, i), e); err != nil {
				return err
			}
		}
	case string:
		if strings.Contains(t, interpolationMarker) {
			return newErr(CodeBloblangUnsupported, path,
				"write a literal value; interpolation functions are not supported",
				"the value contains an interpolation function")
		}
	}
	return nil
}

// identityHash hashes the component type and the entry's identity fields. It
// never includes other fields, so a credential in the configuration cannot end
// up in a position.
func identityHash(typ string, e *entry, cfg map[string]any) string {
	id := map[string]any{"type": typ}
	for _, k := range e.Identity {
		id[k] = cfg[k]
	}
	b, err := json.Marshal(id) // map keys are sorted: stable
	if err != nil {
		// Unreachable: cfg holds only YAML scalars, lists and maps.
		b = []byte(fmt.Sprint(id))
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:8])
}

func sortedMapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedFieldNames(e *entry) []string { return sortedMapKeys(e.Fields) }

// pathValues returns the values of the path fields of a file component.
func pathValues(cfg map[string]any) []string {
	var out []string
	add := func(p string) {
		// The path and every directory above it: an error can name any of them.
		for d := filepath.Clean(p); d != "." && d != string(filepath.Separator) && d != filepath.VolumeName(d); d = filepath.Dir(d) {
			out = append(out, d)
		}
		out = append(out, p)
	}
	if p, ok := cfg["path"].(string); ok {
		add(p)
	}
	if l, ok := cfg["paths"].([]any); ok {
		for _, e := range l {
			if p, ok := e.(string); ok {
				add(p)
			}
		}
	}
	// Longest first, so a path is removed whole before its parents are.
	sort.SliceStable(out, func(i, j int) bool { return len(out[i]) > len(out[j]) })
	return out
}

// redact attaches the configured paths to an error so they are removed from its
// cause's text.
func (a *admitted) redact(e *Error) *Error {
	e.Redact = a.paths
	return e
}
