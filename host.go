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

	// Component registration. Only the packages that hold admitted components
	// and their scanners are imported. Registration makes a component
	// constructible; the admission manifest decides which ones can run.
	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"
	"gopkg.in/yaml.v3"
)

// inputReader is the part of *service.OwnedInput the source uses. It exists so
// tests can stand in a component that records every ack call; it has the
// production implementation and a fake, no more.
type inputReader interface {
	ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error)
	Close(ctx context.Context) error
}

// outputWriter is the part of *service.OwnedOutput the destination uses.
type outputWriter interface {
	WriteBatch(ctx context.Context, b service.MessageBatch) error
	Close(ctx context.Context) error
}

// Direct component mode. The connector builds one Bento component through a
// private one-field spec and ParsedConfig.FieldInput / FieldOutput, which return
// a service.OwnedInput / OwnedOutput. It never builds or runs a Bento stream
// (service.Stream, service.StreamBuilder, AddConsumerFunc ...): a stream acks
// its input as soon as its consumer function returns nil, which is how the 2022
// prototype lost records. TestNoStreamMode fails the build if one appears.
// Invariant 1.

// parseComponent validates a component configuration with Bento's own parser,
// without constructing the component.
func parseComponent(a *admitted) (*service.ParsedConfig, error) {
	var field *service.ConfigField
	switch a.kind {
	case kindInput:
		field = service.NewInputField("input")
	default:
		field = service.NewOutputField("output")
	}
	raw, err := yaml.Marshal(map[string]any{a.kind: map[string]any{a.entry.Name: a.cfg}})
	if err != nil {
		return nil, &Error{Code: CodeConfigInvalid, Path: a.kind + ".config", Msg: "the configuration cannot be encoded", Err: err}
	}
	parsed, err := service.NewConfigSpec().Field(field).ParseYAML(string(raw), nil)
	if err != nil {
		return nil, &Error{
			Code: CodeConfigInvalid, Path: a.kind + ".config",
			Msg: "Bento rejected the component configuration", Fix: "check the field names and types against the Bento docs for " + a.entry.Name,
			Err: err,
		}
	}
	return parsed, nil
}

func buildInput(a *admitted) (inputReader, error) {
	parsed, err := parseComponent(a)
	if err != nil {
		return nil, err
	}
	// Invariant 1: the input is built as an OwnedInput, the only way to get its
	// ack function; no stream sits between it and the ledger.
	// guard: bento-direct-mode tests=TestNoStreamMode|TestSourceNeverAcksOnRead
	in, err := parsed.FieldInput("input")
	if err != nil {
		return nil, a.redact(&Error{Code: CodeSourceStart, Path: kindInput, Msg: "could not build the Bento input " + a.entry.Name, Err: err})
	}
	return in, nil
}

func buildOutput(a *admitted) (outputWriter, error) {
	parsed, err := parseComponent(a)
	if err != nil {
		return nil, err
	}
	out, err := parsed.FieldOutput("output")
	if err != nil {
		return nil, a.redact(&Error{Code: CodeDestinationStart, Path: kindOutput, Msg: "could not build the Bento output " + a.entry.Name, Err: err})
	}
	return out, nil
}
