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
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
)

// InputConfig selects and configures the Bento input a source runs.
type InputConfig struct {
	// Type is the Bento input type, such as "file". Only inputs in the
	// admission manifest run; any other type is refused when the connector is
	// configured, with a coded error that says why.
	Type string `json:"type" validate:"required"`
	// Config is the input's own configuration as a YAML mapping: the fields
	// that go under the input type in a Bento config, without the type as a
	// wrapper key. Values are static: Bloblang, interpolation functions
	// (`${! ... }`), processors and batch policies are refused.
	Config string `json:"config"`
}

// SourceConfig is the configuration of the source.
type SourceConfig struct {
	sdk.DefaultSourceMiddleware

	// Input is the Bento input to run.
	Input InputConfig `json:"input"`
	// MaxPending bounds the records that were read from the input and are not
	// yet acknowledged upstream. When it is reached the source stops reading
	// until Conduit acknowledges more. It must be at least the sdk.batch.size
	// the pipeline uses, or the source stalls.
	MaxPending int `json:"maxPending" default:"1024" validate:"gt=0"`
	// ShutdownGrace is how long teardown waits for the Bento input to close
	// after every open batch was handed back unacknowledged.
	ShutdownGrace time.Duration `json:"shutdownGrace" default:"30s"`
	// AcceptIdentityChange is the identity hash the connector printed when it
	// refused to start because the input's identity (type and the fields that
	// name the stream, such as the file paths) differs from the one stored in
	// the position. Setting it to that hash accepts the new identity once.
	// Leave it empty otherwise.
	AcceptIdentityChange string `json:"acceptIdentityChange"`

	admitted *admitted
}

// Validate refuses components and configurations that are not admitted.
func (c *SourceConfig) Validate(context.Context) error {
	return c.validate(admissions)
}

func (c *SourceConfig) validate(m *manifest) error {
	a, err := m.admitInput(c.Input.Type, c.Input.Config)
	if err != nil {
		return err
	}
	if _, err := parseComponent(a); err != nil {
		return err
	}
	c.admitted = a
	return nil
}

// OutputConfig selects and configures the Bento output a destination runs.
type OutputConfig struct {
	// Type is the Bento output type, such as "file". Only outputs in the
	// admission manifest run.
	Type string `json:"type" validate:"required"`
	// Config is the output's own configuration as a YAML mapping, see
	// input.config. Values are static.
	Config string `json:"config"`
	// AllowUnsyncedWrites is the opt-in for outputs whose successful return
	// means the data reached the operating system, not stable storage (the
	// `file` output). With it a record reported as written survives a kill -9
	// of Conduit but can be lost on power loss or a kernel crash.
	AllowUnsyncedWrites bool `json:"allowUnsyncedWrites"`
}

// DestinationConfig is the configuration of the destination.
type DestinationConfig struct {
	sdk.DefaultDestinationMiddleware

	// Output is the Bento output to run.
	Output OutputConfig `json:"output"`
	// WriteTimeout is how long one write may wait for the output to report
	// success or failure. When it passes the write fails and the pipeline stops;
	// a record may still be written late, which can duplicate it after a retry.
	WriteTimeout time.Duration `json:"writeTimeout" default:"60s"`
	// ShutdownGrace is how long teardown waits for the Bento output to close.
	ShutdownGrace time.Duration `json:"shutdownGrace" default:"30s"`

	admitted *admitted
}

// Validate refuses components and configurations that are not admitted.
func (c *DestinationConfig) Validate(context.Context) error {
	return c.validate(admissions)
}

func (c *DestinationConfig) validate(m *manifest) error {
	a, err := m.admitOutput(c.Output.Type, c.Output.Config, optIns{allowUnsyncedWrites: c.Output.AllowUnsyncedWrites})
	if err != nil {
		return err
	}
	if _, err := parseComponent(a); err != nil {
		return err
	}
	c.admitted = a
	return nil
}

// admissions is the manifest the connector enforces. Tests replace entries
// before any connector starts; nothing else writes to it.
var admissions = productionManifest()
