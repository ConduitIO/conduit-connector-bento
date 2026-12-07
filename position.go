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
	"encoding/json"

	"github.com/conduitio/conduit-commons/opencdc"
)

// positionVersion is the version of the position codec. A decoder that meets a
// different version refuses it (CodePositionVersion) instead of guessing, so a
// position written by a newer build is never misread. Every released version
// keeps a decode test in position_test.go.
const positionVersion = 1

// position is what the source puts in every record's position.
//
// It identifies a record inside one run of the source (Session, Seq, Idx), so
// Ack can find it, and it names the input (Type, Identity), so Open can refuse
// a position that belongs to a different input. It is NOT a cursor: Bento
// inputs cannot be told where to start, so resume is the upstream's job
// (class A redelivers what was not acked, class R replays from the start).
//
// Invariant 2 (positions are crash-safe): a position carries no state that has
// to be written before a crash for the next run to be correct. A restart reads
// whatever the upstream still holds, which is a superset of what Conduit has
// not acked.
type position struct {
	V        int    `json:"v"`
	Session  string `json:"s"`
	Seq      uint64 `json:"q"`
	Idx      int    `json:"i"`
	Type     string `json:"t"`
	Identity string `json:"h"`
}

func (p position) encode() opencdc.Position {
	p.V = positionVersion
	b, err := json.Marshal(p)
	if err != nil {
		// Unreachable: only strings and numbers.
		panic("bento: encode position: " + err.Error())
	}
	return opencdc.Position(b)
}

// decodePosition parses a position. It returns CodePositionVersion for a
// version this build does not know and CodePositionInvalid for anything that is
// not a position.
func decodePosition(b opencdc.Position) (position, error) {
	var p position
	if err := json.Unmarshal(b, &p); err != nil {
		return position{}, &Error{
			Code: CodePositionInvalid,
			Msg:  "the position is not a bento connector position",
			Fix:  "do not edit stored positions; to start over, delete the connector's position by recreating the connector",
		}
	}
	if p.V != positionVersion {
		return position{}, newErr(CodePositionVersion, "",
			"run the connector version that wrote the position, or recreate the connector to start over",
			"position version %d is not supported by this build (supports %d)", p.V, positionVersion)
	}
	return p, nil
}
