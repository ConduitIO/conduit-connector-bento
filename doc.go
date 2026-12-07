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

// Package bento is a Conduit connector that runs one Bento component (an input
// or an output) as a Conduit source or destination.
//
// # Status
//
// Preview. Not registered, not supported, not part of a Conduit release.
//
// # What it hosts
//
// Only components that have an entry in the admission manifest (manifest.go)
// run; anything else is refused when the connector is configured, with a coded
// error (errors.go). The manifest records each component's delivery class and
// the evidence for it. Default deny: a new Bento release that adds a lossy input
// cannot add a lossy path.
//
// # Invariants
//
// The package enforces these data-integrity invariants:
//
//  1. Never acknowledge upstream before Conduit has acknowledged. A Bento ack
//     function is called with nil from exactly one place, ledger.releaseReady,
//     and only for batches whose every record Conduit acknowledged. No timer,
//     full buffer or shutdown acknowledges (guards bento-ack-only-after-ack and
//     bento-nack-never-acks). The destination returns from Write only after the
//     Bento output reported a result.
//  2. Positions are crash-safe. A position carries no state that must be written
//     before a crash; resume is the upstream's job (see position.go). A position
//     that names a different input is refused (guard
//     bento-identity-change-refused).
//  3. At-least-once is the floor. A crash after a read and before the ack leaves
//     the record with the upstream, which redelivers it (class A) or replays it
//     (class R).
//
// Direct component mode is a precondition of invariant 1: the package never
// builds a Bento stream (guard bento-direct-mode, TestNoStreamMode).
//
// Neighbors: the Conduit connector SDK (github.com/conduitio/conduit-connector-sdk)
// drives Source and Destination; Bento (github.com/warpstreamlabs/bento) provides
// the components through its public service package.
package bento
