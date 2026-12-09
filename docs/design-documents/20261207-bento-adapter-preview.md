# Bento adapter connector: preview

## Summary

**Status: Implemented as a preview (2026-12-07).** This is the connector-level design for
`conduit-connector-bento`. The cross-repo design is `ConduitIO/conduit`
`docs/design-documents/20261203-bento-redpanda-connect-adapter.md` (#3547); this document narrows it to what the
preview ships, records what the implementation and its tests found, and states where it departs from #3547.

The connector runs **one Bento component** as a Conduit connector: an input as a source, an output as a destination. It
is a preview: not registered, not supported, not part of a Conduit release.

Rules that carry the design (unchanged from #3547):

1. **Default-deny admission.** A component runs only if it has an entry in the admission manifest (`manifest.go`).
   Everything else is refused when the connector is configured, with a coded error.
2. **Ack is Conduit's.** A Bento ack function is called with `nil` from one place, after Conduit acknowledged every
   record of the batch. Nothing else acknowledges: not a timer, a full buffer, or a shutdown.
3. **No Bloblang.** Static configuration only.
4. **Direct component mode, never a stream.** The connector drives `service.OwnedInput` / `OwnedOutput` and never builds a
   Bento stream.

## Context

Bento (`github.com/warpstreamlabs/bento`, MIT) has a long tail of inputs and outputs. The 2022 prototype
(`conduitio-labs/conduit-connector-benthos`) acknowledged upstream as soon as a record was handed to a channel and used
random positions; it lost records on any crash. #3547 chose a new build on Bento's public `service` package. The spike in
`ConduitIO/conduit` #3613 verified that `OwnedInput` / `OwnedOutput` can be built outside a stream and that acks and nacks
reach the input, and found four things this connector must live with (see _Findings_).

## Scope of the preview

**Admitted** (each with a test that proves the entry, named in `manifest.go`):

| Kind | Type | Class | Why this one |
| --- | --- | --- | --- |
| input | `file` | R (replay from the start) | Runs with no external system, so the whole ack, kill and restart story is testable in CI. It has no native-equivalent claim: Conduit's own file connector is the better choice for real use. |
| output | `file` | D, fsynced | Same reason. The connector fsyncs the file before `Write` returns, see _Destination_. |

That is a deliberately small set. #3547 proposed a starter set of about four inputs and four outputs with no native Conduit
connector (`azure_service_bus_queue`, `amqp_1`, `nsq` and others). Each of those needs a real-system conformance test and an
external-state catalogue before it can be admitted ("a class is written down only with the line that proves it"), and none
could be run for this PR. They are follow-up entries, one PR each. The preview ships the **mechanism** and two entries that
exercise all of it.

**Refused with a class and a reason** (so the error teaches): `generate`, `http_server`, `http_client`, `stdin`, `socket`,
`socket_server`, `websocket`, `file_tail`, `nats`, `mqtt`, `redis_list`, `redis_pubsub` (class C: reading consumes or
forgets the record), `kafka_franz`, `kafka` (resets silently on an expired offset), `cockroachdb_changefeed`,
`aws_kinesis`, `gcp_spanner_cdc` (class B: resume state outside the Conduit checkpoint), and the outputs `drop`, `drop_on`,
`reject`, `reject_errored`, `stdout`, `inproc`, `broker`, `switch`, `fallback`, `retry` (class E). Any other type is
`not_admitted`.

**`nsq` was evaluated against nsqd v1.3.0 and is refused, input and output** (2026-12-08; #3547 proposed it as a starter
entry "if verified class A"; it is not). Each finding has a test that starts a real nsqd in Docker
(`nsq_conformance_test.go`):

- Input, silent stall then silent skip (`TestNSQChannelDeletedWhileRunningStallsThenSkips`). When the channel is deleted
  (nsqadmin has a button for it) the Bento input's client never subscribes again: the source idles with no error. A restart
  creates the channel anew at the end of the topic, so what was published in between never reaches it. The adapter cannot
  tell, and the entry's external-state row ("subscription deleted and recreated: refuse, never skip silently; where the
  component cannot tell, not admitted") is not met.
- Input, deletion by attempt count (`TestNSQDefaultMaxAttemptsDropsMessage`). Bento defaults `max_attempts` to 5; go-nsq
  finishes, which deletes at nsqd, a message delivered more often. Forcing `max_attempts: 0` would close this one; it does
  not close the first.
- Ephemeral channels (`#ephemeral`) are deleted with their messages when the last consumer leaves
  (`TestNSQEphemeralChannelDeletedOnDisconnect`).
- Output (`TestNSQOutputLosesAcknowledgedMessagesOnBrokerKill`). nsqd answers a publish from its memory queue and does not
  fsync before it replies: five messages that were answered `OK` are gone after a SIGKILL of nsqd (kept after a graceful
  stop). A destination that reported them as written would have Conduit acknowledge the records upstream (invariant 1).
- Redelivery after a kill waits for nsqd's `--msg-timeout` (60s by default) and a graceful stop requeues with go-nsq's
  default delay (`TestNSQ*` logs show `deferred=10`): latency, not loss, but worth knowing before choosing this system.

**`amqp_1` input was evaluated against RabbitMQ 4.1.8 and is refused** (#3547 proposed it as a starter entry too). A quorum
queue deletes a message once it was delivered more than the delivery limit (20 by default, 21 deliveries in total) unless
the queue has a dead-letter exchange, and a connection that dies while holding the message counts as a delivery
(`TestAMQP1QuorumQueueDropsAfterDeliveryLimit`: one message abandoned by a killed process 21 times, then the queue is
empty, nothing acknowledged). A crash-looping pipeline would delete the record. The queue's type, limit and dead-letter
setting are not visible through Bento's `amqp_1` input, so the adapter cannot tell whether continuing is safe. A classic
queue has no such limit, but the adapter cannot tell which one it is reading. Admission needs an Open-time check of the
queue through a second interface (RabbitMQ's management API or its AMQP management node) and adapter-only configuration
for it: a design change, put to DeVaris rather than decided here.

**Unsupported, and refused rather than ignored:** Bloblang and interpolation (`${! ... }`) anywhere in the component
configuration; the fields `processors`, `batching`, `check`, `mapping`, `bloblang`, `mutation`, `branches`, `cases`;
`broker`, `switch`, `fallback`, `batched`, `resource`, `read_until`, `sequence`, `inproc`, `dynamic` wrappers; Bento
streams; Bento's own batching (Conduit's `sdk.batch.*` is the single batching layer); more than one component per
connector instance; at-most-once inputs (class C); inputs that keep resume state of their own (class B).

## Config model

**Decision: the component's own YAML as one string parameter, plus the component type.** Not typed parameters per component.

```yaml
source:
  type: bento
  settings:
    input.type: file
    input.config: |
      paths: [/data/in/*.log]
      scanner:
        lines: {}
    maxPending: 1024
destination:
  type: bento
  settings:
    output.type: file
    output.config: |
      path: /data/out/records.log
```

| Option | For | Against |
| --- | --- | --- |
| YAML snippet (chosen) | One connector spec for every component; the field names are Bento's, so Bento's docs apply; adding a component is a manifest entry, not a spec change and a release. | The Conduit parameter schema cannot validate the inside. The connector validates it itself: manifest allow-list of fields, type checks, then Bento's own parser (`ConfigSpec.ParseYAML`), all at configure time. |
| Typed parameters per component | Schema-level validation, generated docs. | One spec per component; the spec and the connector grow with every admitted entry; Conduit's parameter model has no union types, so `input.type` would still need the snippet or a flat namespace of every component's fields. |

Validation is an **allow-list**: a field not listed in the entry is refused (`bento.config.field_not_admitted`). That is
what keeps Bloblang out by construction, since none of the fields that carry it are listed. A scan of the whole tree for
`${!` and for the field names above is a backstop that gives the more helpful `bento.config.bloblang_unsupported`. Error
messages carry paths and codes, never values; the text of a wrapped Bento error has its backtick- and double-quoted spans
removed, because Bento quotes the offending value in a type error (`TestBentoErrorTextIsScrubbed`). Bento's parser does not
reject unknown fields nested inside `scanner`, so only the top-level fields are allow-listed by the connector; the scanner
name is checked against `lines` and `to_the_end` (`json_documents` is not in the preview).

## Ack mapping (source)

State: a **ledger** of read batches in read order, `{seq, ackFn, n, done[], remaining}`.

- **Read.** `ReadN` calls `OwnedInput.ReadBatch` while the ledger holds fewer than `maxPending` unacknowledged records, adds
  the batch to the ledger and converts each message to a record with the position `{v, session, seq, idx, type, identity}`.
  Backpressure is `ReadN` not calling `ReadBatch`. A batch larger than `n` is returned over several calls.
- **Ack.** `Ack(position)` marks `idx` of batch `seq`. When the oldest batches have every record marked, their Bento ack
  functions are called with `nil`, in read order, one at a time. `// Invariant 1`, guard `bento-ack-only-after-ack`. A repeated
  ack is harmless; an ack from another session is ignored.
- **Teardown and failure.** Every batch still open is handed back with a **non-nil** error (a nack), then the input is
  closed with a `shutdownGrace` deadline. The order is required: `Close` blocks until every ack function it handed out was
  called (the spike measured this). Guard `bento-nack-never-acks`. If `Close` does not return in time the error
  `bento.source.shutdown_unclean` is returned from `Teardown`. The connector cannot exit the process; the SDK passes the `Teardown` error back to Conduit in the Teardown response, so Conduit sees an unclean shutdown. The upstream still holds the records.
- **Forced settings.** `auto_replay_nacks` is forced to `false`. Bento's default is `true`, which would replay a nack
  inside the process and never reach the upstream.
- **End of input.** Bento reports the end of an input only after every batch was acknowledged, so a finished file keeps the
  source blocked until the last ack, then idle (`ErrBackoffRetry`). Errors are never turned into idleness: an input that
  died returns `bento.source.read_failed`.
- **A refused ack.** If a Bento ack function returns an error, `Ack` returns `bento.source.ack_failed`; the batch is not
  nacked again (its ack function is spent); the pipeline stops and the upstream redelivers.

## Positions

A position is `{"v":1,"s":<session>,"q":<seq>,"i":<idx>,"t":<type>,"h":<identity hash>}`. It names a record within one run
(so `Ack` can find it) and the input it belongs to. **It is not a cursor.** Bento inputs cannot be told where to start, so
resume is the upstream's job:

- class A (the upstream owns delivery state): records not acknowledged are redelivered after a restart. No Bento-side state.
- class R (no cursor anywhere, the `file` input): **every start reads from the beginning.** This is replay from start,
  documented as at-least-once: nothing is skipped, and everything already delivered comes again. An operator who wants
  resume should use Conduit's own file connector.

**Invariant 2** holds because a position carries no state that must be written before a crash for the next run to be
correct. The identity hash covers the type and the manifest's identity fields (for `file`: `paths`), never other values. On
`Open`, a stored position whose type or hash differs from the configuration is refused with `bento.source.identity_changed`,
which prints the new hash; setting `acceptIdentityChange` to that hash accepts the change once (the shape of
`logrepl.allowWALGap`). Guard `bento-identity-change-refused`. Position `v` is checked; an unknown version is refused, not
misread.

## Destination

`Write(records)` serializes each record with the SDK's record format (`sdk.record.format`, OpenCDC JSON by default), so every
operation, key, metadata field and payload is represented and nothing is coerced (invariant 6). It calls
`OwnedOutput.WriteBatch`, which blocks until the output reports, and returns only after that (invariant 1: Conduit
acknowledges upstream after `Write` returns). A `writeTimeout` (default 60s) turns an output that never answers into
`bento.destination.write_timeout`.

**Return mapping.** `nil` is all written. A batch error that names failed messages gives the **longest prefix with no
failure** (`bento.destination.partial_write`); anything the connector cannot attribute to a message gives 0
(`bento.destination.write_failed`). Reporting a record as written when the output failed it would make Conduit
acknowledge it. Reading the batch error needs care: Bento's indexed walk finds no failed message for outputs whose wrappers
copy messages (it did, for the `file` output), and the first version of this code returned `n == len(recs)` with an error.
The fix uses the naive walk, cross-checked (failed count equals Bento's indexed-error count, and each failed message's body is
the body that was sent). `TestRealOutputFailureWritesNothing` is the regression test.

**The `file` output is made durable by the connector.** Bento's output appends with `write(2)` and never calls `fsync`, and
its handle is not reachable. After the output reports success the manifest entry's `AfterWrite` hook opens the file again,
`fsync`s it (on Linux `fsync` flushes the inode's dirty pages whatever descriptor asks; Go uses `F_FULLFSYNC` on macOS) and
`fsync`s the directory, then `Write` returns. Conduit acknowledges upstream only after `Write` returns (invariant 1), so it
acknowledges only data on stable storage. If the sync fails nothing is reported as written (`bento.destination.sync_failed`,
n = 0) and the batch is retried. Guard `bento-sync-before-return`; `TestAckOnlyAfterSync`, `TestSyncFailureWritesNothing`.
This replaced an earlier opt-in (`allowUnsyncedWrites`) for the power-loss window; there is no opt-in now. **A failed write fails the destination closed.** Bento's file output writes a message and its newline with two calls, and its
batch wrapper keeps writing after a failure, so a failed newline leaves a torn line and a later message would be glued onto
it and acknowledged (found in review at cfeff8af). For an output marked `TornWrites` the destination (a) writes one message
per call and stops at the first failure, (b) reports 0 written (the messages before the failure are sent again after a
restart: duplicates), (c) refuses every later `Write` with `bento.destination.output_unusable` (n = 0) until it is opened
again, and `Open` runs `Prepare`, which ends the torn tail. A pipeline whose DLQ tolerates nacks therefore never writes behind
a torn line. Tests: `TestTornWriteFailsClosed` (the review's `RLIMIT_FSIZE` case: body fits, newline fails, then later
writes in the same batch and in later batches), `TestFailureMidBatchStopsAtTheFirstMessage`.

**Directories.** Bento would create missing parent directories without syncing them. `Prepare` creates them itself and fsyncs
each new directory, deepest first, then the first directory that already existed (guard `bento-sync-dir-chain`,
`TestNewDirectoriesAreSynced`).

Two more entry rules come from reading the output: the codec is forced to `lines`
(`all-bytes` truncates the file on every message, which would keep only the last record), and a torn last line is
terminated before the next run appends (Bento writes a message and its newline with two calls, so a kill between them leaves
a line without a newline, and the next run would glue a good record onto it).

## Failure modes

| # | Failure | Behavior | Test |
| --- | --- | --- | --- |
| 1 | Crash after read, before Conduit's ack (class A) | The upstream redelivers: duplicate, no loss. | `TestKill9AtLeastOnce` |
| 2 | Crash after Conduit's ack, before the upstream applied the Bento ack | Duplicate. A `nil` from a Bento ack function means "handed to the input", not "the upstream has it": the input applies it on its own goroutine. | `TestKill9RightAfterAck` |
| 3 | Pipeline stops on a destination error | Teardown nacks every open batch; the upstream redelivers on restart. | `TestTeardownNacksOpenBatches` |
| 4 | Bento refuses an ack, or blocks | Error `bento.source.ack_failed`; nothing else is acked; `maxPending` stops reading; the stall is logged once with depth and age. | `TestAckFailureSurfacesAndIsNotRetried`, `TestMaxPendingBoundsReads` |
| 5 | Position of an unknown version or garbage | Refused with a code. | `TestOpenRefusesBadPositions`, `FuzzDecodePosition` |
| 6 | Input identity changed | Refused unless `acceptIdentityChange` equals the new hash. | `TestOpenRefusesIdentityChange` |
| 7 | Input finished (`ErrEndOfInput`) | Idle after the last ack. | `TestFileInputIdleAfterEnd` |
| 8 | Input dies | `bento.source.read_failed`, never idle. | `TestReadErrorIsNotIdle` |
| 9 | Close does not return in `shutdownGrace` | `bento.source.shutdown_unclean`; upstream still holds the records; nothing acked. | `TestTeardownReportsUncleanClose` |
| 10 | Someone adds a Bento stream | Build fails. | `TestNoStreamMode` |
| 11 | A new Bento release adds a lossy input | Cannot run: not in the manifest. | `TestAdmitInput` |
| 12 | Partial output failure | Longest successful prefix; the rest is retried (duplicates). | `TestWriteReportsLongestSuccessfulPrefix`, `TestWritePartialThroughRealBento` |
| 13 | Output failure the connector cannot attribute | 0 written. | `TestRealOutputFailureWritesNothing` |
| 14 | Destination killed after `Write` returned | The record is in the file. | `TestKill9AtLeastOnce` |
| 15 | Torn last line in the output file | Terminated before the next append. | `TestFileOutputEndsTornLine` |
| 16 | Secret in the configuration | Errors carry paths only. | `TestErrorsCarryNoConfigValues` |

## External-state catalogue

What can happen to the system behind the two admitted components while Conduit is not looking:

| Case | `file` input | `file` output |
| --- | --- | --- |
| File replaced or truncated while stopped | The next run reads the new content from its start. Records read earlier and not acknowledged, that existed only in the old content, are gone because the source of truth was replaced; this is the operator's change, not a connector gap. Test: `TestKill9FileReplay` covers restart on an unchanged file. | Appends to whatever is there. |
| File deleted | The next run fails at start (`bento.source.start_failed`) rather than reading nothing. | Created again; the earlier records are gone with the file. |
| File appended to while Conduit runs | Not read until the next start (the path list is expanded at construction). | n/a |
| Glob matches different files after a restart | `paths` is in the identity hash: a changed pattern is refused, but the same pattern matching new files is not detected. | n/a |
| Disk full | n/a | The write fails; `Write` returns an error; nothing is acknowledged. |
| Permission revoked | Start fails. | `Open` or `Write` fails with a code. |
| Two writers on one file | n/a | Unsupported; lines can interleave. |
| File truncated while it is read | Delivers what the file still holds; what was cut away is gone upstream, not lost by the connector. Delivered and counted agree, so the source goes on and idles. `TestFileInputTruncatedMidReadDeliversWhatRemains` | n/a |
| File replaced while it is read (rename over the path) | Detected at the end of the input by identity (device and inode): `bento.source.read_failed`, "replaced". The restart reads the new file. `TestFileInputReplacedMidReadFailsClosed` | n/a |
| Power loss | n/a | Reported-as-written records are fsynced first; a crash during the sync fails the write and it is retried (duplicates, no loss). |


## The file input hides scanner failures (found in review at 77f08ea)

Bento's `lines` scanner fails on a line longer than `max_buffer_size` (64 KiB by default). The `file` input then closes that file, logs the error, moves on to the next path and finally
reports the end of input, so a source that trusted that signal went idle with the rest of the file never delivered and no
error (invariants 3 and 6). Bento's public API gives a directly built component no logger and no file system hook (the
`UseFS` environment option reaches only stream builders), so the connector checks independently:

- At `Open`, before anything is read, it expands the path patterns (plain globs; `**` is refused) and reads every matched
  file with the same splitting limits as the configured scanner (`bufio.Scanner` with the same buffer). A file the scanner cannot read to its end stops the source from starting with
  `bento.source.read_failed`; nothing from that file is delivered. Non-regular files are refused (a pipe cannot be read
  twice).
- At the end of the input it checks again: the files are scanned once more; each must still be the file that was checked (same
  device and inode, else `bento.source.read_failed` "replaced"); and the number of records Bento delivered from each file
  (its `path` metadata) must equal the number of tokens the scan counts, for every scanner. The **count check is the
  structural backstop**: wherever the mirror and Bento disagree about a document, or a read fails in a way the mirror does
  not reproduce (EIO), fewer records arrive than the scan counts and the source stops (guards `bento-file-read-to-end`,
  `bento-file-count-check`; `TestFileInputLongLineFailsClosed`, `TestFileInputGrownLongLineFailsClosed`,
  `TestFileInputCountCheckCatchesDroppedRecord`, which feeds a valid file to a reader that silently drops one record).
- **The `json_documents` scanner is not in the preview** (refused at configure time, `bento.config.field_not_admitted`, "not
  in this preview"). Bento's JSON scanner decodes each document into a generic value and re-encodes it, which changes what was
  in the file: numbers go through float64 (a long decimal or a 20-digit integer is rounded, `1e400` makes the scanner fail),
  invalid UTF-8 and lone surrogates are rewritten, and duplicate keys are dropped (found in review at ebe26bc and d7c56d9).
  A mirror cannot make that safe, so the scanner waits for a later version with a decoder that preserves the bytes. The
  preview ships `lines` and `to_the_end`, which pass bytes through.
- Every matched file is `stat`ed by path and must be a regular file before it is opened, so a FIFO cannot block `Open`
  (`TestFIFOInPathsIsRefusedWithoutBlocking`). A file that does not exist stops the source at Open (Bento would retry the open
  silently forever), and **every configured path or pattern must match at least one file**: Bento skips a pattern that
  matches nothing, so `[existing, zz*]` would run on the first file alone. The error names the pattern by index
  (`input.config.paths[1]`; guard `bento-file-pattern-matches`, `TestEveryPathPatternMustMatch`).
- `to_the_end` yields an empty file as one empty message; the count check expects it (`TestFileInputCountsMatchForEveryScanner`).
- `max_buffer_size` is accepted from 1024 to 64 MiB; `-1`, `0` and smaller values are refused at configure time.
  `custom_delimiter` and `omit_empty` are not admitted, so the check and the scanner cannot differ on them.

A file that grows or shrinks after Bento finished with it also mismatches the count. That fails closed, and the restart
replays the file from the start, which is the safe direction (class R).

Limits, stated: the check mirrors Bento's scanners rather than observing them; a failure Bento has and the check does not
(a read error mid-file) is not detected by it. A file that changes in the instant between the end-of-input check and the
end of the run is the same as data appended after a read.

## Errors and paths

Error text from Bento or the operating system has quoted spans, absolute paths and the configured paths (and every directory above them, relative or with spaces) removed (`bento.destination.write_failed ...:
write [path removed]: file too large`), because a configured path can name a tenant. The connector's own messages name the
configuration path (`output.config.path`), not its value.

## Alternatives considered

1. **Typed parameters per component.** Lost: see _Config model_.
2. **Admit `generate` and `http_server` for the tests and the integration test.** Lost: both are class C in #3547
   (`generate` has no upstream; `http_server` answers 408 after handing the message on). The acceptance suite runs on test
   components registered in the test binary only; the shipped manifest has no test entry (`TestProductionManifestHasNoTestComponents`).
3. **Embed through a Bento stream and block the consumer function until Conduit's ack.** Lost, as in #3547: it needs a
   synchronization protocol per component, and a stream with a non-blocking consumer is the 2022 bug.
4. **A resume position for the `file` input** (a byte offset in the position). Lost for the preview: Bento's `file` input
   cannot start at an offset, and re-implementing a file follower inside the adapter duplicates Conduit's file connector.
   Class R states the behavior instead.

## Findings from the implementation

- A `nil` return from a Bento ack function does not mean the upstream has the ack (confirmed by #3613 and here, by
  `TestKill9RightAfterAck`, which counts the redeliveries). Kill tests have a settled variant (`TestKill9AtLeastOnce`) and an
  immediate variant.
- Bento reports the end of an input only after every batch was acknowledged.
- `WalkMessagesIndexedBy` finds nothing for a failed single-message output (fixed, see _Destination_).
- A test-component bug found the same race a real input would have: remove the message before forgetting it is in flight.

## Upgrade and rollback

A new connector; nothing existing changes. The position codec is `v:1` from day one, with decode tests. A position from a
newer codec is refused, not misread; for class A the upstream resumes by redelivery, for class R the next run replays. The
manifest is additive; removing an entry follows announce, warn, remove across two minors. Bumping Bento is a Tier 1 change
(it can change an input's ack behavior) and runs this suite plus the licence audit.

## Observability

The source logs, once per stall, why it stopped reading (pending batches, records, oldest age, `maxPending`). Errors carry
stable codes (`errors.go`). Per-instance metrics (records read and acked, ledger depth, nacks at teardown, ack latency) are
**not** implemented in the preview; the SDK's connector metrics cover records read and written.

## Licensing

See the README, "License audit", and `scripts/license_audit.py`: every Go module linked into the connector binary is
classified (124 modules: MIT 57, Apache-2.0 36, BSD-3-Clause 23, BSD-2-Clause 3, MPL-2.0 5), and no linked file carries the
Redpanda Community License header. Bento itself is MIT; the connector links no Redpanda Connect code.

## Related

- `ConduitIO/conduit` `docs/design-documents/20261203-bento-redpanda-connect-adapter.md` (#3547), spike #3613
- Acceptance suite v2: `conduit-connector-sdk` v0.18.2, revision 2.1.0
- `conduitio-labs/conduit-connector-benthos@dfde7b7` (reference only; do not use)
