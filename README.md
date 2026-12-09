# Conduit Connector for <!-- readmegen:name -->Bento<!-- /readmegen:name -->

> **Preview.** This connector is not registered in the Conduit connector registry, is not supported, and is not part of
> any Conduit release. Interfaces, parameters and the set of admitted components can change without notice. Do not run it
> on data you cannot replay.

[Conduit](https://conduit.io) connector that runs one [Bento](https://github.com/warpstreamlabs/bento) component as a
Conduit connector: a Bento **input** as a source, a Bento **output** as a destination.

<!-- readmegen:description -->
**Preview. Not registered, not supported, not part of a Conduit release.**

Runs one [Bento](https://github.com/warpstreamlabs/bento) component as a
Conduit connector: an input as a source, an output as a destination. Only
components in the connector's admission manifest run; everything else is
refused when the connector is configured, with a coded error. Records are
acknowledged upstream only after Conduit has acknowledged them.

Admitted in this preview: input `file` (replays from the start on every
restart) and output `file` (fsynced before it reports a write). Config
values are static: Bloblang, interpolation, processors and Bento batching
are refused.<!-- /readmegen:description -->

## What is admitted

A component runs only if it has an entry in the connector's **admission manifest**
([`manifest.go`](manifest.go)). Everything else is refused when the connector is configured, with a stable error code,
the configuration path and a suggested fix.

| Kind | Component | Delivery class | Notes |
| --- | --- | --- | --- |
| input | `file` | R: replays from the start; fails closed on a line the scanner cannot read | No cursor. **Every start reads from the first line**, so a restart delivers records again. For resume, use Conduit's own file connector. `delete_on_finish` and `auto_replay_nacks` are forced off. |
| output | `file` | D: durable on return | Appends one line per record with `write(2)`, then the connector `fsync`s the file (and its directory) before `Write` returns, so Conduit acknowledges upstream only data that is on stable storage. If the sync fails, nothing is reported as written (`bento.destination.sync_failed`). `codec` is forced to `lines`. |

That is the whole preview set: the preview ships the mechanism, and two components that exercise all of it without an
external system. Further components are added one at a time, each with a real-system test (see
[the design](docs/design-documents/20261207-bento-adapter-preview.md)).

Refused with a reason: at-most-once inputs (`generate`, `http_server`, `http_client`, `stdin`, `socket`, `websocket`,
`file_tail`, `nats`, `mqtt`, `redis_list`, `redis_pubsub`), inputs that keep resume state outside Conduit's checkpoint or
reset silently (`kafka_franz`, `kafka`, `cockroachdb_changefeed`, `aws_kinesis`, `gcp_spanner_cdc`), `amqp_1` (on RabbitMQ a quorum queue deletes a message after 20 deliveries unless it has a dead-letter exchange, which the
adapter cannot see), `nsq` (a deleted channel
stalls the input with no error and a restart then skips what was published meanwhile; a message is deleted after 5
deliveries by default), and outputs whose success does not mean written (`drop`, `stdout`, `inproc`, `nsq` (answers
from nsqd's memory queue, lost on a broker kill), wrappers such as `broker`, `switch`, `fallback`, `retry`).

**Not supported, and refused:** Bloblang, interpolation (`${! ... }`), `processors`, `batching` and other fields that carry
them; more than one component per connector; Bento streams. Use Conduit's processors and `sdk.batch.*` instead.

## Source

The source runs a Bento input and delivers each message as a `create` record: the payload is the message body (raw),
Bento message metadata is copied with the prefix `bento.meta.`, and `bento.input.type` names the input.

### Configuration

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "bento"
        type: source
        settings:
          # Type is the Bento input type, such as "file". Only inputs in the
          # admission manifest run; any other type is refused when the connector
          # is configured, with a coded error that says why.
          # Type: string
          # Required: yes
          input.type: ""
          # AcceptIdentityChange is the identity hash the connector printed when
          # it refused to start because the input's identity (type and the
          # fields that name the stream, such as the file paths) differs from
          # the one stored in the position. Setting it to that hash accepts the
          # new identity once. Leave it empty otherwise.
          # Type: string
          # Required: no
          acceptIdentityChange: ""
          # Config is the input's own configuration as a YAML mapping: the
          # fields that go under the input type in a Bento config, without the
          # type as a wrapper key. Values are static: Bloblang, interpolation
          # functions (`${! ... }`), processors and batch policies are refused.
          # Type: string
          # Required: no
          input.config: ""
          # MaxPending bounds the records that were read from the input and are
          # not yet acknowledged upstream. When it is reached the source stops
          # reading until Conduit acknowledges more. It must be at least the
          # sdk.batch.size the pipeline uses, or the source stalls.
          # Type: int
          # Required: no
          maxPending: "1024"
          # ShutdownGrace is how long teardown waits for the Bento input to
          # close after every open batch was handed back unacknowledged.
          # Type: duration
          # Required: no
          shutdownGrace: "30s"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "100"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

`input.config` is the component's own configuration as a YAML string: the fields that sit under the input type in a Bento
config, without the type as a wrapper key. It is validated against the manifest's allow-list for the type, then by Bento's
own parser, when the connector is configured.

## Destination

The destination serializes each record with `sdk.record.format` (OpenCDC JSON by default, so every operation, key,
metadata field and payload is kept) and writes it with a Bento output. `Write` returns only after the output reports
success or failure.

### Configuration

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "bento"
        type: destination
        settings:
          # Type is the Bento output type, such as "file". Only outputs in the
          # admission manifest run.
          # Type: string
          # Required: yes
          output.type: ""
          # Config is the output's own configuration as a YAML mapping, see
          # input.config. Values are static.
          # Type: string
          # Required: no
          output.config: ""
          # ShutdownGrace is how long teardown waits for the Bento output to
          # close.
          # Type: duration
          # Required: no
          shutdownGrace: "30s"
          # WriteTimeout is how long one write may wait for the output to report
          # success or failure. When it passes the write fails and the pipeline
          # stops; a record may still be written late, which can duplicate it
          # after a retry.
          # Type: duration
          # Required: no
          writeTimeout: "60s"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

## Delivery semantics

**At-least-once.** Nothing is acknowledged upstream before Conduit has acknowledged it, and nothing is lost on a crash:
duplicates are possible, loss is not.

- **Ack propagation (source).** The connector drives the Bento input directly (`service.OwnedInput`), never through a Bento
  stream, and holds the input's acknowledgement function itself. It calls it with success only after Conduit has
  acknowledged every record of the batch, in read order. Records that are open at shutdown are handed back with a nack,
  never an ack. `maxPending` (default 1024) bounds the records that were read and are not yet acknowledged upstream.
- **Positions.** A position names a record inside one run and the input it belongs to. It is **not a cursor**: Bento inputs
  cannot be told where to start, so resume is the upstream's job. For a class A input (the upstream owns delivery state) a
  restart redelivers what was not acknowledged. For the `file` input (class R) a restart **replays from the start**.
  A position that belongs to a different input (a changed `paths`, queue or topic) is refused with
  `bento.source.identity_changed`; setting `acceptIdentityChange` to the hash in the error accepts the change once.
- **Crash after Conduit's ack.** A `nil` from a Bento acknowledgement function means the ack was handed to the input, which
  applies it on its own goroutine. A `kill -9` right after can redeliver a record Conduit had acknowledged. Measured with
  the directory-queue test input: 0 to 1 acknowledged records of 30 came back after a kill right after 12 acks (the test
  bounds it at 3, `TestKill9RightAfterAck`). With the ack settled first, acknowledged records come back zero times and the
  one record that was written but not acknowledged comes back once (`TestKill9AtLeastOnce`).
- **Lines the scanner cannot read.** Bento's `file` input drops the rest of a file when a line is longer than
  `max_buffer_size` (64 KiB by default), and then reports the end of input. The connector
  checks the files itself, before it starts and again at the end of the input (the files must be unchanged, and the records
  delivered per file must equal what the scan counts), and fails with `bento.source.read_failed` instead of going idle. A file
  replaced while it is read fails the same way; a file truncated while it is read delivers what remains. `scanner.lines.max_buffer_size` must be 1024 to 67108864. Every path or pattern must match a file when the source starts.
  Not admitted: the `json_documents` scanner (not in this preview: Bento's decoder re-encodes numbers, invalid UTF-8 and
  duplicate keys), `**` globs, `custom_delimiter`, `omit_empty`.
- **Failed writes.** Bento's file output can leave a partial line when a write fails. After any write or sync error the
  destination refuses every later `Write` (`bento.destination.output_unusable`, nothing written) until it is opened again,
  which ends the torn line. It also writes one message per call and stops at the first failure, so nothing is written behind
  a torn line. A failed write reports 0 written; records written before the failure are sent again (duplicates).
- **Destination.** A batch error that names failed records reports the longest prefix with no failure as written; a failure
  the connector cannot attribute reports zero. Records after the first failure are written again after the retry
  (duplicates). `writeTimeout` (default 60s) stops a write that gets no answer.
- **Ordering.** The destination writes a batch in order with one writer. The source preserves the order the Bento input
  delivers; whether an upstream's delivery order is its storage order is a property of that upstream and is not claimed.
- **Shutdown.** Teardown nacks every open batch, then closes the input with `shutdownGrace` (default 30s). If the input does
  not close in time, `Teardown` returns the coded error `bento.source.shutdown_unclean` (the destination returns
  `bento.destination.shutdown_unclean` the same way). The connector cannot exit the plugin process itself; the SDK returns
  the `Teardown` error to Conduit in the Teardown response, which is how Conduit learns the shutdown was unclean. The
  upstream still holds the unacknowledged records.

### Error codes

`bento.input.not_admitted`, `bento.input.class_refused`, `bento.output.not_admitted`, `bento.output.class_refused`,
`bento.config.bloblang_unsupported`, `bento.config.require_violated`,
`bento.config.field_not_admitted`, `bento.config.invalid`, `bento.source.identity_changed`,
`bento.source.position_invalid`, `bento.source.position_version`, `bento.source.shutdown_unclean`,
`bento.source.start_failed`, `bento.source.read_failed`, `bento.source.ack_failed`, `bento.destination.start_failed`,
`bento.destination.partial_write`, `bento.destination.write_failed`, `bento.destination.sync_failed`, `bento.destination.write_timeout`,
`bento.destination.shutdown_unclean`. Messages have the form `<code>: <what> (<config path>); fix: <what to change>`
and never contain configuration values.

## Example pipeline

Copies a file to another file. Build the connector (`make build`), put the binary in Conduit's connectors directory
(`conduit-connector-bento`), and run:

```yaml
version: 2.2
pipelines:
  - id: bento-file-copy
    status: running
    connectors:
      - id: in
        type: source
        plugin: standalone:bento
        settings:
          input.type: file
          input.config: |
            paths: [/data/in/events.log]
            scanner:
              lines: {}
      - id: out
        type: destination
        plugin: standalone:bento
        settings:
          output.type: file
          output.config: |
            path: /data/out/events.out.log
```

Every start reads `/data/in/events.log` from its first line (class R). The output file holds one OpenCDC JSON record per
line.

## License audit

The connector is Apache-2.0. Bento is MIT, and **no Redpanda Connect code is linked**: only Bento's own `io` and `pure`
component packages are imported, and the admission manifest decides which components can run. Redpanda Connect's
enterprise components are under the Redpanda Community License (RCL), which restricts use; none are used.

Audit of the Go modules linked into the connector binary (`python3 scripts/license_audit.py`, run against `go list -deps
./cmd/connector`; it also scans the linked source files for the RCL header):

| License | Modules |
| --- | --- |
| MIT | 57 (includes `github.com/warpstreamlabs/bento` v1.23.0, 77 linked packages) |
| Apache-2.0 | 36 (includes this module and the Conduit SDK) |
| BSD-3-Clause | 23 |
| BSD-2-Clause | 3 |
| MPL-2.0 | 5 (`hashicorp/go-plugin`, `go-uuid`, `golang-lru`, `golang-lru/arc`, `yamux`: pulled in by the Conduit connector SDK, file-level copyleft, no use restriction) |
| RCL, BUSL, SSPL, Elastic, GPL, LGPL, AGPL | 0 |

Files with an RCL or "Redpanda Enterprise file" header among the linked packages: **0**. Bento's tree contains no RCL text.
The script exits non-zero when any module has no recognised license or any linked file has the RCL header, and CI runs it
(`license` workflow).

## Acceptance tests

The Conduit acceptance suite **v2, revision 2.1.0** (SDK v0.18.2, including DST-12, the write-count contract) runs for both
sides in `TestAcceptanceV2`, with the in-memory test components (a broker with class A semantics and an output with a
poison record). The test components are registered in the test binary only; the shipped connector cannot run them. The
A second run, `TestAcceptanceV2FileOutput`, runs the
destination cases against the shipped `file` output itself (16 cases passed, among them DST-01..04 and DST-08..11; SRC cases
skipped by the driver, so the suite reports `passed: false` for that run by design). DST-12 is skipped there: the `file`
output refuses no record, so there is no poison record to give it; the same contract is tested against the real output with
forced write failures (`TestTornWriteFailsClosed`, `TestFailureMidBatchStopsAtTheFirstMessage`,
`TestRealOutputFailureWritesNothing`). The suite acknowledges only after it has read 10,000 records, so the driver sets `maxPending: 20000`; the default (1024) is a
runtime bound for pipelines, which acknowledge as they write. See the pull request for the run's results.

Other tests: the real Bento `file` input and output through the connector, SIGKILL tests that show at-least-once delivery
(`kill_test.go`), property tests (`rapid`) for positions and for the ack ledger, fuzz targets for position decoding and
configuration admission, and a test that fails the build if the connector ever touches a Bento stream
(`TestNoStreamMode`).

## Development

- To install the required tools, run `make install-tools`.
- To generate code (`connector.yaml`, this README's generated sections), run `make generate`.
- `make build` builds the connector. `make test` runs all tests with the race detector. The acceptance suite takes a few
  minutes; `make test-short` skips it. Go 1.27.4 or newer is required (Bento requires it).
- Design: [docs/design-documents/20261207-bento-adapter-preview.md](docs/design-documents/20261207-bento-adapter-preview.md).
- Tier: new connector, preview. Data-path guards are marked `// guard: <name> tests=<regexp>` in the code and listed in
  `.github/guardmut-guards.txt`.
