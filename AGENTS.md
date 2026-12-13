# confluent-telemetry-signals implementation

## What this service does

Aggregate validated device telemetry into windowed metric streams (`metrics.aggregated`, one record per metric, dimension group, and period/window) — the equivalent of CloudWatch "statistic over a period."

## Design docs

The conceptual spec, architecture, feature specs, ADRs, personas, and this
service's API/event contracts all live in the docs home, not in this repo:
https://github.com/Invenco-Cloud-Systems-ICS/ics-engineering-solutions/tree/main/confluent-telemetry-signals

See https://github.com/Invenco-Cloud-Systems-ICS/ics-engineering-solutions/blob/main/confluent-telemetry-signals/capabilities/telemetry-metrics-aggregator/spec.md for the target behavior. This directory also contains the upstream validator/simulator and separately developed dashboard.

Phase 1 targets the accepted schema/key and input-policy ADRs in docs-home commit `4e37983`:
- `capabilities/telemetry-metrics-aggregator/adr/0003-aggregate-avro-output-schema-and-canonical-series-keys.md`
- `cross-cutting/adr/0007-phase-1-event-time-and-aggregation-input-policy.md`

Schemas are in `schemas/`, SQL in `archive/phase1/sql/`, Terraform in `terraform/phase1/pipeline/`. Approved schema/config and table-metadata stages deployed successfully. Live mappings and registered Avro round-trips passed. Controlled functional run `p1-a00b6d0f540e` consumed/validated all 20 records and passed five arithmetic/metric/tenant/app groups. Both processing components were stopped afterward; the cloud statement remains intact in STOPPED state. Evidence and explicit coverage gaps are in `archive/phase1/evidence/phase1-functional-poc.json`. Phase 1 acceptance remains incomplete.

Metadata/writer flags default disabled. Use the full preserve-both flag set below when planning further stages; both prototype resources now exist. Source startup is latest-offset. Cloud enum syntax is `except-key`, not `EXCEPT_KEY`; empty `MAP[]` is unsupported, so SQL uses MAP_FROM_ARRAYS over ARRAY_REMOVE-created typed empty arrays. Failed sink DDL was deleted/recreated only with explicit approval, keeping prevent_destroy unchanged. Never delete/reset topics, schemas, or statement state implicitly.

The originally deployed `aggregate-and-route-late-candidate.sql` passed EXPLAIN v4 (including the current optional `location`), deployed with approval, and FAILED its runtime proof. The local SQL has since been corrected as described below; the retained stopped proof still contains the original SQL. Run `p1late-dc0a1773c3` published/validated 48 records across all 12 input partitions; source processed-offset advances totaled 48, but neither late barriers nor aggregates appeared before timeout. Runtime status was RUNNING/scaling OK/no warnings, so root cause needs direct watermark/current-DDL diagnostics, not a claim of successful routing. Evidence is `archive/phase1/evidence/phase1-late-proof-p1late-dc0a1773c3.json`. Source schema version 3 / ID 100005 matches local Avro. Classification is upstream of global aggregation; partition-watermark equivalence remains unproven. Do not substitute age/timestamp filtering for closed-window routing.

Both `aggregate-device-app-1m` and `phase1-aggregate-with-late-proof-v1` are confirmed STOPPED, with state retained. Preserve both in plans using `--enable-statements --mappings-reviewed --start-aggregation --paused --late-proof --pause-late-proof`; omitting deployed-resource flags attempts protected deletion. Do not promote/resume test state as production. The guard permits either retained writer to run only while the other is stopped.

Follow-up SHOW CREATE `phase1-inspect-source-v2` confirmed the intended watermark/startup. Bounded SELECT `phase1-inspect-watermarks-v1` used the remaining 32 records, all validated and recovered read-only from Kafka. Its evidence capture was interrupted by a cleanup HTTP 400; runtime watermark values were not preserved, so the result is inconclusive, not proof of NULL watermarks. The query was manually confirmed STOPPED. Direct PUT stop requires metadata.resource_version plus required spec.statement fields; the helper now preserves evidence on cleanup failure and has a regression test. Evidence: `archive/phase1/evidence/phase1-watermark-diagnostic-p1wm-dc0a1773c3.json`.

All local test validators have exited. The 80-record late experiment budget is EXHAUSTED (48 + 32); do not invoke publishing tools again without renewed approval. The subsequent user request authorized retained-data diagnostics only: EXPLAIN v6 and targeted named EXPLAIN/SELECT/SHOW diagnostics ran with no new Kafka publications, sink writes, table changes, or schema changes. All are COMPLETED or STOPPED. Phase 1 remains blocked on actual late-routing behavior, then recovery/load/remaining acceptance tests.

Retained-data evidence is `archive/phase1/evidence/phase1-retained-diagnostics.json`. Both Kafka isolation modes read all 80 records. Bounded per-query OPTIONS hints recovered all 80 through Flink without changing persisted latest-offset startup. Source-side classification observed 75 UNKNOWN, 4 OPEN and 1 CLOSED in that replay; the standalone late filter returned one closed event. Watermark timing/operator placement means these counts do not reconstruct the failed live run or prove source/global equivalence. The dynamic full-envelope replay returned no rows; the original shared-source zero-output cause is still unproven. Future live tests must establish watermark/window readiness, not assume all initial barriers are late.

A deterministic envelope projection exposed real corruption: TIMESTAMPDIFF(MILLISECOND, epoch, ts_device) returned 1761570272 instead of 1797057900001, and lateness 120000 instead of 120002. Local SQL now uses EXTRACT(EPOCH ...) * CAST(1000 AS BIGINT) plus MOD(EXTRACT(MILLISECOND ...), 1000), and BIGINT epoch subtraction for lateness. Constant probes cover epoch zero and .001/.999; a corrected retained-record projection passed full original_event equality (including location), key, exact epoch/lateness and metadata checks. The corrected full candidate passed EXPLAIN, and offline verification passes 111 Python tests plus 8 Terraform mock tests. This correction is NOT deployed. Updating the existing proof's immutable SQL would trigger protected replacement: preserve its state and request a reviewed new-statement deployment; never bypass prevent_destroy.

Flink REST VARBINARY result cells render as x'hex' strings, not Base64. Decode them with bytes.fromhex(value[2:-1]). SQL preview diagnostics are read-only evidence, not a substitute for live Kafka sink acceptance.

Python Kafka clients now set distinct role-specific client.id values: telemetry-simulator-producer; telemetry-validator-consumer / telemetry-validator-producer; telemetry-test-producer / telemetry-test-output-reader; telemetry-late-proof-producer / telemetry-late-proof-output-reader / telemetry-late-proof-offset-observer. Preserve these distinctions: the default shared rdkafka identity grouped unrelated test producers/readers into one custom-app node and made lineage appear cyclic. Consumer groups, offsets, topics and serialization are unchanged. IDs take effect on the next client startup; existing historical rdkafka nodes are not renamed. This local-only update published no records or restarted clients. Offline verification passes 116 Python tests and 8 Terraform mock tests.

Dashboard readers now use telemetry-dashboard-snapshot-reader and telemetry-dashboard-tail-reader instead of default rdkafka. Dashboard tests pass (8). The user-approved dashboard-only restart preserved port 8599, DASH_TAIL_OFFSET=earliest and DASH_REFRESH_SECONDS=10. Health returned ok; Kafka Admin verified both new per-process groups STABLE with the expected client IDs, one member each (PID 134203 at verification). No records were produced, no Flink writers resumed, and both writers were verified STOPPED. Dashboard can reread retained data because its existing earliest setting is preserved. Future restarts must verify the current process/port rather than reuse this historical PID.

A separately approved 20-record lineage run `p1-01286e290deb` passed: 20 validated, zero late/DLQ/dropped, five arithmetic/isolation/Avro groups verified. Both writers are again confirmed STOPPED; the validator exited normally after 20. Evidence: `archive/phase1/evidence/phase1-lineage-p1-01286e290deb.json`. This additional 20-record budget is fully consumed; do not republish without approval. At that stage, offline checks passed 114 Python and 8 Terraform mock tests.

The subsequent separately approved named-client run `p1-7bf4aa6cc924` also passed: 20 consumed/validated, zero late/DLQ/dropped, five aggregate groups verified. Evidence: `archive/phase1/evidence/phase1-lineage-p1-7bf4aa6cc924.json`. Base was confirmed STOPPED at server updated_at 2026-12-12T08:48:22Z; the late proof remained untouched and STOPPED, and the validator exited. That additional 20-record budget is fully consumed; new publications still require approval. Console lineage rendering has not been independently verified.

Acceptance fixture preparation now records validator_group_id = telemetry-ingest-validator-lineage-<run_id> and prints the matching --group-id argument; use it for future isolated lineage tests rather than renaming/resetting historical groups. Approved run `p1-d21a28b656d7` used `telemetry-ingest-validator-lineage-p1-d21a28b656d7`, validated all 20 with no rejected/dropped records and verified five aggregate groups. Both writers are confirmed STOPPED (base server updated_at 2026-12-12T09:05:03Z), validator exited, and that run's 20-record budget is consumed. Evidence: `archive/phase1/evidence/phase1-lineage-p1-d21a28b656d7.json`. Offline checks remain 116 Python and 8 Terraform mock tests.

Approved post-dashboard-naming run `p1-f94e8dfdac1d` passed: 20 consumed/validated, zero late/DLQ/dropped, five aggregate groups verified. Producer PID initialization retry recovered without manual replay. Both writers confirmed STOPPED (base updated_at 2026-12-12T09:17:57Z); validator exited; dashboard remains healthy/running on 8599. Evidence: `archive/phase1/evidence/phase1-lineage-p1-f94e8dfdac1d.json`. Its 20-record budget is consumed. User's new lineage screenshot identifies the dashboard tail consumer reading raw/validated/aggregated/late/DLQ and confirms the dashboard explanation for previously unnamed reads.

For an explicitly approved existing-base pause/resume while the corrected proof SQL remains undeployed, `scripts/phase1_plan.py --base-writer-only` adds the narrow aggregate resource target. It requires the full retained-writer flags above with late proof paused; omit `--paused` only to resume the base. Verify the actual remote proof is STOPPED before using this exception, review the plan to ensure only base stopped changes, and check both remote statuses afterward. This is not a full-stack convergence plan and does not deploy the corrected proof SQL or bypass prevent_destroy.

The POC uses an explicit trusted simulator registry approved by the user. Export it with `telemetry-load-simulator/.venv/bin/python -m telemetry_sim.cli --scenario telemetry-load-simulator/scenarios/phase1.yaml --export-device-registry fixtures/phase1-device-registry.json`. Start the validator with `--device-registry fixtures/phase1-device-registry.json`. Registry version 1 contains a `devices` array with nonblank `tenant_id`, `device_id`, `site_id`, `device_type`, and `site_tag`; identities are tenant/device pairs. Unknown pairs route to DLQ with `DEVICE_METADATA_MISSING`; known metadata overrides submitted enrichment fields. Apps are never invented by the registry.

Prepare a separate arithmetic/isolation fixture using `scripts/phase1_acceptance.py --prepare-registry PATH`, start the validator using that registry, then run `scripts/phase1_acceptance.py --execute --registry PATH`. This writes 20 records to `telemetry.raw` and requires the aggregation writer. For controlled live tests, use a fresh validator group with `--offset-reset latest` and wait for its resolved-position readiness message before producing, so retained raw backlog is not reclassified. Pause/resume plans must retain both prototype resources using the full flag set above; apply only approved plans, without deleting either statement. The arithmetic test passed live but does not test late routing, recovery, or load. Use `--max-events 20 --idle-timeout-seconds 180` for its bounded validator; readiness accepts valid positions or partition EOF notifications (empty partitions otherwise have no application position). This directory has no Git repository; do not initialize or publish one implicitly.

Schema Registry and Flink REST authentication work with the scoped credentials in ignored `credentials.env`; expired interactive CLI login does not block that path. Load credentials without printing them. `scripts/phase1_plan.py` maps these plus existing core-state IDs into Terraform variables, removing ambient provider variables to avoid partial-credential conflicts. It only plans, never applies. Saved `*.tfplan` files contain sensitive values and must stay ignored/private.

## Phase 2 — implementation and deployment in progress

Phase 2 follows docs-home contract/draft commit `c6217c9`, with implementation
in `schemas`, `sql`, `terraform/phase2/pipeline`, and
`scripts/phase2_*.py`. This directory is still not a Git repository. Do not
initialize/publish one implicitly or mark the phase complete from local tests.
The QA checklist remains in the docs home.

The solution owner explicitly approved a POC-only exception to the current
org topic naming standard for `metrics.aggregated.scalar` and
`alerts.evaluation-rejections`. The approved first stage created those two
topics, eight Avro subjects, and eight BACKWARD compatibility configurations
in `env-61o2gj`; existing alert topics were verified empty first. Existing Phase 1
writers remain STOPPED and must not be resumed by Phase 2 tooling.

Only avg is selected by the new scalar writer. It reads validated raw samples,
computes their one-minute average once, and emits tenant-scoped scalar records;
it does not average prior aggregates or change the retained Phase 1 writer.
The validator now applies percent/app/dimension policy to `disk_space_used`
as well as legacy Phase 1 names. `scenarios/phase2.yaml` uses the canonical name.
The initial fixed scope is tenant `t-1`, app `pos-service`.

The scalar hop proposes a 30-second event-time watermark on `window_end` and
one-second event-time duplicate-finalization buckets before LAG. This adds a
watermark-driven finalization boundary, not consecutive-breach semantics or a
wall-clock completion guarantee. Conflicting/invalid finalized groups go to
`alerts.evaluation-rejections`. Beyond-watermark behavior, managed restart,
cold replay, raw-to-scalar behavior, and load still require live proof.

Discovery evidence is `tests/evidence/phase2-discovery.json`: real table mappings
and scalar INSERT EXPLAIN passed. The initial rejection format ALTER failed:
its key fields are auto-merged with value fields, unlike the other three tables.
The BACKWARD-compatible value v2 puts `metric_name`, `device_id` first; use merged
columns and `value.fields-include=all`, not `key_` aliases. A regression test covers
this. The original failure is preserved in `phase2-metadata-blocker.json`; the
approved corrected schema mapping is in `phase2-rejection-schema-v2.json`.
Retirement of only failed `phase2-rejections-format-v1` was explicitly approved;
keep prevent_destroy intact and use corrected format statement v2. Do not reuse
failed immutable SQL or delete topics/schema history to recover.

`phase2_plan.py` plans only and refuses destructive/replacement actions. Save
plans privately; they contain credentials. Preserve all metadata/writer flags
once resources exist. `--prepare-source` targets format/watermark prerequisites
before EXPLAIN; `--rejection-schema-only` is the narrow schema-order correction,
not general permission to change other subjects. Live SQL diagnostics use scoped
Flink REST credentials, not the expired interactive CLI session.

Live compilation found two more dialect/runtime constraints: LAG must not have an
explicit ROWS/RANGE frame, and joining the static VALUES rules materializes event
time, making the event path updating. Scalar CASE rules preserve the time attribute;
all three v3 inline INSERT paths passed live EXPLAIN, including the append-only event
sink. `phase2-compiled-sql-proof.json` compares Terraform SQL byte-for-byte against
the completed remote EXPLAIN statements, not merely another local rendering.

Creating the input view completed before it was catalog-visible. A later fully
qualified SHOW CREATE VIEW succeeded (`phase2-view-visibility.json`). The dependent
view v1 failed during that propagation gap; v2 then failed with a Confluent internal
error despite inline EXPLAIN passing. Failure/visibility evidence is retained.
The owner approved retiring only those failed DDL records and switching writers to
compile-time inlining of the shared SQL definitions. No persistent evaluator view
is deployed; the valid input view is retained. Remaining resources retain
prevent_destroy. Use `--input-view-ready` only after catalog proof and
`--inline-queries-reviewed` after matching the compiled SQL to live EXPLAIN. Do not
reuse the retired evaluation-view deployment path or assume CREATE completion means
catalog readiness. The real-view diagnostic scripts are retained for reproducing
the original issue and must not be run without their own approval.

`phase2_acceptance.py --prepare-fixture PATH` writes a local fixture and publishes
nothing. Its first direct-scalar fixture needs a separately approved budget of
51 records (39 cases plus 12 progress records), not an old Phase 1 publication
budget. Execution requires exact `--budget`, fresh evidence path, and a single-use
fixture marker; no automatic re-publication is authorized. For this fixture the
required result is seven latest state keys, 19 transition events, and three rejected
windows. There are 25 reference state versions, but compacted/upsert intermediates
may be coalesced; validate the latest state rather than requiring a state history.
Evidence retains decoded keys/values and processing clocks. Its declared exclusions
must remain visible. Do not claim raw-to-scalar, lifecycle, late behavior, or full
Phase 2 acceptance from that first scalar-to-alert test.

`bash scripts/verify_phase2.sh` runs Phase 1 regression suites plus Phase 2 Python,
ruff, Terraform validation, and Terraform mock safety tests without cloud access.
It uses the existing validator virtualenv; ruff 0.8.6 is installed there under its
already-declared dev dependency range. Live EXPLAIN and Kafka output evidence are
separate from these offline checks.

The first writer-creation attempt failed its instantaneous readiness guard before
constructing a producer; the offset audit confirms zero publications. Preserve
`phase2-preflight-zero-publication.json` and that attempt's marker. Readiness now
requires two consecutive phase/desired-stop checks, fails on terminal states or
PENDING beyond 60 seconds, and records its history. Publication markers are created
only immediately before sending, not before readiness/metadata checks.

Approved scalar run `p2-51dbd999f56d` PASSED: all 51 inputs acknowledged, seven latest
state keys, 19 events and three rejections matched the reference model. Only seven
state versions were delivered, confirming why coalesced intermediates must not be
required. Evidence: `tests/evidence/phase2-scalar-acceptance-v2.json`. Cleanup evidence
`phase2-smoke-pause-v2.json` confirms all four Phase 2 writers STOPPED, retaining
checkpoints/resources. Its 51-record publication budget is CONSUMED. No re-publication
without fresh approval. Raw-to-scalar, late behavior, managed restart, cold rebuild,
and other declared exclusions remain unproven; Phase 2 is not fully accepted.

The subsequent approved raw-to-alert run `p2raw-09b8cf5cf2f3` PASSED: 45
consumed/validated, three case scalars, three ALARM states and three
INSUFFICIENT_DATA→ALARM transitions matched the model exactly, zero
duplicates/unexpected. Evidence: `tests/evidence/phase2-raw-acceptance-v3.json`;
post-run pause `phase2-raw-pause-v3.json`. Earlier raw runs failed on test
protocol (early abort on a duplicate-tolerant assertion plus writers paused
inside the 60s idle-release window), not a pipeline defect. Its 45-record
budget is CONSUMED.

## Phase 3 — device.state (implemented, POC-verified)

The validator gained an opt-in `--device-state` flag: every validated record
also publishes a compacted latest-readings record to `device.state` (Avro key
`device_id`+`metric_name`, value per `schemas/`). Schema subjects
`device.state-key`/`device.state-value` (BACKWARD) live in
`terraform/phase0/pipeline`. The flag is off by default so existing acceptance
runs are unchanged. Approved 4-record proof `p3ds-19e1d9cf0280` PASSED:
4/4 validated, three snapshot keys present, cpu superseded (seq 4 wins).
Evidence: `tests/evidence/phase3-device-state-proof-v2.json`; harness:
`scripts/phase3_device_state_proof.py` (rerunnable via `--execute --evidence`
with explicit approval; each run publishes 4 records). Compaction behavior,
tombstones, and out-of-order `seq` handling remain unproven.

`connectivity-monitor/` — device-connectivity-monitor per ADR-0001 (Python
periodic scan, not Flink). `ContactTable` folds `device.state` into
{device_id: last_contact/metric_count/tenant_id}; a bounded tick evaluates a
CONNECTED↔SILENT state machine against `--silence-threshold-ms`, emits
`device.connectivity` (state, on change only; first-sight CONNECTED writes a
baseline record without an event) + `device.connectivity.events` transitions
with deterministic `connectivity|device|from->to|last_contact|threshold`
event_ids. Restart dedupe loads prior `device.connectivity` — a rerun over an
unchanged condition emits nothing. `--timestamp-field` selects the
authoritative timestamp (default `ingested_at`; `ts_device` supported — spec
open question). 10 offline tests pass.

`schemas/device.connectivity*` + `terraform/phase3/pipeline` —
`device.connectivity` (6p, compact), `device.connectivity.events` (6p,
delete 30d), 4 subjects BACKWARD, prevent_destroy. Applied: 10 resources.

Live proof `tests/evidence/phase3-connectivity-proof-v1.json`: 3 ticks —
dev-00000 + p2raw-09b8cf5cf2f3-case both went CONNECTED→SILENT, a fresh
dev-00000 reading produced SILENT→CONNECTED, and the no-change rerun emitted
zero records (restart dedupe). Gaps: flap/hysteresis budget, continuous tail
mode, decommission tombstones, per-device thresholds; the
`device.connectivity.events` value shape is implementation-defined (docs mark
the events contract pending).

Phase 4 adds two capabilities — `runbook-load-simulator` (local Docker
Compose: PostgreSQL fixture + simulator app + Kafka Connect/Debezium) and
`runbook-ingestion` (Confluent Cloud: landing topic, materializer, normalized
`runbooks`, quarantine).

Implemented here:
- `runbook-materializer/` — Python service consuming `runbooks.cdc` Debezium
  envelopes into normalized `runbooks` upserts/tombstones + `runbooks.quarantine`.
  Predicate validation enforces the runbooks contract's v1 language; per-key
  source positions dedupe stale replays in-memory (upserts are idempotent
  anyway). 23 offline tests pass. CLI: `python -m runbook_materializer.cli`
  (`--group-id`, `--offset-reset`, `--max-events`, `--idle-timeout-seconds`).
- `runbook-simulator/` — simulator app (`runbook_sim`, SQL-only, psycopg +
  scenario YAML, committed-ops + expected-state manifests; 14 offline tests),
  `deploy/docker-compose.yml` (postgres 16.4-alpine, debezium/connect
  2.7.3.Final, python 3.12-slim; source-only and cdc profiles; DB bound to
  127.0.0.1:55432, Connect REST to 127.0.0.1:58083), `deploy/postgres/init/
  00-runbooks.sql` (DDL + `runbook_replicator` role + `runbooks_pub`
  publication), `deploy/connector/runbooks-connector.json` (pgoutput,
  ByLogicalTableRouter to `runbooks.cdc`, no unwrap, tombstones on delete,
  auto-register off).
- `schemas/` — `runbooks.cdc-key/value` (Debezium envelope shape),
  `runbooks-key/value` (normalized contract), `runbooks.quarantine-key/value`.
- `terraform/phase4/pipeline` — 7 topics (`runbooks.cdc` 6p/30d, `runbooks`
  6p/compact, `runbooks.quarantine` 6p/30d, `runbooks.connect.configs` 1p,
  `runbooks.connect.offsets` 25p, `runbooks.connect.status` 6p,
  `runbooks.cdc.schema-history` 1p) + 6 subjects, all BACKWARD. Applied: 19
  resources created. Physical names need the same MSG-001 exception Phase 2 got.

Live proof `p4rb-e76ee4246455` PASSED (11-record landing fixture published
directly to `runbooks.cdc`, standing in for Debezium): 7 upserts (5 seed `r`
+ `c` + `u`), 1 sibling-preserving tombstone (`cpu-recurring`), 1 quarantined
(`rogue`, UNSUPPORTED_OP), 2 ignored (landing tombstone passthrough + stale-
position replay). Evidence: `tests/evidence/phase4-proof-v1.json`; harness:
`scripts/phase4_proof.py`. Its 11-record budget is CONSUMED.

Real-CDC proof PASSED (`tests/evidence/phase4-proof-v2-real-cdc.json`).
Docker Desktop 29.4.3 runs via WSL `docker.exe`; compose files must be copied
to a Windows-side path (`C:\Users\diego\runbook-sim-deploy`) and `.env` written
via cmd.exe (WSL-written files have ACLs Docker Desktop can't read). The stack
uses `confluentinc/cp-kafka-connect` + `debezium-connector-postgres:2.7.3.Final`
plugin — `debezium/connect` lacks Confluent AvroConverter. Connect REST is only
reachable from Windows localhost (drive it via PowerShell), not WSL.

Setup corrections applied: ByLogicalTableRouter `key.field.*` props removed
(runbook_id is already the PK key); `runbooks.cdc-value` schema replaced with
the exact Debezium 2.7 envelope as subject v2 (runbooks.cdc namespace,
io.debezium.data.Json fields, ts_us/ts_ns, nullable lsn, aliases for BACKWARD);
heartbeat disabled (no `__debezium-heartbeat.runbooks` provisioned).

The connector reached RUNNING and streamed real `r`/`c`/`u`/`d` records plus a
Kafka tombstone from the v1 seed + scenario mutations (insert disk-capacity,
update memory-pressure, delete cpu-recurring). The materializer consumed the
full topic from earliest: 20 consumed, 9 upserts, 1 tombstone, 9 ignored,
1 quarantined, 0 errors. Latest `runbooks` state has all 5 surviving runbooks
with the real-CDC values winning (memory-pressure condition gte 92) and
cpu-recurring tombstoned. First scenario execution required manual recovery
after a partial commit before the simulator hit a missing-YAML crash (fixed).

Remaining gaps: ordinary connector restart continuity, slot/publication
lifecycle, retained-WAL limits, replay convergence, broader recovery behavior,
and any production source mapping.

Design docs (docs home):
- `capabilities/runbook-load-simulator/spec.md`, `database/schema.md` (fixture
  DDL: `runbook_simulator` / `runbook_source.runbooks`, PK `runbook_id`),
  `contracts/debezium-connect.md` (connector properties to pin),
  `seeds/v1-runbooks-seed.json` (committed five-row seed manifest),
  `adr/0001` (Compose runtime), `adr/0002` (explicit deterministic seeding)
- `capabilities/runbook-ingestion/spec.md`, `contracts/runbooks-cdc-landing.md`
  (native Debezium envelope), `contracts/runbooks-quarantine.md`,
  `adr/0001` (Debezium CDC), `adr/0002` (local Connect for Phase 4; managed CDC
  Source V2 deferred to production), `adr/0003` (reviewed Terraform/CI
  registration of landing subjects; converter `auto.register.schemas=false`)
- `capabilities/device-diagnosis-agent/contracts/runbooks.md` (normalized
  consumer contract — owned there, not here)

Hard rules already decided by the docs:
- Seeding is an explicit reviewed operation, never startup side-effects or
  unconditional upserts; re-running an unchanged seed must write zero rows.
- The simulator app writes SQL only — it must never produce Kafka records.
  The Connect service is the only publisher and preserves the native Debezium
  envelope (no unwrap); landing key is `runbook_id`, tombstones on delete.
- No public exposure of PostgreSQL; only outbound connections to Confluent
  Cloud. Slot/offset identity persists across restarts; resets, truncates and
  volume recreation require separately approved operations.
- Landing and normalized subjects register through Terraform/CI; converters
  never auto-register. Physical topic names need MSG-001 review — the logical
  names `runbooks.cdc`, `runbooks`, `runbooks.quarantine` are placeholders.
- Local and managed connectors are alternatives, never chained; a managed
  Source V2 requires a reachable database and its own approval.

## Phase 5 — device-diagnosis-agent (implemented, real-inference POC-verified)

`diagnosis-agent/` — Python consumer implementing the advisory diagnosis
pipeline per the Phase 5 spec (external consumer runtime, the spec's fallback
for stateful matching):
- `matcher.py` — deterministic predicate language v1: three ANDed groups,
  TRUE/FALSE/UNKNOWN per predicate, UNKNOWN for missing/stale/future/
  unit-mismatched evidence; strict `{"all":[...]}` validation, no OR/coercion.
- `agent.py` — `RunbookIndex` (rule_id → runbook_ids secondary index,
  sibling-preserving tombstones, rule reassignment), frozen evidence bundle,
  one diagnosis per trigger; `diagnosis_id` is uuid5(trigger event_id) —
  deterministic dedupe identity across retries. Actions/links flattened in
  runbook-ID order with first-occurrence dedup.
- `model.py`/`flink_model.py` — pluggable, preference per ADR-0001: Confluent
  **Managed Model Inference** when FLINK_API_KEY is set (provider='confluent',
  `anthropic.claude-sonnet-4-6`, no provider key needed — CREATE MODEL +
  bounded ML_PREDICT statements via Flink REST); Anthropic messages API when
  `ANTHROPIC_API_KEY` is set; else deterministic stub marked
  `model_version="stub-local"`. Malformed model output lands in `raw_output`.
  Managed inference works from this consumer: `CREATE MODEL` once +
  a bounded `ML_PREDICT` statement per trigger submitted via Flink REST
  (Bedrock-hosted Claude on the AWS us-east-1 pool, ~20s per call);
  `ANTHROPIC_API_KEY` is BYOK fallback only.
- `stream.py`/`cli.py` — snapshot loaders for runbooks, device.state,
  alerts.state, alerts.events (Avro timestamp-millis → epoch ms), plus
  `metrics.aggregated` history per device; `--event-id` replay or `--follow`
  tail; `--dry-run` prints without producing.
- 33 offline tests pass.

`schemas/` + `terraform/phase5/pipeline` — `diagnostics.events` (6p,
delete, 30d) and `diagnostics.device` (6p, compact) topics + 4 Avro subjects,
BACKWARD, prevent_destroy. Applied: 10 resources.

Live proof `tests/evidence/phase5-diagnosis-proof-v1.json`: real
`INSUFFICIENT_DATA → ALARM` trigger produced `diag-92537993f5475889a7039183`
on both topics; evidence bundle carried 3 sibling alarm snapshots + 3 history
events. `model_version=stub-local` — NO real inference happened (no provider
key in env; Confluent Flink AI is BYOK too — but Managed Model Inference on
the us-east-1 AWS pool needs NO key: `AI_COMPLETE` on `system.anthropic.*`,
callable from a Flink statement only).

Live matched proof `tests/evidence/phase5-diagnosis-proof-v2-matched.json`:
after docs-home commit `66934f9` aligned seed rule_ids to `t-1-*`, the updated
seed was applied to local Postgres (ON CONFLICT upsert, `cpu-recurring`
resurrected), Debezium streamed 4 `u` + 1 `c`, the materializer updated
`runbooks` (note: its `--idle-timeout-seconds` exit is unreliable — outputs
were correct but the process needed a kill). Two `device.state` readings
(ambient_temp 42.5 celsius, memory 92 percent, ts_device within 5min of
trigger T) were published for `p2raw-09b8cf5cf2f3-case`; the cpu ALARM trigger
then matched `['cpu-memory','cpu-thermal']` TRUE with `cpu-recurring` FALSE —
full deterministic multi-match path live, actions/links flattened per
contract. Real inference verified on the same trigger via the managed model
(`model_version=anthropic.claude-sonnet-4-6(confluent-managed)`, high
confidence, evidence cited across vitals/alarms/runbooks). Remaining:
`--follow`, multi-tenant isolation, per-trigger cost/latency bounds.

Full E2E proof `tests/evidence/phase5-diagnosis-proof-v3-e2e.json`: fresh
45-record raw run `p2raw-b9007d19d1e2` (3 scalar aggregates, 3
INSUFFICIENT_DATA→ALARM transitions), `disk-capacity` rule_id aligned to
`t-1-disk_space_used-avg-greater-95-1-min` via Postgres→Debezium→
materializer, 3 device.state readings published for the case device
(ts_device = T-30s). Disk ALARM trigger → `diag-60970dd5c9bf5a29bbec14fe`,
matched `['disk-capacity']`, managed-model high-confidence diagnosis citing
the 96% breach, all three sibling ALARMs, and 43C ambient; verified on both
diagnostics topics. Complete chain raw→scalar→alerts→runbook-CDC→managed
inference→diagnostics proven live.

## Phase 5/7 — alerts.recent (implemented, POC-verified)

`alerts-recent/` — Python projector maintaining the evaluator's ADR-0007
serving projection: replays `alerts.events`, folds each transition into a
per-device deque(100) ordered by `evaluated_at` (newest-first; late events
insert at sorted position; duplicate event_ids ignored), upserts
`alerts.recent` (compact, keyed `device_id`). 7 offline tests.

The ADR's "small Flink statement" is NOT expressible: `phase2-recent-v1`
FAILED (COLLECT → MULTISET vs contracted `ARRAY<ROW>`); `phase2-recent-v2`
FAILED (no multiset→array cast). Both orphans removed from TF state.
`phase2-recent-format-v1` (ALTER key/value avro-registry) remains deployed
and required.

Deployed: `alerts.recent` (phase0 topics, 6p compact) + 2 subjects
BACKWARD (phase2 schemas.tf). Live proof
`tests/evidence/phase2-alerts-recent-proof-v1.json`: 90 events → 67
devices, 67 upserts, verified newest-first ordering and item projection.

## Phase 6 — pagerduty-connector (implemented, stub-verified POC)

`pagerduty-connector/` — Python consumer of `alerts.events` delivering
transitions to the PagerDuty Events API v2 per spec + ADR-0001 (Python
consumer over managed sink; the dedicated PD sink is EOL and HTTP Sink V2
cannot express trigger/resolve mapping or per-target dedupe):
- `client.py` — `POST /v2/enqueue`; `to_state` → `trigger`/`resolve`,
  `event_id` as `dedup_key` (resolve closes the incident trigger opened);
  bounded exponential backoff, retryable 408/409/429/5xx, permanent 4xx
  stops immediately; `build_payload` reads `device_id` from
  `dimensions.device_id` (no top-level field in the value schema).
- `dedupe.py` — sqlite durable `(event_id,target,action)` store; restart
  reconciliation verified (replay → deduplicated, zero repeat API calls).
- `consumer.py` — per-target fan-out over `notify[]`; unconfigured targets
  and `notify=[]` skipped observably; `failure_record` →
  `alerts.delivery-failures`.
- `stub.py` — local Events API v2 stub (202 + dedup_key echo;
  `--fail-code`/`--timeout-s` fault injection) per spec test strategy.
- `cli.py`/`stream.py` — bounded earliest consume, manual commits,
  `enable.auto.commit=False`; values deserialized via AvroDeserializer +
  SerializationContext (`m.value()` returns raw bytes — no auto-deser).
- 13 offline tests pass.

`schemas/` + `terraform/phase6/pipeline` — `alerts.delivery-failures`
(6p, delete, 30d) + 2 subjects, BACKWARD, prevent_destroy. Applied: 5
resources.

Live proof `tests/evidence/phase6-pagerduty-proof-v1.json`: 88 real events
(notify=[]) all skipped; 2 approved synthetic test events (dev-p6test,
notify=[pd-poc]) delivered as trigger+resolve against the stub; replay
deduplicated with no repeat calls; 500-injected stub failed both after 3
bounded attempts and produced 2 `alerts.delivery-failures` records with
error context. Gaps: no real PD account (first real-service run is a
pre-production gate), cooldown/storm policy, dedupe replay horizon,
continuous tail mode.

## Phase 7 — state-serving-lightning-tables (deployed, verified POC)

All five RTCE topics created via `confluent rtce rtce-topic create` and
confirmed `Phase=ACTIVE` (env-61o2gj, lkc-w7p5yxm, aws/us-east-1):
`runbooks`, `device.state`, `device.connectivity`, `alerts.state`,
`alerts.recent`. `alerts.events` intentionally unserved — history reads
are materialized through `alerts.recent` per the serving spec.

Provisioning was first done through the CLI (interactive `confluent
login` — cloud-level auth is NOT covered by the scoped Kafka/SR/Flink
keys). The five topics have since been imported into
`terraform/phase7/pipeline` (`confluent_rtce_topic`, provider 2.96,
prevent_destroy) — plan is a clean no-op, Terraform is source of truth.
Cloud-level auth: a `cloud`-scoped API key minted via `confluent api-key
create --resource cloud`, stored in `credentials.env` as
`TF_VAR_confluent_cloud_api_key`/`_secret`. NOTE: `cloud` must be
`"AWS"` (uppercase — the API normalizes it; lowercase forces
replacement). Terraform runs must use a scrubbed env (ambient
SCHEMA_REGISTRY_/KAFKA_/FLINK_/CONFLUENT_ENVIRONMENT_ID vars partially
populate the provider block and fail validation). Import ID format:
`<env>/<cluster>/<topic_name>`.

Query surface verified live — `confluent lightning query --sql
'SELECT * FROM `<topic>` LIMIT n' --environment env-61o2gj --cluster
lkc-w7p5yxm -o json` returns typed records for all five tables (dots in
table names need backtick-quoting). Verified: runbook rows with typed
action/link arrays, device.state metric rows, connectivity
CONNECTED/SILENT rows, alerts.state rows with nested dimensions object,
alerts.recent per-device bounded newest-first events array. Evidence:
`tests/evidence/phase7-lightning-tables-v1.json`.

Remaining gaps per spec: only POC topics enabled (no per-tenant scoping
decision), MCP tool surface is the Phase 8 capability, statement
controller remains last (Phase 10).

## Dashboard LT read path (ADR-0008 implemented)

`telemetry-dashboard/telemetry_dashboard/lt_client.py` — cloud API key
→ `POST confluent.cloud/api/access_tokens` → cached dataplane JWT;
queries via `POST sql.us-east-1.aws.confluent.cloud/query/v1` with
`{query, catalog_name=<env>, database_name=<cluster>}`. Cloud creds read
from `CONFLUENT_CLOUD_API_KEY`/`_SECRET` or the `TF_VAR_` names in
credentials.env; absent creds → `get_lt()` returns None and every LT
widget falls back to the Kafka snapshot path.

LT surface constraints discovered live: NO GROUP BY/aggregates (counts
are computed client-side over the compacted set); MAP columns arrive as
lists of [k,v] pairs; ARRAY<ROW> columns arrive as positional lists;
`alerts.state` rows have `key_device_id`/`dimensions.device_id`, no
top-level `device_id`. Table names need backtick quoting.

Migrated: `devices seen` KPI (fleet cardinality, labeled vs tail),
fleet tab (`device.state` + `device.connectivity`), alerts tab
(`alerts.state` + per-device `alerts.recent` picker). Kept on Kafka:
all tails, `alerts.events` feed, ingest-lane widgets (unserved topics).
14 tests pass; live-verified against the deployed tables.

## Build and test
- `bash scripts/verify_phase1.sh` runs the offline suites, Terraform validation, and mocked Terraform safety plans. It does not contact Confluent Cloud. Terraform mock tests require Terraform 1.7+.
- terraform -chdir=terraform/phase1/pipeline validate
- (cd telemetry-ingest-validator && .venv/bin/python -m pytest -q tests) && (cd telemetry-load-simulator && .venv/bin/python -m pytest -q tests) && telemetry-ingest-validator/.venv/bin/python -m pytest -q tests/phase1
- terraform -chdir=terraform/phase1/pipeline fmt -check

## ICS Standards

All ICS engineering standards apply. See `/home/diegol/invenco/ics-engineering-standards/standards/registry.md` and `standards/constitution.md` in that checkout.

## Phase 8 — device-diagnosis-agent Flink deployment (deployed, e2e-verified)

Diagnosis inference runs as two continuous Flink statements plus one-shot
DDL executors, all live-verified on env-61o2gj (2026-12-13):

- `diagnosis_rtce` connection (mcp_server, streamable_http) to the RTCE MCP
  endpoint — requires a **global-scope** API key (cloud keys 404); key id
  `WVW4KJ...` stored in credentials.env as RTCE_CONNECTION_API_KEY.
- `diagnosis_llm` model — anthropic.claude-sonnet-4-6 via provider
  'confluent', `mcp.connection` bound, system prompt emits seven-key JSON
  (probable_cause, confidence, evidence, recommended_action,
  matched_runbook_ids, runbook_actions, document_links),
  `max_tokens=4096` (transcript + answer exceeds 1024).
- `diagnosis-pipeline` (RUNNING) — builds the {trigger,tenant_id} prompt
  per alerts.events row, calls ML_PREDICT via LATERAL TABLE (ML_PREDICT
  is a table function; bare SELECT fails "async calls"), extracts the
  ```json-fenced answer from the tool-call transcript via REGEXP_EXTRACT,
  parses into the 18-col merged key+value diagnostics.events schema.
- `diagnosis-device-dedupe` — ROW_NUMBER latest-per-device into compacted
  diagnostics.device (13-col schema); retracting changelog accepted.

CC dialect findings (live-verified): `tenant_id` needed alerts.events-value
schema v2 + writer redeploy as phase2-events-v2 (v1 STOPPED, retained);
empty ARRAY[] rejected — use ARRAY_REMOVE(CAST(ARRAY[''] AS
ARRAY<STRING>),''); JSON_QUERY 'lax $...' RETURNING ARRAY<STRING> works;
diagnosis_id = 'diag-'||event_id (deterministic, replay-safe).

E2E verified: live breach scenario produced MCP-fetched diagnoses citing
real served-table evidence and verbatim runbook actions/links in
diagnostics.events + compacted device rows.

Resources were created via Flink REST during bring-up, then adopted:
terraform/phase8/pipeline declares the connection/model/pipeline/dedupe
statements + diagnosis-rtce SA and global API key; import blocks adopt
the two running statements (import id = statement NAME only — provider
prefixes env/pool). Canonical SQL copies live in sql/. Plan via
`python3 scripts/phase8_plan.py` (plan-only; refuses deletes). Live
statement text is stored without trailing `;` — files are normalized via
trimsuffix(trimspace(...)) to avoid force-replacement. The connection's
embedded key is still the manually issued global key; swap to the
Terraform SA key after LT-scoped RBAC is confirmed. The alerts.recent
projector runs locally with `--follow` (per-event upserts), not a
deployed service. Many ad-hoc check/explain statements remain on the env.
