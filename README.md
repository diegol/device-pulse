# DevicePulse — CloudWatch for IoT

**Configurable metrics, alerts and agentic diagnosis for IoT fleets — agent + MCP + Lightning Tables on Confluent Cloud.**

## The problem

We manage ~400K+ IoT devices running multiple applications, generating ~20K+
telemetry data points per day. With this many devices we need a
time-effective, reliable, cost-effective way to triage and solve device
issues — which requires:

- **Configurable metrics**: dynamic, easy to configure and scalable:
  different window sizes, different statistics (min/max/avg/sum/count) and
  anomaly detection, aggregated by device, tag and tenant
- **Configurable alerts**: dynamic, easy to configure and scalable:
  threshold conditions per metric and dimension group, state-transition
  events for downstream consumers
- **Actionable diagnosis**: driven by alerts, device state, connectivity and
  other signals together with runbooks, telling what is happening to each
  device using an agent, MCP and Lightning Talbes

**Benefits**: faster triage through runbook-guided diagnosis, more coverage
(every alert investigated, not just the ones an engineer has time for) and
early detection before devices degrade silently.

**Who's affected**: fleet operators triaging alerts by hand today, and the
customers whose devices degrades silently until someone investigates.

## Index

- [Confluent features used](#confluent-features-used)
- [Connectors](#connectors)
- [Architecture](#architecture)
- [Metrics & Alerting](#metrics--alerting)
  - [Ingestion](#ingestion)
  - [Metrics](#metrics)
  - [Alerting](#alerting)
  - [Connectivity](#connectivity)
  - [Controller](#controller)
- [AI Diagnosis Agent](#ai-diagnosis-agent)
  - [Confluent MCP](#confluent-mcp)
  - [Lightning Tables](#lightning-tables)
  - [Runbooks](#runbooks)
  - [Dashboard](#dashboard)
- [Repository layout](#repository-layout)
- [Deploy & run](#deploy--run)
- [Verified on real Confluent Cloud](#verified-on-real-confluent-cloud-env-61o2gj)
- [Build & test](#build--test)
- [Roadmap](#roadmap)
- [Appendix](#appendix)
  - [Stream lineage](#stream-lineage)
  - [Flink query — `diagnosis-pipeline`](#flink-query--diagnosis-pipeline)
  - [Avro schema — `alerts.events`](#avro-schema--alertsevents)

## Confluent features used

- Kafka + Schema Registry: framed Avro topics, provisioned by Terraform
  (`schemas/`)
- Streaming Agents / `ML_PREDICT`: claude-sonnet-4-6 via Confluent Managed
  Inference, running live inside a Flink statement (`sql/`)
- Flink SQL for windowed aggregation, rule evaluation and dedupe (`sql/`)
- Confluent MCP (RTCE): the model calls `queryData` mid-inference
- Lightning Tables serving latest-per-key state over five topics

## Connectors

Two self-hosted connectors move data in and out of the cluster; no managed
Confluent connectors are used.

- Debezium (pgoutput): PostgreSQL source → `runbooks.cdc`, feeding the
  runbook materializer (`runbook-simulator/`)
- PagerDuty connector: consumes alert transitions (and diagnostics) →
  PagerDuty notifications (`pagerduty-connector/`)
- MQTT source (not implemented, future): device telemetry ingress — MQTT
  broker → self-hosted Connect → `telemetry.raw`, replacing the simulator

## Architecture

Subsystem-level view: every box is a component, every wire label is a
Kafka topic. Internal Flink statements and schemas are in the docs home.

![System architecture](./diagrams/architecture-system.png)

## Metrics & Alerting

### Ingestion

Raw events land on `telemetry.raw`; the validator checks the Avro contract
and a trusted device registry before anything downstream sees them.

![Ingestion](./diagrams/telemetry-ingest-validation.png)

- **`telemetry-load-simulator/`** — synthetic device events → `telemetry.raw`
- **`telemetry-ingest-validator/`** — schema/shape validation + registry enrichment → `telemetry.validated`, `device.state`; rejects to `telemetry.dlq`

A telemetry record — the same envelope shape lands on `telemetry.raw` and, once validated and enriched, on `telemetry.validated`:

```json
{
  "event_id": "3f8a2c1e-9d4b-4e7a-b2c1-5f6e8d9a0b3c",
  "device_id": "dev-7f3a2c",
  "tenant_id": "t-1",
  "site_id": "site-012",
  "site_tag": "store-012",
  "device_type": "edge-gateway",
  "ts_device": 1765704000123,
  "seq": 10241,
  "labels": {"app": "pos-service"},
  "conn": {"transport": "mqtt", "gateway": "gw-04"},
  "location": {"lat": -36.8485, "lon": 174.7633},
  "metric_name": "memory",
  "metric_value": 82.4,
  "unit": "percent"
}
```

### Metrics

Flink aggregates the validated samples into windowed series. Dimensions,
tumbling periods and statistics are declared per metric in a config file:

![Metrics aggregation](./diagrams/telemetry-metrics-aggregation.png)

```yaml
metrics:                            # read by the controller → Flink statements
  - name: memory                    # metric to aggregate
    unit: percent
    dimensions: [device_id, tenant_id, device_type, site_tag]
    periods: [60, 300, 3600]        # tumbling windows, seconds
    statistics: [avg, min, max, sum]
  - name: disk_space_used
    unit: percent
    dimensions: [device_id, tenant_id, device_type]
    periods: [300]
    statistics: [max]
```

- **`archive/phase1/sql/`** — retired: Flink TUMBLE-window aggregation → `metrics.aggregated`

```json
{
  "metric_name": "memory",
  "device_id": "dev-7f3a2c",
  "tenant_id": "t-1",
  "device_type": "edge-gateway",
  "site_tag": "store-012",
  "window_start": 1765704000000,
  "window_end": 1765704060000,
  "avg": 82.4,
  "min": 71.0,
  "max": 95.2,
  "sum": 1978.0,
  "count": 24
}
```

Anomaly detection can be added later over these series using Confluent
Cloud's built-ins (`ML_DETECT_ANOMALIES` for ARIMA, `ML_DETECT_ANOMALIES_ROBUST`
for MAD/multivariate, or `AI_DETECT_ANOMALIES` for TimesFM) with no external
model needed. Not implemented yet.

### Alerting

A second statement evaluates the alert rules over the aggregated series and
emits state transitions plus an append-only event log. A bounded
recent-events window is kept alongside for context.

![Alert evaluation](./diagrams/telemetry-alert-evaluation.png)

```yaml
rules:                              # read by the controller → Flink statements
  - rule_id: t-1-cpu-avg-greater-90-1-min
    metric_name: t-1-cpu-avg-1-min
    description: avg cpu > 90% over 1 minute
    threshold: "> 90"
```

- **`sql/` (alerts-*)** — Flink alert-rule evaluation → `alerts.state`, `alerts.events`
- **`alerts-recent/`** — last-100-events-per-device → compacted `alerts.recent`

A state-transition record on `alerts.events` (one per rule evaluation result change):

```json
{
  "event_id": "evt-9c41f2",
  "rule_id": "t-1-cpu-avg-greater-90-1-min",
  "device_id": "dev-7f3a2c",
  "tenant_id": "t-1",
  "from_state": "OK",
  "to_state": "BREACHING",
  "metric_value": 94.6,
  "at": 1765704060000
}
```

### Connectivity

A device goes **SILENT** when `device.state` shows no report for more than
`silence_threshold_seconds` (300s), and back to **CONNECTED** on the next
report. Transitions are emitted once (dedupe on restart) to a compacted
state topic and an append-only events topci.

![Connectivity monitor](./diagrams/device-connectivity-monitor.png)

- **`connectivity-monitor/`** — CONNECTED→SILENT transitions → `device.connectivity`, `device.connectivity.events`

A transition record on `device.connectivity.events` (one per CONNECTED↔SILENT change):

```json
{
  "device_id": "dev-7f3a2c",
  "tenant_id": "t-1",
  "from": "CONNECTED",
  "to": "SILENT",
  "at": 1765704000000
}
```

### Controller

The `flink-statement-controller` closes the configurability loop: it reads
the metric and rule configs and creates/updates the Flink statements and
their Terraform, so new metrics and rules deploy without hand-editing SQL.
Not implemented yet.

```yaml
statements:
  - name: aggregate-device-app-1m    # rendered from metrics config
    action: update
  - name: alert-evaluations          # rendered from rules config
    action: update
```

## AI Diagnosis Agent

Each alert transition triggers a managed-inference model that pulls live
context (device state, connectivity, recent alerts, matching runbooks)
through the **Confluent MCP endpoint** over **Lightning Tables**, then writes
a structured, deduped diagnosis per device.

![AI Diagnosis](./diagrams/device-diagnosis-agent.png)

A diagnosis record on `diagnostics.device` (latest structured diagnosis per device):

```json
{
  "probable_cause": "sustained cpu saturation on pos-service; device still connected",
  "confidence": "high",
  "evidence": "device.state cpu avg 94% over 1m; alerts.recent shows 3 breaches in 10m; runbook rb-014 matched",
  "recommended_action": "restart pos-service on device; escalate if breach recurs",
  "matched_runbook_ids": ["rb-014"],
  "runbook_actions": ["collect thread dump", "restart service", "verify cpu < 80%"],
  "document_links": ["https://runbooks.internal/rb-014"]
}
```

- **`sql/` (diagnosis-*)** — `diagnosis_llm` + `diagnosis-pipeline`: `ML_PREDICT` over RTCE MCP → `diagnostics.events`, deduped → `diagnostics.device`
- **`diagnosis-agent/`** — trigger producer + pipeline support

### Confluent MCP

The **Confluent MCP endpoint (RTCE)** is the agent's live context bus. The
`diagnosis_rtce` Flink connection (`mcp_server`, streamable_http) binds the
`diagnosis_llm` model to it, so `ML_PREDICT` calls tools mid-inference.

![Confluent MCP](./diagrams/diagnosis-evidence-mcp.png)

- **Tools used** — `listTopics`, `getMetadata`, `queryData`
- **Served data** — the Lightning Tables below

### Lightning Tables

**Lightning Tables** serve latest-per-key state over the pipeline's hot
topics; this is the serving layer the MCP `queryData` tool reads, so the
agent answers from live rows rather than snapshots.

![Lightning Tables](./diagrams/state-serving-lightning-tables.png)

- **Served topics** — `device.state`, `device.connectivity`, `alerts.state`,
  `alerts.recent`, `runbooks`
- **Consumers** — the diagnosis model via MCP `queryData`, and the dashboard
- **Provisioning** — `terraform/phase7/`

### Runbooks

Ops runbooks are captured from PostgreSQL via Debezium CDC and materialized
into a compacted topic the **AI Diagnosis** agent can query by `rule_id`.

![Runbook ingestion](./diagrams/runbook-ingestion.png)

- **`runbook-simulator/`** — local PostgreSQL→Debezium stack → `runbooks.cdc`
- **`runbook-materializer/`** — CDC → compacted `runbooks` (served to the agent)

### Dashboard

A local web dashboard on `:8599` reads the same Lightning Tables the agent
use, giving operators a live view of device state, connectivity, alerts and
diagnostics.

- **`telemetry-dashboard/`** — snapshot + tail readers over the served topics

## Repository layout

```
sql/                          all Flink statements (aggregation, alert eval, diagnosis)
schemas/                      Avro contracts per topic (key/value .avsc)
terraform/phase*/             Confluent Cloud provisioning per phase
scripts/                      plan/proof tooling — plans only, nothing mutates
                              the live environment without explicit approval
telemetry-load-simulator/     synthetic device events → telemetry.raw
telemetry-ingest-validator/   validates raw → validated/device.state, rejects → DLQ
alerts-recent/                last-100 events per device → alerts.recent
connectivity-monitor/         CONNECTED↔SILENT transitions
diagnosis-agent/              alert-transition trigger producer
runbook-simulator/            local PostgreSQL→Debezium stack
runbook-materializer/         CDC → compacted runbooks topic
pagerduty-connector/          alert/diagnostic events → PagerDuty
telemetry-dashboard/          local web UI on :8599
fixtures/                     device registries for controlled test runs
tests/evidence/               evidence JSON from live runs
archive/                      retired phase-1 artifacts (kept for history)
```

## Deploy & run

Prerequisites: Terraform, Python 3 per-service venvs, and a `credentials.env`
at the repo root with the scoped Kafka/SR/Flink keys (git-ignored;
`scripts/write-credentials-env.sh` generates it).

1. **Provision cloud resources** — each phase has its own Terraform under
   `terraform/phaseN/pipeline/`. The `scripts/phaseN_plan.py` helpers map
   `credentials.env` into TF variables and produce a plan only; apply a
   reviewed plan, never an unreviewed one.
2. **Run the local services** — each service dir has its own `.venv`. For a
   controlled ingest run: export a device registry from the simulator, start
   the validator with `--device-registry fixtures/<file>.json`, then produce
   with the simulator CLI.
3. **Flink statements** — deployed through Terraform. Live runs (publishing
   records, resuming Flink writers) require explicit approval; several proof
   statements are deliberately retained in STOPPED state (see `AGENTS.md`).

## Verified on real Confluent Cloud (`env-61o2gj`)

Each of these actually ran against the live environment and left an
evidence record. Highlights:


- **Diagnosis e2e**: alert transition → `ML_PREDICT` + real MCP `queryData` calls
  on `runbooks`/`device.state`/`alerts.recent` → 7-key JSON diagnosis citing real
  served-table evidence and verbatim runbook links (Phase 8, 2026-12-13)
- **Lightning Tables**: all 5 RTCE topics ACTIVE, queried via Lightning SQL
- **Alert evaluation**: scalar→alert and raw→alert live runs passed
- **Connectivity**: CONNECTED↔SILENT transitions + restart dedupe verified
- **Runbook CDC**: real PG→Debezium→`runbooks.cdc`→`runbooks` round-trip
- **Aggregation**: controlled 20-record runs verified five
  arithmetic/isolation/Avro groups; late-window routing still open (see
  `AGENTS.md` Phase 1 status)

Detailed per-phase status and evidence file names are in `AGENTS.md` and
`tests/evidence/`.

## Build & test

Source `credentials.env` first — it holds the scoped Kafka/SR/Flink keys the
live tooling uses.

```bash
set -a; source credentials.env; set +a   # never print the values
terraform -chdir=terraform/phase2/pipeline validate
(cd telemetry-ingest-validator && .venv/bin/python -m pytest -q tests)
(cd telemetry-load-simulator && .venv/bin/python -m pytest -q tests)
```

## Roadmap

- **Ingestion**:
  - MQTT source connector for device telemetry
  - OpenTelemetry (OTel) input
- **Alerts**:
  - Anomaly detection over the aggregated series (`ML_DETECT_ANOMALIES`,
    `ML_DETECT_ANOMALIES_ROBUST`, `AI_DETECT_ANOMALIES`)
  - Composite alerts combining multiple metrics in one rule
- **Controller**:
  - `flink-statement-controller` deploying config changes as Flink
    statements + Terraform without hand-editing SQL
- **AI Diagnosis Agent**:
  - Confluence as an additional documentation source for the agent
  - Vector search (RAG) over runbooks and past diagnoses

## Appendix

### Stream lineage

End-to-end lineage in the Confluent UI: `telemetry.validated` → Flink
aggregation → `metrics.aggregated` → alert evaluation → `alerts.state` /
`alerts.events` → `diagnosis-pipeline` (`ML_PREDICT` + MCP) →
`diagnostics.events` → `diagnostics.device`.

![Confluent Stream Lineage](./diagrams/stream-lineage.png)

### Flink query — `diagnosis-pipeline`

The Streaming Agent itself: each `alerts.events` row builds a trigger prompt,
`LATERAL TABLE(ML_PREDICT(...))` invokes the model (which calls MCP tools
mid-inference), and the fenced JSON answer is extracted into `diagnostics.events`.

```sql
INSERT INTO `diagnostics.events`
  (diagnosis_id, trigger_event_id, rule_id, device_id, metric_name,
   transition, evaluated_at, diagnosed_at, probable_cause, confidence,
   evidence, recommended_action, matched_runbook_ids, runbook_actions,
   document_links, evidence_sent, model_version, raw_output)
SELECT
  'diag-' || r.event_id                       AS diagnosis_id,
  r.event_id                                  AS trigger_event_id,
  r.rule_id,
  r.key_device_id                             AS device_id,
  r.metric_name,
  r.from_state || ' -> ' || r.to_state        AS transition,
  r.evaluated_at,
  CURRENT_TIMESTAMP                           AS diagnosed_at,
  COALESCE(JSON_VALUE(r.response_json, '$.probable_cause'),
           'PARSE_ERROR: see raw_output')     AS probable_cause,
  COALESCE(JSON_VALUE(r.response_json, '$.confidence'), '')  AS confidence,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.evidence'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS evidence,
  COALESCE(JSON_VALUE(r.response_json, '$.recommended_action'), '') AS recommended_action,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.matched_runbook_ids'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS matched_runbook_ids,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.runbook_actions'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS runbook_actions,
  COALESCE(JSON_QUERY(r.response_json, 'lax $.document_links'
             RETURNING ARRAY<STRING>),
           ARRAY_REMOVE(CAST(ARRAY[''] AS ARRAY<STRING>), ''))    AS document_links,
  r.prompt                                  AS evidence_sent,
  'anthropic.claude-sonnet-4-6'               AS model_version,
  r.response                                  AS raw_output
FROM (SELECT e.*, r.response,
             REGEXP_EXTRACT(r.response, '(?s)```json\s*(\{.*\})\s*```', 1)
                                                  AS response_json
      FROM (SELECT
        *,
        'EVIDENCE:
' || JSON_OBJECT(
          'trigger' VALUE JSON_OBJECT(
            'event_id'      VALUE event_id,
            'rule_id'       VALUE rule_id,
            'device_id'     VALUE key_device_id,
            'metric_name'   VALUE metric_name,
            'from_state'    VALUE from_state,
            'to_state'      VALUE to_state,
            'evaluated_at'  VALUE evaluated_at),
          'tenant_id'       VALUE tenant_id)      AS prompt
      FROM `alerts.events`) e,
     LATERAL TABLE(ML_PREDICT('diagnosis_llm', e.prompt)) r) r;
```

Full file: [`sql/diagnosis-pipeline.sql`](./sql/diagnosis-pipeline.sql)

### Avro schema — `alerts.events`

The event contract that triggers every diagnosis (`schemas/`):

```json
{
  "type": "record", "name": "AlertTransitionEvent", "namespace": "com.invenco.telemetry",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "rule_id", "type": "string"},
    {"name": "tenant_id", "type": "string", "default": ""},
    {"name": "description", "type": "string"},
    {"name": "from_state", "type": "string"},
    {"name": "to_state", "type": "string"},
    {"name": "reason_code", "type": "string"},
    {"name": "evaluated_at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "evaluation_start", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "evaluation_end", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "metric_name", "type": "string"},
    {"name": "period_seconds", "type": "int"},
    {"name": "dimensions", "type": {"type": "map", "values": "string"}},
    {"name": "statistic", "type": "string"},
    {"name": "observed_value", "type": ["null", "double"], "default": null},
    {"name": "sample_count", "type": ["null", "long"], "default": null},
    {"name": "comparison", "type": "string"},
    {"name": "threshold", "type": "double"},
    {"name": "clear_threshold", "type": ["null", "double"], "default": null},
    {"name": "evaluation_periods", "type": "int"},
    {"name": "missing_data", "type": "string"},
    {"name": "severity", "type": "string"},
    {"name": "notify", "type": {"type": "array", "items": "string"}}
  ]
}
```
