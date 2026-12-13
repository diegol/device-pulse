"""Streamlit app — live view of the telemetry pipeline (airport-app pattern).

Run: telemetry-dashboard  (or: streamlit run telemetry_dashboard/app.py)
Env: credentials.env vars (BOOTSTRAP_SERVERS, KAFKA_API_*, SCHEMA_REGISTRY_*).
"""
from __future__ import annotations

import json
import os

import sys

import pandas as pd
import pydeck as pdk
import streamlit as st

from telemetry_dashboard.consumer import DashboardConsumers, SnapshotCache
from telemetry_dashboard.lt_client import LtClient, available as lt_available

st.set_page_config(page_title="Telemetry Dashboard", layout="wide")

# ADR-0003: keynote-style presentation, palette ported from streamhouse airport-app.
_LANE_COLORS = {
    "telemetry.raw": "#22d3ee",        # brand cyan  — ingress
    "telemetry.validated": "#34d399",  # mint (ok)   — healthy output
    "telemetry.late": "#fbbf24",       # amber (tight) — recoverable rejection
    "telemetry.dlq": "#fb7185",        # coral (miss)  — terminal rejection
}
_LANE_CLASS = {
    "telemetry.raw": "",               # brand gradient top border
    "telemetry.validated": "ok",
    "telemetry.late": "tight",
    "telemetry.dlq": "miss",
}

_KEYNOTE_CSS = """
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;600&family=Space+Grotesk:wght@600;700&display=swap">
<style>
:root {
  --bg: #050912; --panel: rgba(15, 23, 44, 0.78); --panel-2: rgba(148,163,184,.05);
  --line: rgba(148,163,184,.13); --line-strong: rgba(148,163,184,.24);
  --text: #eaf0fb; --muted: #93a1c0; --faint: #63708f;
  --brand: #22d3ee; --brand-2: #818cf8; --accent: #38bdf8;
  --ok: #34d399; --tight: #fbbf24; --miss: #fb7185;
  --brand-grad: linear-gradient(90deg, #22d3ee 0%, #60a5fa 50%, #a78bfa 100%);
}
.stApp { background:
  radial-gradient(1100px 620px at 8% -12%, rgba(34,211,238,.13), transparent 62%),
  radial-gradient(900px 560px at 96% -8%, rgba(129,140,248,.15), transparent 60%),
  radial-gradient(1200px 700px at 50% 118%, rgba(59,130,246,.08), transparent 60%),
  var(--bg); }
.stApp, p, span, div { font-family: "Inter", ui-sans-serif, system-ui, sans-serif; }
h1, h2, h3 { font-family: "Space Grotesk", "Inter", sans-serif; }
code, [data-testid="stMetricValue"] { font-family: "JetBrains Mono", monospace; }

/* topbar wordmark, like airport-app .brand */
.keynote-topbar { display:flex; align-items:center; gap:14px; padding:6px 0 14px;
                  border-bottom:1px solid var(--line); margin-bottom:10px; }
.keynote-topbar .wordmark { font:700 24px/1 "Space Grotesk",sans-serif;
                            letter-spacing:-.015em; color:#fff; }
.keynote-topbar .wordmark span { background:var(--brand-grad);
  -webkit-background-clip:text; background-clip:text; color:transparent; }
.keynote-topbar .product { font:600 12px/1 "Space Grotesk",sans-serif;
  letter-spacing:.22em; text-transform:uppercase; color:#b9c6e4; }
.keynote-topbar .sub { color:var(--muted); font-size:12.5px; margin-top:4px; }
.live-pill { display:inline-flex; align-items:center; gap:7px; padding:4px 10px;
  border-radius:999px; font:700 10.5px/1 "Space Grotesk",sans-serif;
  letter-spacing:.2em; text-transform:uppercase; color:var(--ok);
  background:rgba(52,211,153,.09); border:1px solid rgba(52,211,153,.32); }
.live-dot { width:8px; height:8px; border-radius:50%; background:var(--ok);
  box-shadow:0 0 8px var(--ok); }
@keyframes live-pulse { 0%{box-shadow:0 0 0 0 rgba(52,211,153,.6)}
  70%{box-shadow:0 0 0 7px rgba(52,211,153,0)} 100%{box-shadow:0 0 0 0 rgba(52,211,153,0)} }
.live-dot { animation: live-pulse 1.8s ease-out infinite; }

/* KPI tiles, like airport-app .count */
.lane-card { position:relative; overflow:hidden; min-width:132px;
  padding:11px 16px 10px; border-radius:14px; margin-bottom:8px;
  background:linear-gradient(180deg, rgba(24,36,68,.88), rgba(13,21,42,.88));
  border:1px solid var(--line);
  box-shadow:0 1px 0 rgba(255,255,255,.05) inset, 0 12px 28px -18px rgba(0,0,0,.8); }
.lane-card::before { content:""; position:absolute; inset:0 0 auto 0; height:2px;
                     background:var(--lane-grad, var(--brand-grad)); }
.lane-card.ok::before { background:linear-gradient(90deg,#10b981,#6ee7b7); }
.lane-card.tight::before { background:linear-gradient(90deg,#f59e0b,#fcd34d); }
.lane-card.miss::before { background:linear-gradient(90deg,#f43f5e,#fda4af); }
.lane-card.miss { border-color:rgba(251,113,133,.28); }
.lane-card .lane-count { color:#fff; font:600 29px/1.05 "Space Grotesk",sans-serif;
                         letter-spacing:-.02em; font-variant-numeric:tabular-nums; }
.lane-card.ok .lane-count { color:var(--ok); }
.lane-card.tight .lane-count { color:var(--tight); }
.lane-card.miss .lane-count { color:var(--miss);
                              text-shadow:0 0 22px rgba(251,113,133,.45); }
.lane-card .lane-name { margin-top:5px; color:var(--muted);
  font:600 10.5px/1.2 "Inter",sans-serif; letter-spacing:.13em; text-transform:uppercase; }

/* tabs as subdued nav; selected gets brand underline */
[data-testid="stTabs"] button { font:600 12.5px "Space Grotesk",sans-serif;
                               letter-spacing:.08em; }
[data-testid="stTabs"] button[aria-selected="true"] { color:var(--brand); }
[data-testid="stTabs"] [data-baseweb="tab-highlight"] { background:var(--brand); }

/* panel chrome around dataframes/metrics */
[data-testid="stDataFrame"], [data-testid="stMetric"] {
  border:1px solid var(--line); border-radius:12px;
  background:linear-gradient(180deg, rgba(17,27,52,.8), rgba(10,16,33,.8)); }
[data-testid="stDataFrame"] { overflow:hidden; }
</style>
"""

_HEADER_HTML = """
<div class="keynote-topbar">
  <div>
    <div class="wordmark">Telemetry <span>Signals</span></div>
    <div class="sub">confluent-telemetry-signals — live pipeline view (times in UTC)</div>
  </div>
  <span class="product">Pipeline Console</span>
  <span class="live-pill"><span class="live-dot"></span>Live</span>
</div>
"""


def _rate_chart(hits: dict, lanes: list[str]):
    """ADR-0004: bin Kafka message timestamps into fixed buckets per lane."""
    bucket_ms = int(os.environ.get("DASH_BUCKET_SECONDS", "10")) * 1000
    rows = []
    for topic in lanes:
        for ts in hits.get(topic, []):
            rows.append({"t": pd.to_datetime(ts // bucket_ms * bucket_ms,
                                           unit="ms", utc=True),
                         "topic": topic})
    if not rows:
        st.info("No records ingested yet.")
        return
    df = (pd.DataFrame(rows)
          .groupby(["t", "topic"]).size().unstack(fill_value=0)
          .reindex(columns=[t for t in lanes if t in hits], fill_value=0))
    st.line_chart(df, color=[_LANE_COLORS.get(c, "#8b949e") for c in df.columns])


def _device_map(geo: dict):
    """ADR-0007: latest position per device on a dark US basemap."""
    rows = [{"device_id": d, "lat": g["lat"], "lon": g["lon"]}
            for d, g in geo.items() if g.get("lat") is not None]
    if not rows:
        st.info("No device locations observed yet.")
        return
    df = pd.DataFrame(rows)
    layer = pdk.Layer(
        "ScatterplotLayer", df,
        get_position=["lon", "lat"],
        get_fill_color=[34, 211, 238, 220],   # brand cyan
        get_line_color=[34, 211, 238],
        line_width_min_pixels=1,
        get_radius=22000, radius_min_pixels=4, radius_max_pixels=14,
        pickable=True)
    st.pydeck_chart(pdk.Deck(
        layers=[layer],
        initial_view_state=pdk.ViewState(latitude=39.5, longitude=-98.3,
                                       zoom=3.3, pitch=0),
        map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
        tooltip={"text": "{device_id}\n{lat}, {lon}"}))


def _lane_card(topic: str, count: int):
    cls = _LANE_CLASS.get(topic, "")
    st.markdown(
        f'<div class="lane-card {cls}">'
        f'<div class="lane-count">{count}</div>'
        f'<div class="lane-name">{topic}</div>'
        f"</div>",
        unsafe_allow_html=True)


def _kpi_tile(label: str, value: str, cls: str = ""):
    st.markdown(
        f'<div class="lane-card {cls}">'
        f'<div class="lane-count">{value}</div>'
        f'<div class="lane-name">{label}</div>'
        f"</div>",
        unsafe_allow_html=True)


def _kpis(snap: dict, lt: LtClient | None = None) -> dict:
    """ADR-0005: derived health indicators from the read model."""
    counts = snap["counts"]
    hits = snap.get("hits", {})
    import time as _t
    cutoff = int(_t.time() * 1000) - 60_000
    rate = sum(1 for ts in hits.get("telemetry.raw", []) if ts >= cutoff)
    downstream = sum(counts.get(t, 0) for t in
                     ("telemetry.validated", "telemetry.late", "telemetry.dlq"))
    valid = counts.get("telemetry.validated", 0)
    dlq = counts.get("telemetry.dlq", 0)
    # ADR-0008: true fleet cardinality from device.state when LT is up
    # (no GROUP BY on LT — dedupe client-side); else tail-bounded estimate.
    lt_devices = None
    if lt is not None:
        try:
            lt_devices = {r["device_id"]
                          for r in lt.query(
                              "SELECT device_id FROM `device.state`")}
        except Exception:
            lt_devices = None
    if lt_devices is not None:
        devices, devices_src = len(lt_devices), "fleet"
    else:
        tail_devices = {r["value"].get("device_id")
                        for r in snap["tails"].get("telemetry.validated", [])
                        if isinstance(r.get("value"), dict)}
        tail_devices.discard(None)
        devices, devices_src = len(tail_devices), "tail"
    return {
        "devices_src": devices_src,
        "rate": rate,
        "pass_pct": valid / downstream * 100 if downstream else None,
        "dlq_pct": dlq / downstream * 100 if downstream else None,
        "devices": devices,
        "downstream": downstream,
    }


@st.cache_resource
def get_consumers() -> DashboardConsumers:
    cache = SnapshotCache()
    consumers = DashboardConsumers(cache)
    consumers.start()
    return consumers


@st.cache_resource
def get_lt() -> LtClient | None:
    """ADR-0008: LT client when cloud creds are present; None = consumer path."""
    if not lt_available():
        return None
    try:
        return LtClient()
    except Exception as e:  # pragma: no cover — env-dependent
        print(f"lt client init failed: {e!r}", file=sys.stderr)
        return None


def _lt_table(lt: LtClient | None, name: str) -> list[dict] | None:
    if lt is None:
        return None
    try:
        return lt.table(name)
    except Exception as e:
        st.warning(f"Lightning Tables read failed for `{name}` "
                   f"(falling back to Kafka snapshot): {e}")
        return None


def _flat_row(key: str, value: dict) -> dict:
    row = {"key": key}
    if isinstance(value, dict):
        row.update(value)
    return row


def main():
    consumers = get_consumers()
    lt = get_lt()
    cache = consumers.cache
    snap = cache.snapshot()

    # st.html injects raw HTML/CSS into the DOM; st.markdown can mangle <style>
    st.html(_KEYNOTE_CSS)
    st.markdown(_HEADER_HTML, unsafe_allow_html=True)

    counts = snap["counts"]
    lanes = ["telemetry.raw", "telemetry.validated",
             "telemetry.late", "telemetry.dlq"]
    cols = st.columns(len(lanes))
    for col, topic in zip(cols, lanes):
        with col:
            _lane_card(topic, counts.get(topic, 0))
    other = {t: n for t, n in counts.items() if t not in lanes}
    if other:
        cols = st.columns(len(other))
        for i, (topic, n) in enumerate(sorted(other.items())):
            cols[i].metric(topic, n)

    if consumers.errors:
        st.error("Consumer errors: " + " | ".join(consumers.errors))
    st.caption(f"threads={sum(t.is_alive() for t in consumers._threads)}/{len(consumers._threads)} "
               f"tail_offset={os.environ.get('DASH_TAIL_OFFSET', 'latest')}")

    tab_over, tab_tel, tab_fleet, tab_alerts, tab_metrics, tab_pipe = st.tabs(
        ["Overview", "Telemetry", "Fleet state", "Alerts", "Metrics",
         "Pipeline inspector"])

    with tab_over:
        kpi = _kpis(snap, lt)
        c1, c2, c3, c4 = st.columns(4)
        with c1:
            _kpi_tile("records/min — raw ingest", str(kpi["rate"]))
        with c2:
            _kpi_tile("validation pass %",
                      f"{kpi['pass_pct']:.1f}%" if kpi["pass_pct"] is not None else "—",
                      "ok")
        with c3:
            _kpi_tile("dlq share %",
                      f"{kpi['dlq_pct']:.1f}%" if kpi["dlq_pct"] is not None else "—",
                      "miss" if kpi["dlq_pct"] else "")
        with c4:
            _kpi_tile(f"devices seen ({kpi['devices_src']})",
                      str(kpi["devices"]))
        st.caption(f"downstream evaluated records: {kpi['downstream']} "
                   f"· data plane: {'Lightning Tables + Kafka tail' if lt else 'Kafka only'}")

        st.subheader("Pipeline funnel")
        funnel = pd.DataFrame({
            "lane": ["validated", "late", "dlq"],
            "records": [counts.get("telemetry.validated", 0),
                        counts.get("telemetry.late", 0),
                        counts.get("telemetry.dlq", 0)]}).set_index("lane")
        st.bar_chart(funnel, horizontal=True, color="#22d3ee")

        st.subheader("Ingestion over time")
        _rate_chart(snap["hits"],
                    ["telemetry.raw", "telemetry.validated",
                     "telemetry.late", "telemetry.dlq"])

    with tab_tel:
        tel_topics = ["telemetry.raw", "telemetry.validated",
                      "telemetry.late", "telemetry.dlq"]
        tel_cols = st.columns(len(tel_topics))
        for i, topic in enumerate(tel_topics):
            with tel_cols[i]:
                _lane_card(topic, counts.get(topic, 0))

        st.subheader("Ingestion over time")
        _rate_chart(snap["hits"], tel_topics)

        st.subheader("Device locations")
        _device_map(snap.get("geo", {}))

        st.subheader("telemetry.raw (tail)")
        raw_tail = snap["tails"].get("telemetry.raw", [])
        raw_df = pd.DataFrame([_flat_row(r["key"], r["value"]) for r in raw_tail])
        st.dataframe(raw_df, use_container_width=True)
        st.subheader("telemetry.validated (tail)")
        val_tail = snap["tails"].get("telemetry.validated", [])
        val_df = pd.DataFrame([_flat_row(r["key"], r["value"]) for r in val_tail])
        if not val_df.empty and {"metric_name", "metric_value"} <= set(val_df.columns):
            metric = st.selectbox("metric", sorted(val_df["metric_name"].dropna().unique()),
                                  key="telemetry_metric")
            d = val_df[val_df["metric_name"] == metric]
            st.dataframe(d, use_container_width=True)
            if "device_id" in d.columns:
                st.line_chart(d.pivot_table(index=d.index, columns="device_id",
                                            values="metric_value", aggfunc="last"))
        else:
            st.dataframe(val_df, use_container_width=True)

        st.subheader("DLQ error breakdown")
        dlq_tail = snap["tails"].get("telemetry.dlq", [])
        codes = [r["value"].get("error", {}).get("code", "UNKNOWN")
                 for r in dlq_tail if isinstance(r.get("value"), dict)]
        if codes:
            br = (pd.DataFrame({"code": codes})
                  .groupby("code").size().rename("records").to_frame())
            st.bar_chart(br, horizontal=True, color="#fb7185")
        else:
            st.info("No DLQ records in tail.")

    with tab_fleet:
        st.subheader("device.state")
        lt_rows = _lt_table(lt, "device.state")
        if lt_rows is not None:
            st.caption("via Lightning Tables (latest-per-key)")
            st.dataframe(pd.DataFrame(lt_rows), use_container_width=True)
        else:
            rows = [_flat_row(k, v)
                    for k, v in snap["state"].get("device.state", {}).items()]
            st.dataframe(pd.DataFrame(rows), use_container_width=True)

        st.subheader("device.connectivity")
        conn_rows = _lt_table(lt, "device.connectivity")
        if conn_rows is not None:
            st.caption("via Lightning Tables")
            st.dataframe(pd.DataFrame(conn_rows), use_container_width=True)
        else:
            st.info("Connectivity view requires Lightning Tables "
                    "(device.connectivity is served LT-only).")

    with tab_alerts:
        # ADR-0006: current-alarm table + transition feed, per evaluator ADR-0005
        lt_state = _lt_table(lt, "alerts.state")
        st.subheader("Current alarm state")
        if lt_state is not None:
            st.caption("via Lightning Tables (latest-per-key)")
            st.dataframe(pd.DataFrame(lt_state), use_container_width=True)
        else:
            state_rows = [_flat_row(k, v)
                          for k, v in snap["state"].get("alerts.state", {}).items()]
            if state_rows:
                st.dataframe(pd.DataFrame(state_rows), use_container_width=True)
            else:
                st.info("No alert state yet — requires the Phase 2 alert evaluator "
                        "(alerts.state, compacted).")

        st.subheader("Per-device history (alerts.recent)")
        if lt is not None:
            try:
                recent_devices = {r["device_id"] for r in lt.query(
                    "SELECT device_id FROM `alerts.recent`")}
            except Exception:
                recent_devices = set()
            # alerts.state has no top-level device_id — key_device_id or
            # dimensions.device_id carry it. dimensions may arrive as a
            # JSON string depending on the result encoding.
            def _dim_dev(r):
                dim = r.get("dimensions")
                if isinstance(dim, str):
                    try:
                        dim = json.loads(dim)
                    except Exception:
                        dim = {}
                if isinstance(dim, list):  # LT MAP → list of [k, v] pairs
                    try:
                        dim = dict(dim)
                    except Exception:
                        dim = {}
                return (r.get("key_device_id")
                        or (dim or {}).get("device_id"))
            devices = sorted({_dim_dev(r) for r in lt_state or []}
                             | recent_devices)
            devices = [d for d in devices if d]
            dev = st.selectbox("device", devices, key="alert_hist_device") \
                if devices else None
            if dev:
                try:
                    rows = lt.table(
                        "alerts.recent",
                        where=f"device_id = '{dev.replace(chr(39), '')}'")
                except Exception as e:
                    rows = []
                    st.warning(f"alerts.recent read failed: {e}")
                if rows:
                    # events is ARRAY<ROW> — LT returns each item as a
                    # positional list matching the contract's field order.
                    _EV_COLS = ["event_id", "rule_id", "from_state", "to_state",
                                "reason", "evaluated_at", "metric_name",
                                "severity", "rank"]
                    ev = rows[0].get("events", [])
                    ev_df = pd.DataFrame(
                        [dict(zip(_EV_COLS, item)) if isinstance(item, list)
                         else item for item in ev])
                    st.caption(f"{len(ev)} most recent transitions "
                               f"(newest-first, via Lightning Tables)")
                    st.dataframe(ev_df, use_container_width=True)
                else:
                    st.info("No recorded transitions for this device.")
        else:
            st.info("Per-device history requires Lightning Tables (alerts.recent).")

        st.subheader("Transitions (alerts.events, Kafka tail)")
        events = list(reversed(snap["tails"].get("alerts.events", [])))
        if events:
            ev_df = pd.DataFrame([_flat_row(r["key"], r["value"]) for r in events])
            st.dataframe(ev_df, use_container_width=True)
        else:
            st.info("No alert transitions yet — alerts.events is empty.")

    with tab_metrics:
        st.subheader("metrics.aggregated (tail)")
        tail = snap["tails"].get("metrics.aggregated", [])
        df = pd.DataFrame([_flat_row(r["key"], r["value"]) for r in tail])
        if not df.empty and "metric_name" in df.columns:
            metric = st.selectbox("metric", sorted(df["metric_name"].unique()))
            d = df[df["metric_name"] == metric]
            st.dataframe(d, use_container_width=True)
            num = next((c for c in ("avg", "metric_value", "value") if c in d.columns), None)
            if num and "device_id" in d.columns:
                st.line_chart(d.pivot_table(index=d.index, columns="device_id",
                                            values=num, aggfunc="last"))
        else:
            st.info("No aggregated metrics yet — aggregator (Phase 1) not running.")

    with tab_pipe:
        st.subheader("telemetry.validated (tail)")
        tail = snap["tails"].get("telemetry.validated", [])
        df = pd.DataFrame([_flat_row(r["key"], r["value"]) for r in tail])
        st.dataframe(df, use_container_width=True)
        c1, c2 = st.columns(2)
        with c1:
            st.subheader("telemetry.dlq")
            st.dataframe(pd.DataFrame(snap["tails"].get("telemetry.dlq", [])),
                         use_container_width=True)
        with c2:
            st.subheader("telemetry.late")
            st.dataframe(pd.DataFrame(snap["tails"].get("telemetry.late", [])),
                         use_container_width=True)

    st.caption("Refresh the page to re-poll the cache. Tail topics start at latest offset.")


if __name__ == "__main__":
    # ADR-0006: opt-in periodic rerun; unset/0 keeps manual refresh (tests stay
    # deterministic).
    refresh_s = float(os.environ.get("DASH_REFRESH_SECONDS", "0"))
    if refresh_s > 0:
        main = st.fragment(main, run_every=refresh_s)
    main()
