#!/usr/bin/env python3
# Streamlit dashboard — SpaceX Lambda Architecture analytics
# Views: batch (history) | speed (sliding windows) | serving merge | performance

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config import settings
from serving.merge import load_batch_views, load_speed_views, merge_views

st.set_page_config(
    page_title="SpaceX Launch & Mission Analytics",
    page_icon="🚀",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ---------------------------------------------------------------------------
# Data loaders
# ---------------------------------------------------------------------------

def _load_benchmarks() -> dict | None:
    path = settings.BENCHMARK_OUT / "metrics.json"
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return None
    if not settings.is_local():
        try:
            from common.aws_clients import s3

            obj = s3().get_object(
                Bucket=settings.S3_BUCKET, Key=f"{settings.S3_BENCHMARK_PREFIX}metrics.json"
            )
            return json.loads(obj["Body"].read().decode("utf-8"))
        except Exception:
            return None
    return None


def _pct(x) -> str:
    if x is None:
        return "—"
    try:
        return f"{float(x) * 100:.1f}%"
    except (TypeError, ValueError):
        return "—"


def _num(x) -> str:
    return "—" if x is None else f"{x}"


@st.cache_data(ttl=3)
def refresh_bundle():
    batch = load_batch_views()
    speed = load_speed_views()
    # Explicit None keeps "missing side"; values come from local files or AWS
    merged = merge_views(batch=batch, speed=speed)
    bench = _load_benchmarks()
    return {
        "batch": batch,
        "speed": speed,
        "merged": merged,
        "bench": bench,
        "ts": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
    }


# ---------------------------------------------------------------------------
# Sidebar
# ---------------------------------------------------------------------------

st.sidebar.title("SpaceX Analytics")
st.sidebar.caption("Lambda architecture · Batch + Speed + Serving")
st.sidebar.markdown(
    f"**Mode:** `{settings.MODE}`  \n"
    f"**Region:** `{settings.AWS_REGION}`  \n"
    f"**Project:** `{settings.PROJECT_NAME}`"
)
auto = st.sidebar.checkbox("Auto-refresh (3s)", value=True)
if st.sidebar.button("Refresh now"):
    refresh_bundle.clear()
page = st.sidebar.radio(
    "View",
    [
        "Overview",
        "Batch layer (history)",
        "Speed layer (windows)",
        "Serving merge",
        "Performance",
        "Pipeline status",
    ],
)
st.sidebar.markdown("---")
st.sidebar.markdown(
    "**Team**  \n"
    "Sai Venkatesh Kumar Pilla  \n"
    "X25100611  \n"
    "Samuel Satyala  \n"
    "X25100599"
)

data = refresh_bundle()
batch = data["batch"] or {}
speed = data["speed"] or {}
merged = data["merged"] or {}
bench = data["bench"]
q = merged.get("real_time_questions") or {}
trend = merged.get("trend") or {}

# ---------------------------------------------------------------------------
# Overview — store & visualise results (batch + speed + merge)
# ---------------------------------------------------------------------------

if page == "Overview":
    st.title("Real-Time SpaceX Launch and Mission Analytics")
    st.markdown(
        "Continuous launch stream processed through a **batch layer** (full-history accuracy) "
        "and a **speed layer** (low-latency sliding windows), merged in the **serving layer**."
    )
    st.caption(f"Last refresh: {data['ts']}")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Historical success rate", _pct(q.get("q1_historical_success_rate")), help="Batch layer")
    c2.metric("Total launches (batch)", _num(q.get("q1_total_launches")))
    c3.metric("Launches last 5 min", _num(q.get("q2_launches_last_5_minutes")), help="Speed window")
    c4.metric("Success rate last 5 min", _pct(q.get("q2_success_rate_last_5_minutes")))

    c5, c6, c7, c8 = st.columns(4)
    c5.metric("Speed latency (ms)", _num((merged.get("speed") or {}).get("last_latency_ms")))
    delta = trend.get("delta_success_rate")
    c6.metric("Δ success (recent − historical)", _num(delta))
    anomaly = ((merged.get("speed") or {}).get("anomaly") or {}).get("flag")
    c7.metric("Anomaly flag", "YES" if anomaly else "NO")
    c8.metric("Events in speed buffer", _num((merged.get("speed") or {}).get("events_in_buffer")))

    st.subheader("Operational trend (serving merge)")
    st.info(trend.get("interpretation") or "Waiting for batch and/or speed views…")

    left, right = st.columns(2)

    with left:
        st.markdown("#### Launches by year (batch)")
        by_year = (merged.get("batch") or {}).get("by_year") or batch.get("by_year") or {}
        if by_year:
            import pandas as pd

            rows = []
            for y, v in sorted(by_year.items()):
                rows.append(
                    {
                        "year": y,
                        "total": v.get("total", 0),
                        "success": v.get("success", 0),
                        "failure": v.get("failure", 0),
                    }
                )
            df = pd.DataFrame(rows).set_index("year")
            st.bar_chart(df[["total", "success"]])
        else:
            st.warning("No batch year data yet. Run the batch job.")

    with right:
        st.markdown("#### Sliding-window event counts (speed)")
        windows = (merged.get("speed") or {}).get("windows") or speed.get("windows") or {}
        if windows:
            import pandas as pd

            wdf = pd.DataFrame(
                [
                    {
                        "window": k,
                        "events": v.get("event_count", 0),
                        "success_rate": v.get("success_rate"),
                    }
                    for k, v in windows.items()
                ]
            ).set_index("window")
            st.bar_chart(wdf[["events"]])
            st.dataframe(
                wdf.assign(success_rate=wdf["success_rate"].map(lambda x: _pct(x))),
                use_container_width=True,
            )
        else:
            st.warning("No speed windows yet. Start producer + speed layer.")

    st.markdown("#### Top rockets — last 5 minutes")
    top = q.get("q2_top_rockets_last_5_minutes") or []
    if top:
        import pandas as pd

        st.dataframe(pd.DataFrame(top), use_container_width=True)
    else:
        st.caption("No recent window tops yet.")

# ---------------------------------------------------------------------------
# Batch layer — accurate full-history views
# ---------------------------------------------------------------------------

elif page == "Batch layer (history)":
    st.title("Batch layer — full-history analytics")
    st.markdown(
        "MapReduce / Spark aggregates over the **entire accumulated dataset** "
        "(success rates, per-rocket / year / pad summaries, failure reasons)."
    )

    if not batch:
        st.error("Batch view not available. Run: `python3 batch/spark_batch_job.py`")
    else:
        summary = batch.get("summary") or {}
        a, b, c, d = st.columns(4)
        a.metric("Total launches", summary.get("total_launches"))
        b.metric("Successes", summary.get("successes"))
        c.metric("Failures", summary.get("failures"))
        d.metric("Success rate", _pct(summary.get("success_rate")))

        e, f, g, h = st.columns(4)
        e.metric("Core reused count", summary.get("core_reused_count"))
        f.metric("Landing attempts", summary.get("landing_attempts"))
        g.metric("Landing success rate", _pct(summary.get("landing_success_rate")))
        h.metric("Crewed missions", summary.get("crewed_missions"))

        compute = batch.get("compute") or {}
        st.caption(
            f"Compute mode: **{compute.get('mode', '—')}** · "
            f"records={compute.get('records', '—')} · "
            f"seconds={compute.get('seconds', '—')} · "
            f"workers/partitions={compute.get('workers') or compute.get('partitions') or '—'}"
        )

        st.subheader("Success rate by rocket")
        by_rocket = batch.get("by_rocket") or {}
        if by_rocket:
            import pandas as pd

            rdf = pd.DataFrame(
                [{"rocket": k, **v} for k, v in by_rocket.items()]
            ).sort_values("total", ascending=False)
            st.dataframe(rdf, use_container_width=True)
            chart_df = rdf.set_index("rocket")[["total", "success", "failure"]]
            st.bar_chart(chart_df)

        col1, col2 = st.columns(2)
        with col1:
            st.subheader("By launchpad region")
            by_region = batch.get("by_region") or {}
            if by_region:
                import pandas as pd

                st.dataframe(
                    pd.DataFrame([{"region": k, **v} for k, v in by_region.items()]),
                    use_container_width=True,
                )
        with col2:
            st.subheader("Failure reasons")
            fr = batch.get("failure_reasons") or {}
            if fr:
                import pandas as pd

                fdf = pd.DataFrame(
                    [{"reason": k, "count": v} for k, v in fr.items()]
                ).set_index("reason")
                st.bar_chart(fdf)
            else:
                st.caption("No failures recorded in batch view.")

        st.subheader("Yearly volume")
        by_year = batch.get("by_year") or {}
        if by_year:
            import pandas as pd

            ydf = pd.DataFrame(
                [{"year": y, **v} for y, v in sorted(by_year.items())]
            ).set_index("year")
            st.line_chart(ydf[["total", "success", "failure"]])

        with st.expander("Raw batch JSON"):
            st.json(batch)

# ---------------------------------------------------------------------------
# Speed layer — sliding windows, low-latency incremental views
# ---------------------------------------------------------------------------

elif page == "Speed layer (windows)":
    st.title("Speed layer — sliding-window stream analytics")
    st.markdown(
        "Low-latency incremental views over **recent** stream data. "
        "Windows: **1 minute**, **5 minutes**, **15 minutes** "
        "(event counts, success rate, top rockets)."
    )

    if not speed:
        st.error("Speed view not available. Run producer + `python3 speed/stream_processor.py`")
    else:
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Processed total", speed.get("processed_total"))
        m2.metric("Buffer size", speed.get("events_in_buffer"))
        m3.metric("Last latency (ms)", speed.get("last_latency_ms"))
        m4.metric("Computed at", speed.get("computed_at") or "—")

        anomaly = speed.get("anomaly") or {}
        if anomaly.get("flag"):
            st.error(anomaly.get("message", "Anomaly detected"))
        else:
            st.success(anomaly.get("message", "No anomaly"))

        windows = speed.get("windows") or {}
        cols = st.columns(max(len(windows), 1))
        for i, (name, w) in enumerate(windows.items()):
            with cols[i % len(cols)]:
                st.markdown(f"### Window `{name}` ({w.get('window_sec', '?')}s)")
                st.metric("Events", w.get("event_count"))
                st.metric("Success rate", _pct(w.get("success_rate")))
                st.metric("Successes / failures", f"{w.get('success_count', 0)} / {w.get('failure_count', 0)}")
                tops = w.get("top_rockets") or []
                if tops:
                    import pandas as pd

                    st.dataframe(pd.DataFrame(tops), use_container_width=True, hide_index=True)

        st.subheader("Compare windows")
        if windows:
            import pandas as pd

            cmp = pd.DataFrame(
                [
                    {
                        "window": k,
                        "events": v.get("event_count", 0),
                        "success_rate": v.get("success_rate") or 0,
                        "successes": v.get("success_count", 0),
                        "failures": v.get("failure_count", 0),
                    }
                    for k, v in windows.items()
                ]
            ).set_index("window")
            st.bar_chart(cmp[["events", "successes", "failures"]])

        with st.expander("Raw speed JSON"):
            st.json(speed)

# ---------------------------------------------------------------------------
# Serving — hybrid merge of batch + speed
# ---------------------------------------------------------------------------

elif page == "Serving merge":
    st.title("Serving layer — batch ∪ speed merge")
    st.markdown(
        "The serving view **combines** accurate full-history batch results with "
        "fresh speed-layer windows so queries get both correctness and recency."
    )

    st.subheader("Questions answered")
    q1, q2, q3 = st.columns(3)
    with q1:
        st.markdown("**Q1 — Historical (batch)**")
        st.write(f"Success rate: **{_pct(q.get('q1_historical_success_rate'))}**")
        st.write(f"Total launches: **{_num(q.get('q1_total_launches'))}**")
    with q2:
        st.markdown("**Q2 — Recent stream (speed)**")
        st.write(f"Launches (5m): **{_num(q.get('q2_launches_last_5_minutes'))}**")
        st.write(f"Success rate (5m): **{_pct(q.get('q2_success_rate_last_5_minutes'))}**")
    with q3:
        st.markdown("**Q3 — Operational trend (merge)**")
        st.write(f"Δ rate: **{_num(trend.get('delta_success_rate'))}**")
        st.write(trend.get("interpretation") or "—")

    st.subheader("Side-by-side: historical vs recent")
    import pandas as pd

    compare = pd.DataFrame(
        [
            {
                "view": "Historical (batch)",
                "success_rate": q.get("q1_historical_success_rate") or 0,
                "scope": "full history",
            },
            {
                "view": "Recent 5m (speed)",
                "success_rate": q.get("q2_success_rate_last_5_minutes") or 0,
                "scope": "sliding window",
            },
        ]
    ).set_index("view")
    st.bar_chart(compare[["success_rate"]])

    b_ok = (merged.get("batch") or {}).get("available")
    s_ok = (merged.get("speed") or {}).get("available")
    st.markdown(
        f"Batch available: **{b_ok}** · Speed available: **{s_ok}** · "
        f"Merged at: `{merged.get('merged_at', '—')}`"
    )

    with st.expander("Full serving document"):
        st.json(merged)

# ---------------------------------------------------------------------------
# Performance — throughput, latency, speedup graphs
# ---------------------------------------------------------------------------

elif page == "Performance":
    st.title("Performance measurement")
    st.markdown(
        "Benchmarks: **throughput**, **latency**, and **speedup** under varying load "
        "(ingestion rate, worker/partition count)."
    )

    if not bench:
        st.warning(
            "No benchmark file yet. Run: `python3 benchmarks/run_benchmarks.py --records 10000`"
        )
    else:
        st.caption(f"Generated at: {bench.get('generated_at')} · records={bench.get('records')}")

        st.subheader("Batch: sequential vs parallel (speedup vs workers)")
        b = bench.get("batch") or {}
        seq = b.get("sequential") or {}
        par = b.get("parallel") or []
        st.write(
            f"Sequential: **{seq.get('seconds')}s** on {seq.get('records')} records "
            f"(success_rate={seq.get('success_rate')})"
        )
        if par:
            import pandas as pd

            pdf = pd.DataFrame(par)
            st.dataframe(pdf, use_container_width=True)
            chart = pdf.set_index("workers")[["speedup", "seconds"]]
            st.line_chart(chart)

        st.subheader("Speed layer: latency vs ingestion rate")
        sp = (bench.get("speed") or {}).get("speed_latency") or []
        if sp:
            import pandas as pd

            sdf = pd.DataFrame(sp)
            st.dataframe(sdf, use_container_width=True)
            # Only plot columns that exist (older metrics may lack p95_process_ms)
            idx_col = "target_rate_eps" if "target_rate_eps" in sdf.columns else sdf.columns[0]
            prefer = ["avg_event_latency_ms", "p95_process_ms", "achieved_eps", "wall_seconds"]
            cols = [c for c in prefer if c in sdf.columns]
            if cols:
                st.line_chart(sdf.set_index(idx_col)[cols])
            else:
                st.caption("No numeric speed columns to chart.")

        st.subheader("Throughput over time")
        series = (bench.get("throughput") or {}).get("throughput_over_time") or []
        if series:
            import pandas as pd

            tdf = pd.DataFrame(series)
            if "t" in tdf.columns:
                tdf = tdf.set_index("t")
            cols = [c for c in ("eps", "processed") if c in tdf.columns]
            if cols:
                st.line_chart(tdf[cols])

        # Large-scale suite summary if present
        suites = bench.get("large_scale_suites") or []
        if suites:
            st.subheader("Large-scale batch suites (50k / 100k / 200k)")
            import pandas as pd

            rows = []
            for s in suites:
                for p in s.get("parallel") or []:
                    rows.append(
                        {
                            "records": s.get("records"),
                            "workers": p.get("workers"),
                            "seconds": p.get("seconds"),
                            "speedup": p.get("speedup"),
                        }
                    )
            if rows:
                st.dataframe(pd.DataFrame(rows), use_container_width=True)

        if bench.get("analysis"):
            with st.expander("Benchmark analysis notes"):
                st.json(bench["analysis"])

        plot_dir = settings.BENCHMARK_OUT
        st.subheader("Saved plot files")
        for name in (
            "speedup_vs_workers.png",
            "speedup_vs_datasize.png",
            "batch_wall_time_100k.png",
            "latency_vs_rate.png",
            "throughput_over_time.png",
        ):
            p = plot_dir / name
            if p.exists():
                st.image(str(p), caption=name, use_container_width=True)

        with st.expander("Raw metrics JSON"):
            st.json(bench)

# ---------------------------------------------------------------------------
# Pipeline status — ingestion / architecture health
# ---------------------------------------------------------------------------

elif page == "Pipeline status":
    st.title("Pipeline status")
    st.markdown("Ingestion paths, view freshness, and auto-scaling configuration.")

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Layers")
        st.write(f"**Mode:** `{settings.MODE}`")
        st.write(f"**Batch view:** {'OK' if batch else 'MISSING'}")
        st.write(f"**Speed view:** {'OK' if speed else 'MISSING'}")
        st.write(f"**Serving merge:** {'OK' if merged else 'MISSING'}")
        stream = settings.LOCAL_STREAM_FILE
        if stream.exists():
            lines = sum(1 for _ in stream.open("r", encoding="utf-8"))
            st.write(f"**Local stream events:** {lines} (`{stream.name}`)")
        else:
            st.write("**Local stream:** not present")

    with col2:
        st.subheader("Auto-scaling (EC2 ASG)")
        st.markdown(
            f"""
| Setting | Value |
|---------|--------|
| Metric | ASG average CPUUtilization |
| Target | {settings.ASG_TARGET_CPU}% |
| Scale-out warmup | {settings.ASG_SCALE_OUT_COOLDOWN}s |
| Scale-in cooldown | {settings.ASG_SCALE_IN_COOLDOWN}s |
| Capacity | min {settings.ASG_MIN_SIZE} · max {settings.ASG_MAX_SIZE} · desired {settings.ASG_DESIRED} |
| Kinesis stream | `{settings.KINESIS_STREAM_NAME}` |
| S3 bucket | `{settings.S3_BUCKET}` |
"""
        )

    st.subheader("Architecture data flow")
    st.code(
        """
SpaceX API / sample cache
        │
        ▼
   Producer ──► Kinesis (AWS) or local JSONL
        │
   ┌────┴────┐
   ▼         ▼
 Speed     Batch
 windows   MapReduce/Spark
   │         │
   └────┬────┘
        ▼
  Serving merge → Streamlit dashboard (this app)
        """,
        language="text",
    )

    st.subheader("How to run dashboard on EC2")
    st.code(
        """
# on worker instance (after code deploy)
cd /opt/spacex/code
source .venv/bin/activate
export SPACEX_MODE=aws
streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
# open http://<ec2-public-ip>:8501
        """,
        language="bash",
    )

# Auto-refresh
if auto:
    time.sleep(3)
    st.rerun()
