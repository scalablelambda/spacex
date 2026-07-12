#!/usr/bin/env python3
# Serving-layer HTTP API + dashboard backend
# GET /health /api/batch /api/speed /api/serving /api/questions /api/metrics /

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from flask import Flask, jsonify, render_template_string

from common.logging_util import setup_logging
from config import settings
from serving.merge import load_batch_views, load_speed_views, merge_views

logger = setup_logging(name="serving")

app = Flask(__name__, static_folder=None)

DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>SpaceX Lambda Analytics</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
  <style>
    :root {
      --bg: #0b1020; --card: #141b2d; --text: #e8eefc; --muted: #8b9bb8;
      --accent: #5b8cff; --good: #3dd68c; --bad: #ff6b6b; --warn: #f0c14b;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0; font-family: "Segoe UI", system-ui, sans-serif;
      background: radial-gradient(1200px 600px at 10% -10%, #1a2744, var(--bg));
      color: var(--text); min-height: 100vh;
    }
    header {
      padding: 1.25rem 2rem; border-bottom: 1px solid #243049;
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 1rem;
    }
    header h1 { margin: 0; font-size: 1.35rem; letter-spacing: .02em; }
    header .sub { color: var(--muted); font-size: .9rem; }
    .badge {
      background: #1e2a44; border: 1px solid #2d3d63; padding: .35rem .7rem;
      border-radius: 999px; font-size: .8rem; color: var(--accent);
    }
    main { padding: 1.5rem 2rem 3rem; max-width: 1400px; margin: 0 auto; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 1rem; }
    .card {
      background: linear-gradient(180deg, #172033, var(--card));
      border: 1px solid #273552; border-radius: 14px; padding: 1.1rem 1.2rem;
      box-shadow: 0 10px 30px rgba(0,0,0,.25);
    }
    .card h3 { margin: 0 0 .4rem; font-size: .85rem; color: var(--muted); font-weight: 600; text-transform: uppercase; letter-spacing: .06em; }
    .metric { font-size: 1.8rem; font-weight: 700; }
    .metric small { font-size: .95rem; color: var(--muted); font-weight: 500; }
    .ok { color: var(--good); } .err { color: var(--bad); } .warn { color: var(--warn); }
    .row { display: grid; grid-template-columns: 1.2fr 1fr; gap: 1rem; margin-top: 1rem; }
    @media (max-width: 900px) { .row { grid-template-columns: 1fr; } }
    table { width: 100%; border-collapse: collapse; font-size: .9rem; }
    th, td { text-align: left; padding: .45rem .3rem; border-bottom: 1px solid #243049; }
    th { color: var(--muted); font-weight: 600; }
    .trend-box { line-height: 1.5; color: #c9d6f0; }
    canvas { max-height: 280px; }
    footer { color: var(--muted); font-size: .8rem; margin-top: 1.5rem; text-align: center; }
  </style>
</head>
<body>
  <header>
    <div>
      <h1>Real-Time SpaceX Launch & Mission Analytics</h1>
      <div class="sub">Lambda Architecture — Batch (accuracy) + Speed (freshness) + Serving (merge)</div>
    </div>
    <div class="badge" id="updated">Loading…</div>
  </header>
  <main>
    <div class="grid" id="kpis"></div>
    <div class="row">
      <div class="card">
        <h3>Launches by Year (Batch)</h3>
        <canvas id="yearChart"></canvas>
      </div>
      <div class="card">
        <h3>Sliding Windows (Speed)</h3>
        <canvas id="windowChart"></canvas>
      </div>
    </div>
    <div class="row">
      <div class="card">
        <h3>Success Rate by Rocket (Batch)</h3>
        <div id="rocketTable"></div>
      </div>
      <div class="card">
        <h3>Operational Trend (Serving Merge)</h3>
        <div class="trend-box" id="trend"></div>
        <h3 style="margin-top:1rem">Top Rockets — Last 5 Minutes</h3>
        <div id="topRecent"></div>
      </div>
    </div>
    <footer>
      Sai Venkatesh Kumar Pilla (X25100611) · Samuel Satyala (X25100599)
    </footer>
  </main>
  <script>
    let yearChart, windowChart;
    function pct(x) { return x == null ? "—" : (x * 100).toFixed(1) + "%"; }
    function num(x) { return x == null ? "—" : x; }

    async function refresh() {
      const res = await fetch("/api/serving");
      const d = await res.json();
      const q = d.real_time_questions || {};
      const batch = d.batch || {};
      const speed = d.speed || {};
      const trend = d.trend || {};

      document.getElementById("updated").textContent =
        "Merged " + (d.merged_at || "—") + " · batch=" + (batch.available ? "OK" : "—") +
        " · speed=" + (speed.available ? "OK" : "—");

      const anomaly = (speed.anomaly || {}).flag;
      document.getElementById("kpis").innerHTML = `
        <div class="card"><h3>Historical Success Rate</h3>
          <div class="metric">${pct(q.q1_historical_success_rate)}
          <small> / ${num(q.q1_total_launches)} launches</small></div></div>
        <div class="card"><h3>Launches (Last 5 min)</h3>
          <div class="metric">${num(q.q2_launches_last_5_minutes)}</div></div>
        <div class="card"><h3>Success Rate (Last 5 min)</h3>
          <div class="metric ${anomaly ? "err" : "ok"}">${pct(q.q2_success_rate_last_5_minutes)}</div></div>
        <div class="card"><h3>Speed Latency</h3>
          <div class="metric">${num(speed.last_latency_ms)} <small>ms</small></div></div>
      `;

      // Year chart
      const byYear = batch.by_year || {};
      const years = Object.keys(byYear).sort();
      const totals = years.map(y => byYear[y].total || 0);
      const succ = years.map(y => byYear[y].success || 0);
      if (yearChart) yearChart.destroy();
      yearChart = new Chart(document.getElementById("yearChart"), {
        type: "bar",
        data: {
          labels: years,
          datasets: [
            { label: "Total", data: totals, backgroundColor: "#5b8cff88" },
            { label: "Success", data: succ, backgroundColor: "#3dd68c88" }
          ]
        },
        options: { responsive: true, plugins: { legend: { labels: { color: "#c9d6f0" } } },
          scales: { x: { ticks: { color: "#8b9bb8" } }, y: { ticks: { color: "#8b9bb8" } } } }
      });

      // Window chart
      const wins = speed.windows || {};
      const wLabels = Object.keys(wins);
      const wCounts = wLabels.map(k => (wins[k].event_count || 0));
      if (windowChart) windowChart.destroy();
      windowChart = new Chart(document.getElementById("windowChart"), {
        type: "bar",
        data: {
          labels: wLabels,
          datasets: [{ label: "Events in window", data: wCounts, backgroundColor: "#f0c14b99" }]
        },
        options: { responsive: true, plugins: { legend: { labels: { color: "#c9d6f0" } } },
          scales: { x: { ticks: { color: "#8b9bb8" } }, y: { ticks: { color: "#8b9bb8" } } } }
      });

      // Rocket table
      const rockets = batch.by_rocket || {};
      let rows = Object.entries(rockets).map(([k,v]) =>
        `<tr><td>${k}</td><td>${v.total}</td><td>${v.success}</td><td>${pct(v.success_rate)}</td></tr>`
      ).join("");
      document.getElementById("rocketTable").innerHTML =
        `<table><tr><th>Rocket</th><th>Total</th><th>Success</th><th>Rate</th></tr>${rows}</table>`;

      document.getElementById("trend").innerHTML = `
        <div>Historical: <b>${pct(trend.historical_success_rate)}</b></div>
        <div>Recent 5m: <b>${pct(trend.recent_5m_success_rate)}</b>
          (n=${num(trend.recent_5m_event_count)})</div>
        <div>Δ success rate: <b>${trend.delta_success_rate == null ? "—" : trend.delta_success_rate}</b></div>
        <p style="margin-top:.8rem">${trend.interpretation || ""}</p>
      `;

      const top = q.q2_top_rockets_last_5_minutes || [];
      document.getElementById("topRecent").innerHTML = top.length
        ? `<table><tr><th>Rocket</th><th>Count</th></tr>${
            top.map(t => `<tr><td>${t.rocket}</td><td>${t.count}</td></tr>`).join("")
          }</table>`
        : "<div class='sub'>No recent window data yet — start the producer + speed layer.</div>";
    }
    refresh();
    setInterval(refresh, 3000);
  </script>
</body>
</html>
"""


@app.get("/health")
def health():
    return jsonify({"status": "ok", "mode": settings.MODE, "project": settings.PROJECT_NAME})


@app.get("/api/batch")
def api_batch():
    data = load_batch_views()
    if not data:
        return jsonify({"error": "batch view not available"}), 404
    return jsonify(data)


@app.get("/api/speed")
def api_speed():
    data = load_speed_views()
    if not data:
        return jsonify({"error": "speed view not available"}), 404
    return jsonify(data)


@app.get("/api/serving")
def api_serving():
    return jsonify(merge_views())


@app.get("/api/questions")
def api_questions():
    merged = merge_views()
    return jsonify(merged.get("real_time_questions", {}))


@app.get("/api/metrics")
def api_metrics():
    batch = load_batch_views() or {}
    speed = load_speed_views() or {}
    return jsonify(
        {
            "batch_records": (batch.get("compute") or {}).get("records"),
            "batch_seconds": (batch.get("compute") or {}).get("seconds"),
            "batch_mode": (batch.get("compute") or {}).get("mode"),
            "speed_processed": speed.get("processed_total"),
            "speed_latency_ms": speed.get("last_latency_ms"),
            "speed_buffer": speed.get("events_in_buffer"),
        }
    )


@app.get("/")
def dashboard():
    return render_template_string(DASHBOARD_HTML)


def main():
    logger.info(
        "Serving layer on http://%s:%s (mode=%s)",
        settings.SERVING_HOST,
        settings.SERVING_PORT,
        settings.MODE,
    )
    # Ensure a merge snapshot exists
    merge_views()
    app.run(host=settings.SERVING_HOST, port=settings.SERVING_PORT, debug=False, threaded=True)


if __name__ == "__main__":
    main()
