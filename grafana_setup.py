#!/usr/bin/env python3
"""
Grafana Dashboard Auto-Setup
------------------------------
Configures Grafana (http://localhost:3000) with:
  1. Prometheus datasource
  2. Bluesky Tech Sentiment pipeline monitoring dashboard

Usage:
    source /Users/gopal/BDA_Proj/venv/bin/activate
    python3 big_data_analytics/grafana_setup.py
"""

import json
import sys
import time
import requests
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(message)s")
log = logging.getLogger(__name__)

BASE  = "http://localhost:3000"
USER  = "admin"
PASS  = "admin"

session = requests.Session()
session.auth = (USER, PASS)
session.headers.update({"Content-Type": "application/json"})


# ---------------------------------------------------------------------------
# Datasource
# ---------------------------------------------------------------------------
def add_prometheus_ds() -> str:
    log.info("📡 Adding Prometheus datasource...")
    payload = {
        "name":      "Prometheus",
        "type":      "prometheus",
        "url":       "http://prometheus:9090",
        "access":    "proxy",
        "isDefault": True,
    }
    r = session.post(f"{BASE}/api/datasources", json=payload)
    if r.status_code in (200, 201):
        uid = r.json().get("datasource", {}).get("uid") or r.json().get("id")
        log.info(f"✅ Prometheus datasource created  uid={uid}")
        return str(uid)
    if r.status_code == 409:
        # Already exists
        r2 = session.get(f"{BASE}/api/datasources/name/Prometheus")
        if r2.ok:
            uid = r2.json().get("uid") or str(r2.json().get("id"))
            log.info(f"ℹ️  Datasource already exists  uid={uid}")
            return uid
    r.raise_for_status()
    return "prometheus"


# ---------------------------------------------------------------------------
# Dashboard
# ---------------------------------------------------------------------------
def build_dashboard(ds_uid: str) -> dict:
    def ts_panel(pid, title, targets, grid_x, grid_y, grid_w=12, grid_h=8, unit="short"):
        return {
            "id":    pid,
            "type":  "timeseries",
            "title": title,
            "gridPos": {"x": grid_x, "y": grid_y, "w": grid_w, "h": grid_h},
            "datasource": {"type": "prometheus", "uid": ds_uid},
            "fieldConfig": {
                "defaults": {
                    "unit": unit,
                    "custom": {
                        "lineWidth": 2,
                        "fillOpacity": 10,
                        "gradientMode": "opacity",
                        "spanNulls": True,
                    },
                    "thresholds": {
                        "mode": "absolute",
                        "steps": [
                            {"color": "green", "value": None},
                            {"color": "yellow", "value": 0.8},
                            {"color": "red",    "value": 0.95},
                        ],
                    },
                },
                "overrides": [],
            },
            "options": {
                "tooltip": {"mode": "multi", "sort": "none"},
                "legend":  {"displayMode": "list", "placement": "bottom"},
            },
            "targets": targets,
        }

    def stat_panel(pid, title, expr, grid_x, grid_y, unit="short", color="blue"):
        return {
            "id":    pid,
            "type":  "stat",
            "title": title,
            "gridPos": {"x": grid_x, "y": grid_y, "w": 6, "h": 4},
            "datasource": {"type": "prometheus", "uid": ds_uid},
            "fieldConfig": {
                "defaults": {
                    "unit": unit,
                    "color": {"mode": "fixed", "fixedColor": color},
                    "thresholds": {"mode": "absolute",
                                   "steps": [{"color": color, "value": None}]},
                },
                "overrides": [],
            },
            "options": {"reduceOptions": {"calcs": ["lastNotNull"]},
                        "orientation": "auto", "textMode": "auto",
                        "colorMode": "background", "graphMode": "area"},
            "targets": [{
                "datasource": {"type": "prometheus", "uid": ds_uid},
                "expr": expr,
                "legendFormat": title,
                "refId": "A",
            }],
        }

    def prometheus_target(expr, legend, ref="A"):
        return {
            "datasource": {"type": "prometheus", "uid": ds_uid},
            "expr":         expr,
            "legendFormat": legend,
            "refId":        ref,
            "interval":     "",
        }

    panels = [
        # ── Row 1: KPI Stats ─────────────────────────────────────────────
        stat_panel(1,  "Total Messages Sent",
                   "kafka_messages_sent_total", 0,  0, "none", "green"),
        stat_panel(2,  "Total Posts Received",
                   "posts_received_total",       6,  0, "none", "blue"),
        stat_panel(3,  "Kafka Send Failures",
                   "kafka_send_failures_total",  12, 0, "none", "red"),
        stat_panel(4,  "Filter Rate (last 5m)",
                   "100 * rate(posts_filtered_total[5m]) / (rate(posts_received_total[5m]) + 0.0001)",
                   18, 0, "percent", "orange"),

        # ── Row 2: Throughput time-series ───────────────────────────────
        ts_panel(5, "Kafka Messages Sent / sec",
                 [prometheus_target("rate(kafka_messages_sent_total[1m])", "sent/sec")],
                 0, 4, grid_w=12, grid_h=8),

        ts_panel(6, "Posts Received vs Filtered / sec",
                 [
                     prometheus_target("rate(posts_received_total[1m])",  "received/sec", "A"),
                     prometheus_target("rate(posts_filtered_total[1m])",  "filtered/sec", "B"),
                 ],
                 12, 4, grid_w=12, grid_h=8),

        # ── Row 3: Latency ───────────────────────────────────────────────
        ts_panel(7, "Ingestion Latency (p50 / p95 / p99)",
                 [
                     prometheus_target(
                         "histogram_quantile(0.50, rate(ingestion_latency_seconds_bucket[5m]))",
                         "p50", "A"),
                     prometheus_target(
                         "histogram_quantile(0.95, rate(ingestion_latency_seconds_bucket[5m]))",
                         "p95", "B"),
                     prometheus_target(
                         "histogram_quantile(0.99, rate(ingestion_latency_seconds_bucket[5m]))",
                         "p99", "C"),
                 ],
                 0, 12, grid_w=12, grid_h=8, unit="s"),

        ts_panel(8, "Error Rate (Kafka failures / sec)",
                 [prometheus_target("rate(kafka_send_failures_total[1m])", "errors/sec")],
                 12, 12, grid_w=12, grid_h=8),

        # ── Row 4: Spark ─────────────────────────────────────────────────
        ts_panel(9, "Spark — Active Workers",
                 [prometheus_target(
                     "metrics_master_aliveWorkers_Value",
                     "alive workers")],
                 0, 20, grid_w=8, grid_h=6),

        ts_panel(10, "Spark — Running Apps",
                 [prometheus_target(
                     "metrics_master_apps_Value",
                     "running apps")],
                 8, 20, grid_w=8, grid_h=6),

        ts_panel(11, "Pipeline Throughput (sent vs received)",
                 [
                     prometheus_target("rate(kafka_messages_sent_total[2m])",  "kafka sent/s",  "A"),
                     prometheus_target("rate(posts_received_total[2m])", "firehose posts/s", "B"),
                 ],
                 16, 20, grid_w=8, grid_h=6),
    ]

    return {
        "uid":           "bluesky-tech-sentiment",
        "title":         "Bluesky Tech Sentiment — Pipeline Monitoring",
        "description":   "Real-time monitoring of Bluesky ingestion, Kafka throughput, and Spark processing",
        "tags":          ["bluesky", "kafka", "spark", "sentiment", "tech"],
        "timezone":      "browser",
        "schemaVersion": 39,
        "version":       1,
        "refresh":       "10s",
        "time":          {"from": "now-1h", "to": "now"},
        "panels":        panels,
        "templating":    {"list": []},
        "annotations":   {"list": []},
    }


def push_dashboard(ds_uid: str):
    log.info("🎨 Pushing dashboard to Grafana...")
    dashboard = build_dashboard(ds_uid)
    payload = {
        "dashboard": dashboard,
        "folderId":  0,
        "overwrite": True,
        "message":   "Auto-provisioned by grafana_setup.py",
    }
    r = session.post(f"{BASE}/api/dashboards/db", json=payload)
    if r.status_code in (200, 201):
        slug = r.json().get("slug", "")
        uid  = r.json().get("uid", "")
        log.info(f"✅ Dashboard pushed  uid={uid}")
        log.info(f"🌐 Open: {BASE}/d/{uid}/bluesky-tech-sentiment")
        return uid
    log.error(f"❌ Dashboard push failed: {r.status_code} {r.text[:400]}")
    return None


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    log.info("=" * 60)
    log.info("Grafana Auto-Setup — Bluesky Pipeline Monitoring")
    log.info("=" * 60)

    for attempt in range(5):
        try:
            r = session.get(f"{BASE}/api/health")
            r.raise_for_status()
            log.info("✅ Grafana is reachable")
            break
        except Exception as e:
            log.warning(f"Attempt {attempt+1}/5: Grafana not ready — {e}")
            if attempt < 4:
                time.sleep(6)
            else:
                log.error("❌ Cannot reach Grafana at localhost:3000. Is it running?")
                sys.exit(1)

    ds_uid = add_prometheus_ds()
    push_dashboard(ds_uid)

    log.info("\n✅ Grafana setup complete!")
    log.info(f"   Dashboard : {BASE}/d/bluesky-tech-sentiment/")
    log.info(f"   Credentials: admin / admin")


if __name__ == "__main__":
    main()
