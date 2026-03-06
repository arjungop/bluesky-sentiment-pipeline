#!/usr/bin/env python3
"""
Superset Auto-Setup — Bluesky Stream Intelligence
--------------------------------------------------
Configures Apache Superset (http://localhost:8088) end-to-end:
  1  Database connection  ->  postgres-airflow  (bluesky_sentiment)
  2  Dataset pointing to bluesky_sentiment
  3  12 charts covering sentiment, tech domains, ingestion metrics
  4  Dashboard: "Bluesky Stream Intelligence"

Usage:
    python3 big_data_analytics/superset_setup.py
"""

import json
import logging
import sys
import time

import requests

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
BASE = "http://localhost:8088"
USER = "admin"
PASS = "admin"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

session = requests.Session()


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------
def _csrf_token() -> str:
    r = session.get(f"{BASE}/api/v1/security/csrf_token/")
    r.raise_for_status()
    return r.json()["result"]


def login() -> None:
    log.info("Authenticating with Superset at %s ...", BASE)
    r = session.post(
        f"{BASE}/api/v1/security/login",
        json={"username": USER, "password": PASS, "provider": "db"},
    )
    r.raise_for_status()
    token = r.json()["access_token"]
    session.headers.update(
        {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    )
    session.headers["X-CSRFToken"] = _csrf_token()
    log.info("Authentication successful.")


def get_current_user_id() -> int:
    """Return the id of the currently authenticated user (for dashboard ownership)."""
    r = session.get(f"{BASE}/api/v1/me/")
    if r.ok:
        uid = r.json().get("result", {}).get("id")
        if uid:
            return uid
    log.warning("Could not retrieve current user id; defaulting to 1.")
    return 1


# ---------------------------------------------------------------------------
# Database  (paginated lookup to handle >20 existing databases)
# ---------------------------------------------------------------------------
def upsert_database() -> int:
    """Return the ID of the 'Bluesky Analytics' database, creating it if absent."""
    db_name = "Bluesky Analytics"

    page = 0
    while True:
        r = session.get(f"{BASE}/api/v1/database/", params={"page": page, "page_size": 100})
        if not r.ok:
            break
        payload = r.json()
        for db in payload.get("result", []):
            if db.get("database_name") == db_name:
                log.info("Database already registered  id=%s", db["id"])
                return db["id"]
        # stop when we've consumed all pages
        if len(payload.get("result", [])) < 100:
            break
        page += 1

    log.info("Registering database connection ...")
    payload = {
        "database_name":    db_name,
        "sqlalchemy_uri":   "postgresql+psycopg2://airflow:airflow@postgres-airflow:5432/airflow",
        "expose_in_sqllab": True,
        "allow_run_async":  True,
        "allow_dml":        False,
        "allow_ctas":       False,
        "allow_cvas":       False,
        "extra": json.dumps({
            "metadata_params": {},
            "engine_params":   {},
            "schemas_allowed_for_file_upload": [],
        }),
    }
    r = session.post(f"{BASE}/api/v1/database/", json=payload)
    if r.status_code in (200, 201):
        db_id = r.json()["id"]
        log.info("Database registered  id=%s", db_id)
        return db_id

    log.error("Database registration failed: %s  %s", r.status_code, r.text[:400])
    r.raise_for_status()
    return -1


# ---------------------------------------------------------------------------
# Dataset  (paginated lookup to handle >20 existing datasets)
# ---------------------------------------------------------------------------
def upsert_dataset(db_id: int) -> int:
    """Return the ID of the bluesky_sentiment dataset, creating it if absent."""
    page = 0
    while True:
        r = session.get(f"{BASE}/api/v1/dataset/", params={"page": page, "page_size": 100})
        if not r.ok:
            break
        payload = r.json()
        for ds in payload.get("result", []):
            if ds.get("table_name") == "bluesky_sentiment":
                log.info("Dataset already registered  id=%s", ds["id"])
                return ds["id"]
        if len(payload.get("result", [])) < 100:
            break
        page += 1

    log.info("Creating dataset bluesky_sentiment ...")
    payload = {
        "database":   db_id,
        "schema":     "public",
        "table_name": "bluesky_sentiment",
    }
    r = session.post(f"{BASE}/api/v1/dataset/", json=payload)
    if r.status_code in (200, 201):
        ds_id = r.json()["id"]
        log.info("Dataset created  id=%s", ds_id)
        return ds_id

    log.error("Dataset creation failed: %s  %s", r.status_code, r.text[:400])
    r.raise_for_status()
    return -1


# ---------------------------------------------------------------------------
# Chart factory
# ---------------------------------------------------------------------------
def _make_chart(name: str, viz: str, ds_id: int, params: dict) -> int:
    payload = {
        "slice_name":      name,
        "viz_type":        viz,
        "datasource_id":   ds_id,
        "datasource_type": "table",
        "params":          json.dumps(params),
    }
    r = session.post(f"{BASE}/api/v1/chart/", json=payload)
    if r.status_code in (200, 201):
        cid = r.json()["id"]
        log.info("  Chart created  %-50s  id=%s", repr(name), cid)
        return cid
    log.warning("  Chart FAILED   %-50s  %s  %s", repr(name), r.status_code, r.text[:200])
    return -1


# ---------------------------------------------------------------------------
# All charts — returns {chart_index: chart_id} dict (index is preserved regardless
# of failures so that the dashboard layout always places charts in correct slots)
# ---------------------------------------------------------------------------
def build_charts(ds_id: int) -> dict:
    ids: dict = {}

    def make(idx: int, name: str, viz: str, params: dict) -> None:
        cid = _make_chart(name, viz, ds_id, params)
        if cid > 0:
            ids[idx] = cid

    log.info("Building charts ...")

    # ── KPI 0: Total Posts Analyzed ──────────────────────────────────────
    make(0, "Total Posts Analyzed", "big_number_total", {
        "metric": {
            "aggregate": "COUNT", "expressionType": "SIMPLE",
            "label": "Posts", "column": {"column_name": "id"},
        },
        "subheader": "posts processed by the pipeline",
    })

    # ── KPI 1: Avg Sentiment Score ───────────────────────────────────────
    make(1, "Avg Sentiment Score", "big_number_total", {
        "metric": {
            "aggregate": "AVG", "expressionType": "SIMPLE",
            "label": "Avg Sentiment", "column": {"column_name": "sentiment_score"},
        },
        "subheader": "RoBERTa + slang hybrid  [ -1.0 ... +1.0 ]",
    })

    # ── KPI 2: Avg Model Confidence ──────────────────────────────────────
    make(2, "Avg Model Confidence", "big_number_total", {
        "metric": {
            "aggregate": "AVG", "expressionType": "SIMPLE",
            "label": "Confidence", "column": {"column_name": "sentiment_confidence"},
        },
        "subheader": "avg RoBERTa softmax confidence",
    })

    # ── KPI 3: Positive % ────────────────────────────────────────────────
    make(3, "Positive Signal %", "big_number_total", {
        "metric": {
            "expressionType": "SQL",
            "sqlExpression": (
                "100.0 * COUNT(*) FILTER (WHERE sentiment_category = 'positive') "
                "/ NULLIF(COUNT(*), 0)"
            ),
            "label": "Positive %",
        },
        "subheader": "share of positive posts",
    })

    # ── Chart 4: Sentiment Score Over Time ───────────────────────────────
    make(4, "Sentiment Score Over Time", "echarts_timeseries_line", {
        "x_axis":          "processed_at",
        "time_grain_sqla": "PT1M",
        "metrics": [{
            "aggregate": "AVG", "column": {"column_name": "sentiment_score"},
            "expressionType": "SIMPLE", "label": "Avg Sentiment Score",
        }],
        "groupby":       [],
        "row_limit":     50000,
        "rich_tooltip":  True,
        "zoomable":      True,
        "show_legend":   True,
        "smooth":        True,
        "markerEnabled": True,
        "markerSize":    4,
    })

    # ── Chart 5: Stacked Sentiment Distribution ───────────────────────────
    # stackedStyle replaces the old boolean "stack" param (Superset 3.x)
    make(5, "Sentiment Distribution Over Time", "echarts_timeseries_bar", {
        "x_axis":          "processed_at",
        "time_grain_sqla": "PT5M",
        "metrics": [
            {
                "expressionType": "SQL",
                "sqlExpression":  "SUM(CASE WHEN sentiment_category='positive' THEN 1 ELSE 0 END)",
                "label": "Positive",
            },
            {
                "expressionType": "SQL",
                "sqlExpression":  "SUM(CASE WHEN sentiment_category='negative' THEN 1 ELSE 0 END)",
                "label": "Negative",
            },
            {
                "expressionType": "SQL",
                "sqlExpression":  "SUM(CASE WHEN sentiment_category='neutral' THEN 1 ELSE 0 END)",
                "label": "Neutral",
            },
        ],
        "groupby":      [],
        "stackedStyle": "stack",   # correct Superset 3.x param (not boolean "stack")
        "row_limit":    50000,
        "show_legend":  True,
    })

    # ── Chart 6: Sentiment Category Donut ────────────────────────────────
    make(6, "Sentiment Category Breakdown", "pie", {
        "metric": {
            "aggregate": "COUNT", "expressionType": "SIMPLE",
            "label": "Posts", "column": {"column_name": "id"},
        },
        "groupby":     ["sentiment_category"],
        "row_limit":   10,
        "donut":       True,
        "show_legend": True,
        "show_labels": True,
        "label_type":  "key_percent",
    })

    # ── Chart 7: Posts by Tech Category ──────────────────────────────────
    # echarts_bar with bar_orientation horizontal (Superset 3.x formData key)
    make(7, "Posts by Tech Domain", "echarts_bar", {
        "metrics": [{
            "aggregate": "COUNT", "column": {"column_name": "id"},
            "expressionType": "SIMPLE", "label": "Posts",
        }],
        "groupby":          ["tech_category"],
        "columns":          [],
        "row_limit":        20,
        "order_desc":       True,
        "show_legend":      False,
        "bar_stacked":      False,
        "orientation":      "horizontal",
        "x_axis_title":     "Tech Category",
        "y_axis_title":     "Post Count",
    })

    # ── Chart 8: Sentiment Polarity by Tech Category ──────────────────────
    make(8, "Sentiment Polarity by Tech Domain", "echarts_bar", {
        "metrics": [{
            "aggregate": "AVG", "column": {"column_name": "sentiment_score"},
            "expressionType": "SIMPLE", "label": "Avg Sentiment",
        }],
        "groupby":      ["tech_category"],
        "columns":      [],
        "row_limit":    20,
        "order_desc":   True,
        "show_legend":  False,
        "bar_stacked":  False,
        "orientation":  "horizontal",
        "x_axis_title": "Tech Category",
        "y_axis_title": "Avg Sentiment Score",
    })

    # ── Chart 9: Top Hashtags by Volume ──────────────────────────────────
    make(9, "Top Hashtags by Volume", "echarts_bar", {
        "metrics": [{
            "aggregate": "COUNT", "column": {"column_name": "id"},
            "expressionType": "SIMPLE", "label": "Posts",
        }],
        "groupby":      ["primary_hashtag"],
        "columns":      [],
        "row_limit":    20,
        "order_desc":   True,
        "show_legend":  False,
        "bar_stacked":  False,
        "orientation":  "vertical",
    })

    # ── Chart 10: Slang Boost vs Model Score ─────────────────────────────
    make(10, "Slang Boost vs Model Score", "echarts_timeseries_line", {
        "x_axis":          "processed_at",
        "time_grain_sqla": "PT5M",
        "metrics": [
            {
                "aggregate": "AVG", "column": {"column_name": "slang_boost"},
                "expressionType": "SIMPLE", "label": "Avg Slang Boost",
            },
            {
                "aggregate": "AVG", "column": {"column_name": "model_score"},
                "expressionType": "SIMPLE", "label": "Avg Model Score",
            },
        ],
        "groupby":      [],
        "row_limit":    50000,
        "rich_tooltip": True,
        "show_legend":  True,
    })

    # ── Chart 11: Latest Posts Table ──────────────────────────────────────
    make(11, "Latest Analyzed Posts", "table", {
        "metrics":      [],
        "groupby":      [],
        "all_columns":  [
            "processed_at", "text", "sentiment_category", "sentiment_score",
            "sentiment_confidence", "tech_category", "primary_hashtag",
        ],
        "order_by_cols":          [["processed_at", False]],
        "row_limit":              100,
        "include_search":         True,
        "page_length":            25,
        "table_timestamp_format": "YYYY-MM-DD HH:mm:ss",
    })

    log.info("Charts complete: %d / 12 successful.", len(ids))
    return ids


# ---------------------------------------------------------------------------
# Dashboard layout
# ---------------------------------------------------------------------------
def _chart_node(col_id: str, chart_id: int, chart_name: str,
                row_id: str, width: int, height: int) -> dict:
    return {
        "type": "CHART", "id": col_id, "children": [],
        "parents": [row_id, "GRID_ID", "ROOT_ID"],
        "meta": {
            "chartId":   chart_id,
            "sliceName": chart_name,
            "width":     width,
            "height":    height,
        },
    }


def _row_node(row_id: str, col_ids: list) -> dict:
    return {
        "type":    "ROW",
        "id":      row_id,
        "children": col_ids,
        "parents": ["GRID_ID", "ROOT_ID"],
        "meta":    {"background": "BACKGROUND_TRANSPARENT"},
    }


def build_dashboard(chart_ids: dict, owner_id: int) -> int:
    """
    Grid layout (24 cols):
      Row 0  KPI    : 4 x big_number  (charts 0-3)   w=6,  h=4
      Row 1  Main   : sentiment line  (chart 4)       w=24, h=8
      Row 2  Dist   : stacked bar w=14 + donut w=10   (charts 5-6) h=8
      Row 3  Tech   : posts-bar w=12 + polarity w=12  (charts 7-8) h=8
      Row 4  Hash   : hashtags w=12 + slang w=12      (charts 9-10) h=8
      Row 5  Table  : latest-posts                    (chart 11)   w=24, h=10
    """
    NAMES = [
        "Total Posts Analyzed",          # 0
        "Avg Sentiment Score",           # 1
        "Avg Model Confidence",          # 2
        "Positive Signal %",             # 3
        "Sentiment Score Over Time",     # 4
        "Sentiment Distribution Over Time", # 5
        "Sentiment Category Breakdown",  # 6
        "Posts by Tech Domain",          # 7
        "Sentiment Polarity by Tech Domain", # 8
        "Top Hashtags by Volume",        # 9
        "Slang Boost vs Model Score",    # 10
        "Latest Analyzed Posts",         # 11
    ]

    # Each row: (list-of-chart-indices, list-of-widths, height)
    ROWS = [
        ([0, 1, 2, 3],  [6,  6,  6,  6],  4),
        ([4],           [24],              8),
        ([5, 6],        [14, 10],          8),
        ([7, 8],        [12, 12],          8),
        ([9, 10],       [12, 12],          8),
        ([11],          [24],              10),
    ]

    pos = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID":   {"type": "ROOT",   "id": "ROOT_ID",   "children": ["GRID_ID"], "parents": []},
        "GRID_ID":   {"type": "GRID",   "id": "GRID_ID",   "children": [],          "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "Bluesky Stream Intelligence"}},
    }

    all_row_ids: list = []
    for ri, (chart_indices, widths, height) in enumerate(ROWS):
        row_id  = f"ROW-{ri}"
        col_ids: list = []
        for ci, (chart_idx, width) in enumerate(zip(chart_indices, widths)):
            # Use dict.get() so missing (failed) charts are simply skipped; indices
            # remain stable regardless of how many charts failed (issue #3 fix).
            cid = chart_ids.get(chart_idx)
            if cid is None:
                continue
            col_id = f"CHART-{ri}-{ci}"
            name   = NAMES[chart_idx] if chart_idx < len(NAMES) else ""
            pos[col_id] = _chart_node(col_id, cid, name, row_id, width, height)
            col_ids.append(col_id)
        if col_ids:
            pos[row_id] = _row_node(row_id, col_ids)
            all_row_ids.append(row_id)

    pos["GRID_ID"]["children"] = all_row_ids

    payload = {
        "dashboard_title": "Bluesky Stream Intelligence",
        "published":        True,
        "position_json":    json.dumps(pos),
        "json_metadata": json.dumps({
            "color_scheme":                "bnbColors",
            "expanded_slices":             {},
            "refresh_frequency":           30,
            "timed_refresh_immune_slices": [],
            "label_colors":                {},
            "native_filter_configuration": [],
            "cross_filters_enabled":       True,
            "default_filters":             "{}",
        }),
        "owners": [owner_id],   # must be non-empty; pass authenticated user's id
    }

    log.info("Creating dashboard ...")
    r = session.post(f"{BASE}/api/v1/dashboard/", json=payload)
    if r.status_code in (200, 201):
        did = r.json()["id"]
        log.info("Dashboard created  id=%s", did)
        log.info("URL: %s/superset/dashboard/%s/", BASE, did)
        return did

    log.error("Dashboard creation failed: %s  %s", r.status_code, r.text[:400])
    return -1


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> None:
    sep = "=" * 64
    log.info(sep)
    log.info("Superset Auto-Setup  --  Bluesky Stream Intelligence")
    log.info(sep)

    for attempt in range(1, 7):
        try:
            login()
            break
        except Exception as exc:
            log.warning("Login attempt %d/6 failed: %s", attempt, exc)
            if attempt == 6:
                log.error("Cannot reach Superset at %s. Aborting.", BASE)
                sys.exit(1)
            time.sleep(10)

    owner_id = get_current_user_id()

    db_id = upsert_database()
    if db_id < 0:
        log.error("Database setup failed. Aborting.")
        sys.exit(1)

    ds_id = upsert_dataset(db_id)
    if ds_id < 0:
        log.error("Dataset setup failed. Aborting.")
        sys.exit(1)

    chart_ids = build_charts(ds_id)
    if not chart_ids:
        log.error("No charts were created. Aborting.")
        sys.exit(1)

    did = build_dashboard(chart_ids, owner_id)
    if did < 0:
        log.error("Dashboard creation failed. Aborting.")
        sys.exit(1)

    log.info(sep)
    log.info("Setup complete.")
    log.info("Dashboard  : %s/superset/dashboard/%s/", BASE, did)
    log.info("All charts : %s/chart/list/", BASE)
    log.info("Credentials: %s / %s", USER, PASS)
    log.info(sep)


if __name__ == "__main__":
    main()
