#!/usr/bin/env python3
"""
Bluesky Stream Intelligence — Complete Dashboard (v3)
Logically organized sections, clean visuals, no washed-out transparency.
"""
import json, os

PG = {"type": "postgres", "uid": "postgres-analytics"}
PR = {"type": "prometheus", "uid": "prometheus"}

# ──────────────────────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────────────────────
def row(id, title, y):
    return {"collapsed": False, "gridPos": {"h": 1, "w": 24, "x": 0, "y": y},
            "id": id, "title": title, "type": "row"}

def stat(id, title, sql, gp, color="#388bfd", decimals=0, unit="short",
         thresholds=None, no_value="0", graph_mode="none"):
    if thresholds is None:
        thresholds = {"mode": "absolute", "steps": [{"color": color, "value": None}]}
    return {
        "datasource": PG,
        "fieldConfig": {
            "defaults": {
                "color": {"fixedColor": color, "mode": "fixed"},
                "decimals": decimals, "mappings": [], "unit": unit,
                "thresholds": thresholds, "noValue": no_value
            }, "overrides": []
        },
        "gridPos": gp, "id": id,
        "options": {
            "colorMode": "background", "graphMode": graph_mode,
            "justifyMode": "center", "orientation": "auto",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "text": {"titleSize": 11, "valueSize": 26}, "textMode": "value_and_name"
        },
        "targets": [{"datasource": PG, "format": "table", "rawQuery": True,
                     "rawSql": sql, "refId": "A"}],
        "title": title, "type": "stat"
    }

def timeseries(id, title, sql, gp, overrides=None, fill=20, line_width=2,
               y_label="", smooth=True, description=""):
    interp = "smooth" if smooth else "linear"
    panel = {
        "datasource": PG,
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "palette-classic"},
                "custom": {
                    "axisBorderShow": True, "axisCenteredZero": False,
                    "axisColorMode": "text", "axisLabel": y_label,
                    "axisPlacement": "auto", "barAlignment": 0,
                    "drawStyle": "line", "fillOpacity": fill,
                    "gradientMode": "scheme",
                    "hideFrom": {"legend": False, "tooltip": False, "viz": False},
                    "insertNulls": False, "lineInterpolation": interp,
                    "lineWidth": line_width, "pointSize": 5,
                    "scaleDistribution": {"type": "linear"},
                    "showPoints": "auto", "spanNulls": False,
                    "stacking": {"group": "A", "mode": "none"},
                    "thresholdsStyle": {"mode": "off"}
                },
                "mappings": [], "unit": "short",
                "thresholds": {"mode": "absolute", "steps": [{"color": "green", "value": None}]}
            },
            "overrides": overrides or []
        },
        "gridPos": gp, "id": id,
        "options": {
            "legend": {"calcs": ["sum", "mean", "max", "last"], "displayMode": "table",
                       "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"}
        },
        "targets": [{"datasource": PG, "format": "time_series", "rawQuery": True,
                     "rawSql": sql, "refId": "A"}],
        "title": title, "type": "timeseries"
    }
    if description:
        panel["description"] = description
    return panel

def barchart(id, title, sql, gp, color="#388bfd", orientation="vertical",
             stacking="none", overrides=None, show_value="auto",
             x_rot=-35, description="", fill=80, bar_radius=0.15,
             y_label="", x_label=""):
    panel = {
        "datasource": PG,
        "fieldConfig": {
            "defaults": {
                "color": {"fixedColor": color, "mode": "fixed"},
                "custom": {
                    "axisBorderShow": True, "axisColorMode": "text",
                    "axisLabel": y_label,
                    "axisPlacement": "auto", "fillOpacity": fill,
                    "gradientMode": "scheme",
                    "hideFrom": {"legend": False, "tooltip": False, "viz": False},
                    "lineWidth": 1, "scaleDistribution": {"type": "linear"},
                    "thresholdsStyle": {"mode": "off"}
                },
                "mappings": [],
                "thresholds": {"mode": "absolute", "steps": [{"color": color, "value": None}]},
                "unit": "short"
            },
            "overrides": overrides or []
        },
        "gridPos": gp, "id": id,
        "options": {
            "barRadius": bar_radius, "barWidth": 0.75, "fullHighlight": True,
            "groupWidth": 0.7,
            "legend": {"displayMode": "table", "placement": "bottom",
                       "showLegend": True,
                       "calcs": ["sum", "mean", "max"] if stacking != "none" else ["sum"]},
            "orientation": orientation, "showValue": show_value,
            "stacking": stacking, "tooltip": {"mode": "multi", "sort": "desc"},
            "xTickLabelRotation": x_rot, "xTickLabelSpacing": 0,
            "xTickLabelMaxLength": 20
        },
        "targets": [{"datasource": PG, "format": "table", "rawQuery": True,
                     "rawSql": sql, "refId": "A"}],
        "title": title, "type": "barchart"
    }
    if description:
        panel["description"] = description
    return panel

def donut(id, title, sql, gp, overrides=None, description=""):
    panel = {
        "datasource": PG,
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "palette-classic"},
                "custom": {"hideFrom": {"legend": False, "tooltip": False, "viz": False}},
                "mappings": [], "unit": "short"
            },
            "overrides": overrides or []
        },
        "gridPos": gp, "id": id,
        "options": {
            "displayLabels": ["percent", "name"],
            "legend": {"displayMode": "table", "placement": "right", "showLegend": True,
                       "values": ["value", "percent"]},
            "pieType": "donut", "tooltip": {"mode": "single", "sort": "none"},
            "reduceOptions": {"calcs": ["sum"], "fields": "", "values": False}
        },
        "targets": [{"datasource": PG, "format": "table", "rawQuery": True,
                     "rawSql": sql, "refId": "A"}],
        "title": title, "type": "piechart"
    }
    if description:
        panel["description"] = description
    return panel

def table_panel(id, title, sql, gp, overrides=None, sort_by=None, description="",
                footer=False):
    panel = {
        "datasource": PG,
        "fieldConfig": {
            "defaults": {
                "color": {"mode": "thresholds"},
                "custom": {"align": "left", "cellOptions": {"type": "auto"},
                           "filterable": True, "inspect": False},
                "mappings": [],
                "thresholds": {"mode": "absolute", "steps": [{"color": "green", "value": None}]}
            },
            "overrides": overrides or []
        },
        "gridPos": gp, "id": id,
        "options": {
            "cellHeight": "sm",
            "footer": {"countRows": footer, "fields": "", "reducer": ["sum"], "show": footer},
            "showHeader": True,
            "sortBy": sort_by or [{"desc": True, "displayName": "processed_at"}]
        },
        "targets": [{"datasource": PG, "format": "table", "rawQuery": True,
                     "rawSql": sql, "refId": "A"}],
        "title": title, "type": "table"
    }
    if description:
        panel["description"] = description
    return panel

# Reusable colour overrides
SENT_OVERRIDES = [
    {"matcher": {"id": "byName", "options": "Positive"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#3fb950", "mode": "fixed"}}]},
    {"matcher": {"id": "byName", "options": "Neutral"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#58a6ff", "mode": "fixed"}}]},
    {"matcher": {"id": "byName", "options": "Negative"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#f85149", "mode": "fixed"}}]},
]
SENT_DONUT_OVERRIDES = [
    {"matcher": {"id": "byName", "options": "positive"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#3fb950", "mode": "fixed"}}]},
    {"matcher": {"id": "byName", "options": "negative"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#f85149", "mode": "fixed"}}]},
    {"matcher": {"id": "byName", "options": "neutral"}, "properties": [
        {"id": "color", "value": {"fixedColor": "#58a6ff", "mode": "fixed"}}]},
]

panels = []
y = 0
pid = 1

# ════════════════════════════════════════════════════════════════
# ROW 1 — KPI OVERVIEW
# ════════════════════════════════════════════════════════════════
panels.append(row(200, "📊  KPI OVERVIEW", y)); y += 1

kpis_row1 = [
    ("Total Posts",
     "SELECT COUNT(*) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#388bfd", 0, "short", None),
    ("Unique Authors",
     "SELECT COUNT(DISTINCT did) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#a371f7", 0, "short", None),
    ("Positive %",
     "SELECT 100.0*COUNT(*) FILTER(WHERE sentiment_category='positive')/NULLIF(COUNT(*),0) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#3fb950", 1, "percent",
     {"mode":"absolute","steps":[{"color":"#f85149","value":None},{"color":"#d29922","value":30},{"color":"#3fb950","value":50}]}),
    ("Neutral %",
     "SELECT 100.0*COUNT(*) FILTER(WHERE sentiment_category='neutral')/NULLIF(COUNT(*),0) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#58a6ff", 1, "percent", None),
    ("Negative %",
     "SELECT 100.0*COUNT(*) FILTER(WHERE sentiment_category='negative')/NULLIF(COUNT(*),0) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#f85149", 1, "percent",
     {"mode":"absolute","steps":[{"color":"#3fb950","value":None},{"color":"#d29922","value":25},{"color":"#f85149","value":50}]}),
    ("Avg Sentiment Score",
     "SELECT ROUND(AVG(sentiment_score)::numeric,4) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#d29922", 4, "short", None),
    ("Avg Model Confidence",
     "SELECT ROUND(AVG(sentiment_confidence)::numeric,3) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#a371f7", 3, "short",
     {"mode":"absolute","steps":[{"color":"#f85149","value":None},{"color":"#d29922","value":0.4},{"color":"#a371f7","value":0.7}]}),
    ("Pos / Neg Ratio",
     "SELECT ROUND((COUNT(*) FILTER(WHERE sentiment_category='positive')::numeric / NULLIF(COUNT(*) FILTER(WHERE sentiment_category='negative'),0))::numeric,2) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#58a6ff", 2, "short", None),
]
for i, (title, sql, color, dec, unit, thresh) in enumerate(kpis_row1):
    no_val = "No data" if unit == "string" else "0"
    panels.append(stat(pid, title, sql, {"h":3,"w":3,"x":i*3,"y":y}, color, dec, unit, thresh, no_val))
    pid += 1
y += 3

kpis_row2 = [
    ("Strong-Signal Posts",
     "SELECT COUNT(*) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND ABS(sentiment_score)>0.3",
     "#388bfd", 0, "short", None),
    ("Slang-Adjusted Posts",
     "SELECT COUNT(*) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND slang_boost!=0",
     "#d29922", 0, "short", None),
    ("Avg Slang Boost",
     "SELECT ROUND(AVG(ABS(slang_boost))::numeric,4) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
     "#d29922", 4, "short", None),
    ("Avg Pipeline Latency",
     "SELECT ROUND(AVG(EXTRACT(EPOCH FROM(processed_at-created_at)))::numeric,1) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND created_at IS NOT NULL AND processed_at - created_at BETWEEN INTERVAL '0 seconds' AND INTERVAL '1 hour'",
     "#3fb950", 1, "s",
     {"mode":"absolute","steps":[{"color":"#3fb950","value":None},{"color":"#d29922","value":10},{"color":"#f85149","value":30}]}),
    ("Unique Hashtags",
     "SELECT COUNT(DISTINCT primary_hashtag) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND primary_hashtag IS NOT NULL AND primary_hashtag!=''",
     "#a371f7", 0, "short", None),
    ("Unique Tech Categories",
     "SELECT COUNT(DISTINCT tech_category) AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL",
     "#58a6ff", 0, "short", None),
    ("Most Active Hashtag",
     "SELECT primary_hashtag || '  (' || COUNT(*)::text || ' posts)' AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND primary_hashtag IS NOT NULL AND primary_hashtag!='' GROUP BY primary_hashtag ORDER BY COUNT(*) DESC LIMIT 1",
     "#388bfd", 0, "string",
     {"mode":"absolute","steps":[{"color":"#388bfd","value":None}]}),
    ("Most Polarized Hashtag",
     "SELECT primary_hashtag || '  (\u03c3=' || ROUND(STDDEV(sentiment_score)::numeric,3)::text || ')' AS value FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND primary_hashtag IS NOT NULL AND primary_hashtag!='' GROUP BY primary_hashtag HAVING COUNT(*)>=5 ORDER BY STDDEV(sentiment_score) DESC LIMIT 1",
     "#f85149", 0, "string",
     {"mode":"absolute","steps":[{"color":"#f85149","value":None}]}),
]
for i, (title, sql, color, dec, unit, thresh) in enumerate(kpis_row2):
    no_val = "No data" if unit == "string" else "0"
    panels.append(stat(pid, title, sql, {"h":3,"w":3,"x":i*3,"y":y}, color, dec, unit, thresh, no_val))
    pid += 1
y += 3

# ════════════════════════════════════════════════════════════════
# ROW 2 — TEMPORAL TRENDS
# ════════════════════════════════════════════════════════════════
panels.append(row(201, "📈  TEMPORAL TRENDS", y)); y += 1

panels.append(timeseries(
    pid, "Sentiment Volume Over Time — Hourly",
    "SELECT date_trunc('hour',processed_at) AS time, COUNT(*) FILTER(WHERE sentiment_category='positive') AS \"Positive\", COUNT(*) FILTER(WHERE sentiment_category='neutral') AS \"Neutral\", COUNT(*) FILTER(WHERE sentiment_category='negative') AS \"Negative\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1",
    {"h":10,"w":16,"x":0,"y":y}, overrides=SENT_OVERRIDES, fill=18,
    y_label="Posts / hr",
    description="Hourly post counts split by sentiment — reveals temporal spikes and sentiment shifts."
))
pid += 1

panels.append(timeseries(
    pid, "Pipeline Throughput — Posts / hr",
    "SELECT date_trunc('hour',processed_at) AS time, COUNT(*) AS \"Posts/hr\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1",
    {"h":10,"w":8,"x":16,"y":y},
    overrides=[{"matcher":{"id":"byName","options":"Posts/hr"},"properties":[
        {"id":"color","value":{"fixedColor":"#58a6ff","mode":"fixed"}}]}],
    fill=14, y_label="Posts",
    description="Total ingestion throughput per hour."
))
pid += 1
y += 10

panels.append(timeseries(
    pid, "Avg Sentiment Score Trend — Daily",
    "SELECT date_trunc('day',processed_at) AS time, AVG(sentiment_score) AS \"Overall\", AVG(CASE WHEN sentiment_category='positive' THEN sentiment_score END) AS \"Positive avg\", AVG(CASE WHEN sentiment_category='negative' THEN sentiment_score END) AS \"Negative avg\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1",
    {"h":8,"w":24,"x":0,"y":y},
    overrides=[
        {"matcher":{"id":"byName","options":"Overall"},"properties":[{"id":"color","value":{"fixedColor":"#d29922","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Positive avg"},"properties":[{"id":"color","value":{"fixedColor":"#3fb950","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Negative avg"},"properties":[{"id":"color","value":{"fixedColor":"#f85149","mode":"fixed"}}]},
    ],
    fill=10, y_label="Score (−1 to +1)",
    description="Daily sentiment drift: overall average vs positive-only and negative-only trend lines."
))
pid += 1
y += 8

# ════════════════════════════════════════════════════════════════
# ROW 3 — SENTIMENT DISTRIBUTION
# ════════════════════════════════════════════════════════════════
panels.append(row(202, "🔬  SENTIMENT DISTRIBUTION", y)); y += 1

# Sentiment Mix — full pie showing total Positive / Negative / Neutral counts
_sent_pie = {
    "datasource": PG,
    "fieldConfig": {
        "defaults": {
            "color": {"mode": "palette-classic"},
            "custom": {"hideFrom": {"legend": False, "tooltip": False, "viz": False}},
            "mappings": [], "unit": "short"
        },
        "overrides": [
            {"matcher":{"id":"byName","options":"Positive"},"properties":[
                {"id":"color","value":{"fixedColor":"#3fb950","mode":"fixed"}}]},
            {"matcher":{"id":"byName","options":"Neutral"},"properties":[
                {"id":"color","value":{"fixedColor":"#58a6ff","mode":"fixed"}}]},
            {"matcher":{"id":"byName","options":"Negative"},"properties":[
                {"id":"color","value":{"fixedColor":"#f85149","mode":"fixed"}}]},
        ]
    },
    "gridPos": {"h":9,"w":6,"x":0,"y":y}, "id": pid,
    "options": {
        "displayLabels": ["name", "value", "percent"],
        "legend": {"displayMode": "table", "placement": "bottom", "showLegend": True,
                   "values": ["value", "percent"]},
        "pieType": "pie",
        "tooltip": {"mode": "multi", "sort": "desc"},
        "reduceOptions": {"calcs": ["sum"], "fields": "", "values": False}
    },
    "targets": [{
        "datasource": PG, "format": "table", "rawQuery": True,
        "rawSql": "SELECT "
                  "COUNT(*) FILTER(WHERE sentiment_category='positive') AS \"Positive\", "
                  "COUNT(*) FILTER(WHERE sentiment_category='neutral')  AS \"Neutral\", "
                  "COUNT(*) FILTER(WHERE sentiment_category='negative') AS \"Negative\" "
                  "FROM bluesky_sentiment WHERE $__timeFilter(processed_at)",
        "refId": "A"
    }],
    "title": "Sentiment Mix — Total Posts",
    "description": "Total count of Positive, Neutral, and Negative posts as a pie chart.",
    "type": "piechart"
}
panels.append(_sent_pie)
pid += 1

panels.append(barchart(
    pid, "Sentiment Score Distribution  (−1 → +1)",
    "SELECT CASE WHEN sentiment_score<-0.8 THEN '①  ≤ −0.8' WHEN sentiment_score<-0.6 THEN '②  −0.8' WHEN sentiment_score<-0.4 THEN '③  −0.6' WHEN sentiment_score<-0.2 THEN '④  −0.4' WHEN sentiment_score<0 THEN '⑤  −0.2' WHEN sentiment_score<0.2 THEN '⑥   0.0' WHEN sentiment_score<0.4 THEN '⑦  +0.2' WHEN sentiment_score<0.6 THEN '⑧  +0.4' WHEN sentiment_score<0.8 THEN '⑨  +0.6' ELSE '⑩  +0.8' END AS bucket, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY MIN(sentiment_score)",
    {"h":9,"w":10,"x":6,"y":y},
    color="#388bfd", fill=85, bar_radius=0.15,
    y_label="Post Count", x_label="Score Bucket",
    x_rot=-30, show_value="always",
    description="BERTweet score histogram across 10 equal buckets. Shape reveals overall emotional tone."
))
pid += 1

panels.append(barchart(
    pid, "Confidence Score Distribution",
    "SELECT CASE WHEN sentiment_confidence<0.2 THEN '0.0–0.2  Very Low' WHEN sentiment_confidence<0.4 THEN '0.2–0.4  Low' WHEN sentiment_confidence<0.6 THEN '0.4–0.6  Moderate' WHEN sentiment_confidence<0.8 THEN '0.6–0.8  High' ELSE '0.8–1.0  Very High' END AS bucket, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY MIN(sentiment_confidence)",
    {"h":9,"w":8,"x":16,"y":y},
    color="#a371f7", fill=85, bar_radius=0.15,
    y_label="Post Count", x_label="Confidence Level",
    x_rot=-25, show_value="always",
    description="How confident the model is per post. Posts near 0.5 are ambiguous; near 1.0 are decisive."
))
pid += 1
y += 9

# ════════════════════════════════════════════════════════════════
# ROW 4 — TECHNOLOGY DOMAIN ANALYSIS
# ════════════════════════════════════════════════════════════════
panels.append(row(203, "🏷️  TECHNOLOGY DOMAIN ANALYSIS", y)); y += 1

panels.append(barchart(
    pid, "Posts by Tech Category",
    "SELECT tech_category, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL GROUP BY tech_category ORDER BY \"Posts\" DESC LIMIT 15",
    {"h":9,"w":8,"x":0,"y":y},
    color="#388bfd", orientation="horizontal", fill=85, bar_radius=0.15,
    show_value="always", y_label="Post Count", x_label="Tech Category",
    description="Volume of posts per technology category — which niches are most discussed."
))
pid += 1

panels.append(barchart(
    pid, "Avg Sentiment Score by Category",
    "SELECT tech_category, ROUND(AVG(sentiment_score)::numeric,4) AS \"Avg Score\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL GROUP BY tech_category ORDER BY \"Avg Score\" DESC LIMIT 15",
    {"h":9,"w":8,"x":8,"y":y},
    color="#d29922", orientation="horizontal", fill=85, bar_radius=0.15,
    show_value="always", y_label="Avg Sentiment Score", x_label="Tech Category",
    description="Mean BERTweet score per category — which tech topics feel most positive vs negative."
))
pid += 1

panels.append(barchart(
    pid, "Sentiment Breakdown by Category  (stacked)",
    "SELECT tech_category, COUNT(*) FILTER(WHERE sentiment_category='positive') AS \"Positive\", COUNT(*) FILTER(WHERE sentiment_category='neutral') AS \"Neutral\", COUNT(*) FILTER(WHERE sentiment_category='negative') AS \"Negative\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL GROUP BY tech_category ORDER BY COUNT(*) DESC",
    {"h":9,"w":8,"x":16,"y":y},
    color="#3fb950", orientation="vertical", stacking="normal",
    overrides=[
        {"matcher":{"id":"byName","options":"Positive"},"properties":[{"id":"color","value":{"fixedColor":"#3fb950","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Neutral"},"properties":[{"id":"color","value":{"fixedColor":"#58a6ff","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Negative"},"properties":[{"id":"color","value":{"fixedColor":"#f85149","mode":"fixed"}}]},
    ],
    fill=85, bar_radius=0.06, y_label="Post Count",
    description="Stacked sentiment composition — shows the positive/neutral/negative mix within each tech category."
))
pid += 1
y += 9

# ════════════════════════════════════════════════════════════════
# ROW 5 — HASHTAG & ACTIVITY PATTERNS
# ════════════════════════════════════════════════════════════════
panels.append(row(204, "🏷️  HASHTAG & ACTIVITY PATTERNS", y)); y += 1

panels.append(barchart(
    pid, "Top 15 Hashtags by Volume",
    "SELECT primary_hashtag, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND primary_hashtag IS NOT NULL AND primary_hashtag!='' GROUP BY primary_hashtag ORDER BY \"Posts\" DESC LIMIT 15",
    {"h":9,"w":8,"x":0,"y":y},
    color="#388bfd", orientation="horizontal", fill=85, bar_radius=0.15,
    show_value="always", y_label="Post Count", x_label="Hashtag",
    description="Most frequently occurring primary hashtags in the stream."
))
pid += 1

panels.append(barchart(
    pid, "Activity by Day of Week",
    "SELECT TO_CHAR(processed_at,'Dy') AS day_name, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY EXTRACT(DOW FROM processed_at), TO_CHAR(processed_at,'Dy') ORDER BY EXTRACT(DOW FROM processed_at)",
    {"h":9,"w":8,"x":8,"y":y},
    color="#58a6ff", orientation="vertical", fill=85, bar_radius=0.15,
    show_value="always", y_label="Post Count", x_label="Day of Week",
    x_rot=0,
    description="Which days of the week see the most Bluesky tech discussion."
))
pid += 1

# Distinct colours for each tech category
CATEGORY_OVERRIDES = [
    {"matcher":{"id":"byName","options":"AI / ML"},"properties":[
        {"id":"color","value":{"fixedColor":"#f0883e","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Web Dev"},"properties":[
        {"id":"color","value":{"fixedColor":"#388bfd","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Cloud"},"properties":[
        {"id":"color","value":{"fixedColor":"#58a6ff","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"DevOps"},"properties":[
        {"id":"color","value":{"fixedColor":"#3fb950","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Security"},"properties":[
        {"id":"color","value":{"fixedColor":"#f85149","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Mobile"},"properties":[
        {"id":"color","value":{"fixedColor":"#a371f7","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Data"},"properties":[
        {"id":"color","value":{"fixedColor":"#d29922","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Gaming"},"properties":[
        {"id":"color","value":{"fixedColor":"#db61a2","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Blockchain"},"properties":[
        {"id":"color","value":{"fixedColor":"#79c0ff","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Hardware"},"properties":[
        {"id":"color","value":{"fixedColor":"#7ee787","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Programming"},"properties":[
        {"id":"color","value":{"fixedColor":"#e3b341","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"Networking"},"properties":[
        {"id":"color","value":{"fixedColor":"#56d364","mode":"fixed"}}]},
    {"matcher":{"id":"byName","options":"General Tech"},"properties":[
        {"id":"color","value":{"fixedColor":"#8b949e","mode":"fixed"}}]},
]
_cat_pie = {
    "datasource": PG,
    "fieldConfig": {
        "defaults": {
            "color": {"mode": "palette-classic"},
            "custom": {"hideFrom": {"legend": False, "tooltip": False, "viz": False}},
            "mappings": [], "unit": "short"
        },
        "overrides": CATEGORY_OVERRIDES
    },
    "gridPos": {"h":9,"w":8,"x":16,"y":y}, "id": pid,
    "options": {
        "displayLabels": ["name", "percent"],
        "legend": {"displayMode": "table", "placement": "right", "showLegend": True,
                   "values": ["value", "percent"]},
        "pieType": "pie",
        "tooltip": {"mode": "multi", "sort": "desc"},
        "reduceOptions": {
            "calcs": ["lastNotNull"],
            "fields": "/^posts$/",
            "values": True
        }
    },
    "targets": [{
        "datasource": PG, "format": "table", "rawQuery": True,
        "rawSql": (
            "SELECT tech_category AS category, COUNT(*) AS posts "
            "FROM bluesky_sentiment "
            "WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL "
            "GROUP BY tech_category ORDER BY posts DESC"
        ),
        "refId": "A"
    }],
    "title": "Category Mix",
    "description": "Proportional split of posts across all tech categories — each category has a distinct colour.",
    "type": "piechart"
}
panels.append(_cat_pie)
pid += 1
y += 9

# ════════════════════════════════════════════════════════════════
# ROW 6 — HOURLY BEHAVIOUR
# ════════════════════════════════════════════════════════════════
panels.append(row(205, "⏰  HOURLY BEHAVIOUR", y)); y += 1

panels.append(barchart(
    pid, "Posting Activity by Hour of Day  (UTC)",
    "SELECT LPAD(EXTRACT(HOUR FROM processed_at)::text,2,'0') AS hour, COUNT(*) AS \"Posts\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1",
    {"h":8,"w":12,"x":0,"y":y},
    color="#d29922", orientation="vertical", fill=85, bar_radius=0.15,
    show_value="always", y_label="Post Count", x_label="Hour (UTC)",
    x_rot=0,
    description="24-hour volume profile — reveals when the tech community is most active."
))
pid += 1

panels.append(barchart(
    pid, "Avg Sentiment by Hour of Day",
    "SELECT LPAD(EXTRACT(HOUR FROM processed_at)::text,2,'0') AS hour, ROUND(AVG(sentiment_score)::numeric,4) AS \"Avg Sentiment\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) GROUP BY 1 ORDER BY 1",
    {"h":8,"w":12,"x":12,"y":y},
    color="#3fb950", orientation="vertical", fill=85, bar_radius=0.15,
    show_value="always", y_label="Avg Sentiment Score", x_label="Hour (UTC)",
    x_rot=0,
    description="Average sentiment score by hour of day — morning vs evening tone differences."
))
pid += 1
y += 8

# ════════════════════════════════════════════════════════════════
# ROW 7 — ADVANCED NLP ANALYSIS
# ════════════════════════════════════════════════════════════════
panels.append(row(206, "🧪  ADVANCED NLP ANALYSIS", y)); y += 1

panels.append(barchart(
    pid, "Polarization Index by Category",
    "SELECT tech_category, ROUND(STDDEV(sentiment_score)::numeric,4) AS \"Polarization\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL GROUP BY tech_category ORDER BY \"Polarization\" DESC",
    {"h":9,"w":8,"x":0,"y":y},
    color="#f85149", orientation="horizontal", fill=85, bar_radius=0.15,
    show_value="always", y_label="Std Deviation (\u03c3)", x_label="Tech Category",
    description="Sentiment standard deviation per category. Higher = more divisive / polarising topic."
))
pid += 1

panels.append(barchart(
    pid, "Slang Adjustment Effect by Category",
    "SELECT tech_category, ROUND(AVG(model_score)::numeric,4) AS \"BERTweet Raw\", ROUND(AVG(sentiment_score)::numeric,4) AS \"Final + Slang\", ROUND(AVG(slang_boost)::numeric,4) AS \"Slang Delta\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND tech_category IS NOT NULL GROUP BY tech_category ORDER BY tech_category",
    {"h":9,"w":8,"x":8,"y":y},
    color="#a371f7", orientation="horizontal", fill=75, bar_radius=0.1,
    y_label="Score",
    overrides=[
        {"matcher":{"id":"byName","options":"BERTweet Raw"},"properties":[{"id":"color","value":{"fixedColor":"#8b949e","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Final + Slang"},"properties":[{"id":"color","value":{"fixedColor":"#388bfd","mode":"fixed"}}]},
        {"matcher":{"id":"byName","options":"Slang Delta"},"properties":[{"id":"color","value":{"fixedColor":"#a371f7","mode":"fixed"}}]},
    ],
    description="Raw BERTweet score vs slang-adjusted final score — shows the custom slang lexicon impact per category."
))
pid += 1

panels.append(timeseries(
    pid, "Pipeline Latency Over Time",
    "SELECT date_trunc('hour',processed_at) AS time, AVG(EXTRACT(EPOCH FROM(processed_at-created_at))) AS \"Avg Latency s\", PERCENTILE_CONT(0.95) WITHIN GROUP(ORDER BY EXTRACT(EPOCH FROM(processed_at-created_at))) AS \"p95 Latency s\" FROM bluesky_sentiment WHERE $__timeFilter(processed_at) AND created_at IS NOT NULL AND processed_at - created_at BETWEEN INTERVAL '0 seconds' AND INTERVAL '1 hour' GROUP BY 1 ORDER BY 1",
    {"h":9,"w":8,"x":16,"y":y},
    overrides=[
        {"matcher":{"id":"byName","options":"Avg Latency s"},"properties":[{"id":"color","value":{"fixedColor":"#3fb950","mode":"fixed"}},{"id":"unit","value":"s"}]},
        {"matcher":{"id":"byName","options":"p95 Latency s"},"properties":[{"id":"color","value":{"fixedColor":"#d29922","mode":"fixed"}},{"id":"unit","value":"s"}]},
    ],
    fill=12, y_label="Seconds",
    description="End-to-end latency from post creation to processing: avg and p95 percentile per hour."
))
pid += 1
y += 9

# ════════════════════════════════════════════════════════════════
# ROW 8 — MOST NEGATIVE POSTS
# ════════════════════════════════════════════════════════════════
panels.append(row(207, "🔴  MOST NEGATIVE POSTS", y)); y += 1

panels.append(table_panel(
    pid,
    "🔻  Most Negative Posts — Top 25",
    "SELECT ROW_NUMBER() OVER(ORDER BY sentiment_score ASC) AS rank, processed_at, LEFT(text,200) AS text, ROUND(sentiment_score::numeric,4) AS sentiment_score, ROUND(sentiment_confidence::numeric,4) AS sentiment_confidence, ROUND(slang_boost::numeric,3) AS slang_boost, tech_category, primary_hashtag FROM bluesky_sentiment WHERE $__timeFilter(processed_at) ORDER BY sentiment_score ASC LIMIT 25",
    {"h":12,"w":24,"x":0,"y":y},
    overrides=[
        {"matcher":{"id":"byName","options":"rank"},"properties":[
            {"id":"custom.width","value":55},
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"#f85149","value":None},{"color":"#d29922","value":10},{"color":"#8b949e","value":20}]}}
        ]},
        {"matcher":{"id":"byName","options":"sentiment_score"},"properties":[
            {"id":"unit","value":"short"},{"id":"decimals","value":4},
            {"id":"custom.width","value":130},
            {"id":"custom.cellOptions","value":{"type":"color-background","mode":"basic"}},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"#da3633","value":None},{"color":"#f85149","value":-0.5},{"color":"#d29922","value":-0.2}]}}
        ]},
        {"matcher":{"id":"byName","options":"sentiment_confidence"},"properties":[
            {"id":"unit","value":"percentunit"},{"id":"decimals","value":2},
            {"id":"custom.width","value":150},
            {"id":"custom.cellOptions","value":{"type":"gauge","mode":"lcd"}},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"#d29922","value":None},{"color":"#f85149","value":0.6},{"color":"#da3633","value":0.85}]}}
        ]},
        {"matcher":{"id":"byName","options":"text"},"properties":[{"id":"custom.width","value":480}]},
        {"matcher":{"id":"byName","options":"tech_category"},"properties":[
            {"id":"custom.width","value":140},
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"color","value":{"fixedColor":"#a371f7","mode":"fixed"}}
        ]},
        {"matcher":{"id":"byName","options":"slang_boost"},"properties":[
            {"id":"decimals","value":3},{"id":"custom.width","value":105}
        ]},
        {"matcher":{"id":"byName","options":"processed_at"},"properties":[{"id":"custom.width","value":175}]},
        {"matcher":{"id":"byName","options":"primary_hashtag"},"properties":[
            {"id":"custom.width","value":135},
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"color","value":{"fixedColor":"#388bfd","mode":"fixed"}}
        ]},
    ],
    sort_by=[{"desc":False,"displayName":"sentiment_score"}],
    description="Top 25 most negatively scored posts in the current time window, ranked by BERTweet score ascending.",
    footer=True
))
pid += 1
y += 12

# ════════════════════════════════════════════════════════════════
# ROW 9 — RECENT ACTIVITY
# ════════════════════════════════════════════════════════════════
panels.append(row(208, "📋  RECENT ACTIVITY", y)); y += 1

panels.append(table_panel(
    pid,
    "Recent Posts — Last 100",
    "SELECT processed_at, LEFT(text,120) AS text, sentiment_category, ROUND(sentiment_score::numeric,4) AS sentiment_score, ROUND(sentiment_confidence::numeric,4) AS sentiment_confidence, tech_category, primary_hashtag FROM bluesky_sentiment ORDER BY processed_at DESC LIMIT 100",
    {"h":10,"w":24,"x":0,"y":y},
    overrides=[
        {"matcher":{"id":"byName","options":"sentiment_category"},"properties":[
            {"id":"custom.cellOptions","value":{"type":"color-background","mode":"basic"}},
            {"id":"mappings","value":[
                {"options":{"positive":{"color":"#3fb950","index":0,"text":"POSITIVE"}},"type":"value"},
                {"options":{"negative":{"color":"#f85149","index":1,"text":"NEGATIVE"}},"type":"value"},
                {"options":{"neutral":{"color":"#d29922","index":2,"text":"NEUTRAL"}},"type":"value"},
            ]},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"transparent","value":None}]}}
        ]},
        {"matcher":{"id":"byName","options":"sentiment_score"},"properties":[
            {"id":"unit","value":"short"},{"id":"decimals","value":4},
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"#f85149","value":None},{"color":"#d29922","value":-0.1},{"color":"#3fb950","value":0.1}]}}
        ]},
        {"matcher":{"id":"byName","options":"sentiment_confidence"},"properties":[
            {"id":"unit","value":"percentunit"},{"id":"decimals","value":2},
            {"id":"custom.cellOptions","value":{"type":"gauge","mode":"lcd"}},
            {"id":"thresholds","value":{"mode":"absolute","steps":[{"color":"#f85149","value":None},{"color":"#d29922","value":0.6},{"color":"#a371f7","value":0.85}]}}
        ]},
        {"matcher":{"id":"byName","options":"text"},"properties":[{"id":"custom.width","value":480}]},
        {"matcher":{"id":"byName","options":"tech_category"},"properties":[
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"color","value":{"fixedColor":"#a371f7","mode":"fixed"}}
        ]},
        {"matcher":{"id":"byName","options":"primary_hashtag"},"properties":[
            {"id":"custom.cellOptions","value":{"type":"color-text"}},
            {"id":"color","value":{"fixedColor":"#388bfd","mode":"fixed"}}
        ]},
        {"matcher":{"id":"byName","options":"processed_at"},"properties":[{"id":"custom.width","value":175}]},
    ],
    sort_by=[{"desc":True,"displayName":"processed_at"}]
))
pid += 1

# ════════════════════════════════════════════════════════════════
# Assemble
# ════════════════════════════════════════════════════════════════
dashboard = {
    "annotations": {"list": [{"builtIn":1,"datasource":{"type":"grafana","uid":"-- Grafana --"},
        "enable":True,"hide":True,"iconColor":"rgba(0,211,255,1)",
        "name":"Annotations & Alerts","type":"dashboard"}]},
    "description": "Real-time intelligence dashboard for the Bluesky tech social stream — BERTweet sentiment analysis, slang-adjustment effects, tech-category breakdowns, pipeline telemetry, and content review.",
    "editable": True,
    "fiscalYearStartMonth": 0,
    "graphTooltip": 1,
    "id": None,
    "links": [],
    "liveNow": True,
    "panels": panels,
    "refresh": "30s",
    "schemaVersion": 38,
    "style": "dark",
    "tags": ["bluesky", "sentiment", "realtime", "nlp", "bertweet"],
    "templating": {"list": []},
    "time": {"from": "now-7d", "to": "now"},
    "timepicker": {
        "refresh_intervals": ["5s","10s","15s","30s","1m","5m"],
        "time_options": ["5m","15m","1h","6h","12h","24h","2d","7d"]
    },
    "timezone": "browser",
    "title": "Bluesky Stream Intelligence",
    "uid": "bluesky-intelligence",
    "version": 1,
    "weekStart": ""
}

out = "monitoring/provisioning/dashboards/bluesky_dashboard.json"
with open(out, "w") as f:
    json.dump(dashboard, f, indent=2)
with open("monitoring/grafana_dashboard.json", "w") as f:
    json.dump(dashboard, f, indent=2)

rows_   = [p for p in panels if p["type"] == "row"]
content = [p for p in panels if p["type"] != "row"]
trans   = sum(1 for p in panels if p.get("transparent"))
print(f"✅  {out}")
print(f"    {len(content)} content panels  +  {len(rows_)} rows  =  {len(panels)} total")
print(f"    Transparent panels: {trans}  (solid backgrounds throughout)")
print(f"    Size: {os.path.getsize(out):,} bytes")
print()

# Layout summary
prev_y = -1
for p in panels:
    if p["type"] == "row":
        print(f"\n  {p['title']}")
    else:
        t = p["type"][:4]
        print(f"    [{t}] {p['title']}")
