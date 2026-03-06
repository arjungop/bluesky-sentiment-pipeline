"""
Superset configuration — Bluesky Stream Intelligence
----------------------------------------------------
Mount path inside container:  /app/pythonpath/superset_config.py
"""

import logging
import os

# ---------------------------------------------------------------------------
# Core secrets — override via environment variables in production
# ---------------------------------------------------------------------------
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "superset_secret_key_change_me")
SQLALCHEMY_DATABASE_URI = os.environ.get(
    "SQLALCHEMY_DATABASE_URI",
    "postgresql+psycopg2://superset:superset@postgres-superset/superset",
)

# ---------------------------------------------------------------------------
# Server
# ---------------------------------------------------------------------------
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST: list = []
ROW_LIMIT = 50_000
SUPERSET_WEBSERVER_TIMEOUT = 300
SUPERSET_WEBSERVER_ADDRESS = "0.0.0.0"
SUPERSET_WEBSERVER_PORT = 8088

# ---------------------------------------------------------------------------
# Feature flags
# ---------------------------------------------------------------------------
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING":          True,
    "EMBEDDABLE_CHARTS":                   True,
    "DASHBOARD_NATIVE_FILTERS":            True,
    "DASHBOARD_CROSS_FILTERS":             True,
    "DASHBOARD_NATIVE_FILTERS_SET":        True,
    "ENABLE_EXPLORE_DRAG_AND_DROP":        True,
    "GLOBAL_ASYNC_QUERIES":                False,
    "VERSIONED_EXPORT":                    True,
    "TAGGING_SYSTEM":                      True,
    "GENERIC_CHART_AXES":                  True,
    "CHART_PLUGINS_EXPERIMENTAL":          False,
    "ENABLE_JAVASCRIPT_CONTROLS":          False,
}

# ---------------------------------------------------------------------------
# Cache — simple in-memory (upgrade to Redis for production)
# ---------------------------------------------------------------------------
CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300,
}
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 60,
}

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_LEVEL = logging.WARNING

# ---------------------------------------------------------------------------
# Custom dashboard branding
# ---------------------------------------------------------------------------
APP_NAME = "Bluesky Intelligence"
APP_ICON = "/static/assets/images/superset-logo-horiz.png"
APP_ICON_WIDTH = 126
FAVICONS = [{"href": "/static/assets/images/favicon.png"}]
LOGO_TARGET_PATH = "/dashboard/list"
LOGO_TOOLTIP = "Bluesky Stream Intelligence"

# ---------------------------------------------------------------------------
# Dark theme overrides (Superset 3.x theme system)
# ---------------------------------------------------------------------------
THEME_OVERRIDES = {
    "borderRadius": 4,
    "colors": {
        "primary": {
            "base": "#388bfd",
            "dark1": "#1f6feb",
            "dark2": "#0d5bce",
            "light1": "#60adf8",
            "light2": "#8dc4fb",
            "light3": "#b6d8fd",
            "light4": "#d6eafe",
            "light5": "#edf5ff",
        },
        "secondary": {
            "base":   "#3fb950",
            "dark1":  "#2ea043",
            "dark2":  "#238636",
            "light1": "#56d364",
            "light2": "#7ee787",
            "light3": "#acf2bd",
            "light4": "#ccffd8",
            "light5": "#e6ffed",
        },
        "grayscale": {
            "base":   "#c9d1d9",
            "dark1":  "#8b949e",
            "dark2":  "#6e7681",
            "light1": "#e6edf3",
            "light2": "#f0f6fc",
            "light3": "#21262d",
            "light4": "#30363d",
            "light5": "#484f58",
        },
        "error":   {"base": "#f85149"},
        "warning": {"base": "#d29922"},
        "success": {"base": "#3fb950"},
        "info":    {"base": "#58a6ff"},
    },
    "typography": {
        "families": {
            "sansSerif": "'Inter', 'Segoe UI', 'Helvetica Neue', Arial, sans-serif",
            "monospace": "'JetBrains Mono', 'Fira Code', 'Cascadia Code', monospace",
        },
        "weights": {"light": 300, "normal": 400, "bold": 600, "strongBold": 800},
    },
    "zIndex": {"max": 3000},
}

# ---------------------------------------------------------------------------
# Custom CSS injected into every Superset page
# ---------------------------------------------------------------------------
CUSTOM_CSS = """
/* ─── Global dark base ─────────────────────────────────────────────────── */
body, html {
  background-color: #0d1117 !important;
  color: #c9d1d9 !important;
}

/* ─── Navigation bar ───────────────────────────────────────────────────── */
.nav, .navbar, .navbar-default,
.top-level-nav, header.top {
  background-color: #010409 !important;
  border-bottom: 1px solid #21262d !important;
}
.top-level-nav .nav-item a,
.top-level-nav .nav-link,
.navbar-nav > li > a {
  color: #8b949e !important;
  font-weight: 500;
  letter-spacing: 0.03em;
  text-transform: uppercase;
  font-size: 0.78rem;
}
.top-level-nav .nav-item a:hover,
.top-level-nav .nav-link:hover,
.navbar-nav > li > a:hover {
  color: #c9d1d9 !important;
  background-color: #161b22 !important;
}

/* ─── Dashboard & chart containers ─────────────────────────────────────── */
.dashboard, .dragdroppable, .scrollbar-container,
.chart-container, .slice_container,
.grid-content, .with-popover-menu {
  background-color: #0d1117 !important;
}

/* ─── Chart panels / cards ──────────────────────────────────────────────── */
.chart-slice, .slice-cell,
.dashboard-component-chart-holder, .drag-drop-cursor,
.dashboard-component.dashboard-component-chart {
  background-color: #161b22 !important;
  border: 1px solid #21262d !important;
  border-radius: 6px !important;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.4) !important;
}

/* ─── Chart title bars ──────────────────────────────────────────────────── */
.chart-header, .slice_title, .chart-label {
  background-color: #161b22 !important;
  border-bottom: 1px solid #21262d !important;
  color: #8b949e !important;
  font-size: 0.72rem;
  font-weight: 600;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  padding: 6px 12px !important;
}

/* ─── Tables ────────────────────────────────────────────────────────────── */
.table, .reactable, table {
  background-color: #0d1117 !important;
  color: #c9d1d9 !important;
}
.table th, .table thead th {
  background-color: #161b22 !important;
  color: #8b949e !important;
  border-bottom: 1px solid #30363d !important;
  font-size: 0.72rem;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  font-weight: 600;
}
.table td {
  border-color: #21262d !important;
  color: #c9d1d9 !important;
}
.table tr:hover td {
  background-color: #1c2128 !important;
}

/* ─── Sidebar / left panel ──────────────────────────────────────────────── */
.ant-layout-sider, .ant-menu, .sidebar {
  background-color: #010409 !important;
  border-right: 1px solid #21262d !important;
}
.ant-menu-item, .ant-menu-submenu-title {
  color: #8b949e !important;
}
.ant-menu-item:hover, .ant-menu-item-selected {
  color: #58a6ff !important;
  background-color: #1f2937 !important;
}

/* ─── Modals, dropdowns, popovers ───────────────────────────────────────── */
.ant-modal-content, .ant-dropdown-menu,
.ant-select-dropdown, .ant-popover-inner {
  background-color: #161b22 !important;
  border: 1px solid #30363d !important;
  color: #c9d1d9 !important;
}
.ant-modal-header {
  background-color: #161b22 !important;
  border-bottom: 1px solid #30363d !important;
}
.ant-modal-title {
  color: #e6edf3 !important;
  font-weight: 600;
}
.ant-dropdown-menu-item:hover,
.ant-select-item-option-active {
  background-color: #1f2937 !important;
  color: #58a6ff !important;
}

/* ─── Inputs, selects ───────────────────────────────────────────────────── */
input, .ant-input, select, textarea,
.ant-select-selector, .ant-input-affix-wrapper {
  background-color: #0d1117 !important;
  border-color: #30363d !important;
  color: #c9d1d9 !important;
}
input:focus, .ant-input:focus, .ant-input-focused,
.ant-select-focused .ant-select-selector {
  border-color: #388bfd !important;
  box-shadow: 0 0 0 2px rgba(56, 139, 253, 0.15) !important;
}

/* ─── Buttons ───────────────────────────────────────────────────────────── */
.btn-primary, .ant-btn-primary {
  background-color: #1f6feb !important;
  border-color: #1f6feb !important;
  color: #fff !important;
}
.btn-primary:hover, .ant-btn-primary:hover {
  background-color: #388bfd !important;
  border-color: #388bfd !important;
}
.btn-default, .ant-btn-default {
  background-color: #21262d !important;
  border-color: #30363d !important;
  color: #c9d1d9 !important;
}
.btn-default:hover, .ant-btn-default:hover {
  background-color: #30363d !important;
  color: #e6edf3 !important;
}

/* ─── Filter bar ────────────────────────────────────────────────────────── */
.filter-bar {
  background-color: #161b22 !important;
  border-right: 1px solid #21262d !important;
}

/* ─── Explore view ──────────────────────────────────────────────────────── */
.explore-container, .chart-and-title, .control-panel-section-header {
  background-color: #0d1117 !important;
  color: #c9d1d9 !important;
}

/* ─── Alerts / list views ───────────────────────────────────────────────── */
.ant-table {
  background-color: #0d1117 !important;
  color: #c9d1d9 !important;
}
.ant-table-thead > tr > th {
  background-color: #161b22 !important;
  border-bottom: 1px solid #30363d !important;
  color: #8b949e !important;
  font-size: 0.72rem;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  font-weight: 600;
}
.ant-table-tbody > tr > td {
  border-bottom: 1px solid #21262d !important;
  color: #c9d1d9 !important;
}
.ant-table-tbody > tr:hover > td {
  background-color: #1c2128 !important;
}

/* ─── Tags / badges ─────────────────────────────────────────────────────── */
.ant-tag {
  background-color: #1f2937 !important;
  border-color: #30363d !important;
  color: #58a6ff !important;
  font-size: 0.7rem;
  font-weight: 600;
  letter-spacing: 0.04em;
}

/* ─── Dashboard title ───────────────────────────────────────────────────── */
.editable-title input, .dashboard-title {
  color: #e6edf3 !important;
  font-weight: 700;
  letter-spacing: 0.02em;
}

/* ─── Scrollbars ────────────────────────────────────────────────────────── */
::-webkit-scrollbar { width: 6px; height: 6px; }
::-webkit-scrollbar-track { background: #0d1117; }
::-webkit-scrollbar-thumb { background: #30363d; border-radius: 3px; }
::-webkit-scrollbar-thumb:hover { background: #484f58; }

/* ─── Dashboard grid background ─────────────────────────────────────────── */
.dragdroppable-drop-indicator:before { background-color: #388bfd; }
"""
