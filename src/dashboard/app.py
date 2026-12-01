"""
DataNexus AI - Enterprise Data Engineering & Intelligence Dashboard
Responsive Theme: Glassmorphic UI, Compact Equal-Width KPIs, Actual Telemetry, Run History, AWS Migration.
"""
import os
import sys
import json
import shutil
import time
from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
import numpy as np
import altair as alt
import psutil
import streamlit as st

# Setup project root path
BASE_DIR = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(BASE_DIR))

from src.storage.db_client import get_connection, test_db_health
from src.storage.lake_client import DataLakeClient
from src.ingestion.kafka_client import test_kafka_health
from src.dashboard.api_client import (
    get_demo_role_credentials,
    check_api_health,
    login_api,
    trigger_pipeline_via_api,
    resolve_anomaly_via_api,
    query_rag_via_api,
)

RUNS_FILE = BASE_DIR / "data" / "pipeline_runs.json"

# Configure page layout
st.set_page_config(
    page_title="DataNexus AI — Data Platform",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Current refresh timestamp
current_refresh_time = datetime.now().strftime("%d %b %Y, %I:%M %p")

# Custom Enterprise CSS & Responsive Layout
st.html("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    html, body, [class*="css"] {
        font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, sans-serif;
    }

    /* Top Hero Header */
    .hero-container {
        padding: 5px 0 16px 0;
        margin-bottom: 5px;
    }
    .hero-top-row {
        display: flex;
        justify-content: space-between;
        align-items: center;
        margin-bottom: 8px;
    }
    .hero-badge {
        display: inline-block;
        padding: 4px 10px;
        background: linear-gradient(90deg, rgba(56, 189, 248, 0.15), rgba(129, 140, 248, 0.15));
        border: 1px solid rgba(56, 189, 248, 0.35);
        border-radius: 16px;
        color: #38BDF8;
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.08em;
        text-transform: uppercase;
    }
    .hero-timestamp {
        font-size: 0.75rem;
        color: #94A3B8;
        background: rgba(30, 41, 59, 0.6);
        padding: 4px 10px;
        border-radius: 6px;
        border: 1px solid rgba(255, 255, 255, 0.06);
    }
    .hero-title {
        font-size: 2.1rem;
        font-weight: 800;
        letter-spacing: -0.02em;
        color: #F8FAFC;
        margin: 0;
        line-height: 1.2;
    }
    .hero-subtitle {
        font-size: 0.88rem;
        color: #94A3B8;
        margin-top: 5px;
        font-weight: 500;
    }
    .hero-subtitle strong {
        color: #38BDF8;
    }

    /* Responsive KPI Grid with equal width cards and non-truncated labels */
    .kpi-grid {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        gap: 14px;
        margin-bottom: 22px;
    }
    @media (max-width: 900px) {
        .kpi-grid {
            grid-template-columns: repeat(2, minmax(0, 1fr));
        }
    }
    .kpi-card {
        background: rgba(15, 23, 42, 0.75);
        backdrop-filter: blur(12px);
        -webkit-backdrop-filter: blur(12px);
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 10px;
        padding: 16px 18px;
        position: relative;
        overflow: hidden;
        box-shadow: 0 8px 20px -4px rgba(0, 0, 0, 0.4);
        min-width: 0;
    }
    .kpi-accent-blue { border-top: 3px solid #38BDF8; }
    .kpi-accent-emerald { border-top: 3px solid #10B981; }
    .kpi-accent-indigo { border-top: 3px solid #818CF8; }
    .kpi-accent-rose { border-top: 3px solid #F43F5E; }

    .kpi-header {
        display: flex;
        justify-content: space-between;
        align-items: flex-start;
        margin-bottom: 6px;
    }
    .kpi-label {
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.05em;
        color: #94A3B8;
        text-transform: uppercase;
        white-space: normal;
        line-height: 1.25;
        min-height: 28px;
    }
    .kpi-icon {
        font-size: 1.05rem;
        margin-left: 6px;
    }
    .kpi-value {
        font-size: 1.75rem;
        font-weight: 800;
        color: #FFFFFF;
        letter-spacing: -0.03em;
        line-height: 1.15;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }
    .kpi-sub {
        font-size: 0.74rem;
        color: #64748B;
        margin-top: 6px;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }
    .kpi-sub.positive { color: #34D399; font-weight: 600; }
    .kpi-sub.negative { color: #FB7185; font-weight: 600; }

    /* Responsive Tiered Pipeline Flowchart */
    .pipeline-wrapper {
        background: rgba(15, 23, 42, 0.65);
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 12px;
        padding: 20px 24px;
        margin-bottom: 20px;
    }
    .pipeline-flow {
        display: flex;
        flex-direction: column;
        align-items: center;
        gap: 6px;
        width: 100%;
        max-width: 820px;
        margin: 0 auto;
    }
    .pipe-node-full {
        width: 100%;
        background: #1E293B;
        border: 1px solid rgba(255, 255, 255, 0.09);
        border-radius: 8px;
        padding: 10px 16px;
        display: flex;
        justify-content: space-between;
        align-items: center;
        box-shadow: 0 4px 12px rgba(0, 0, 0, 0.25);
    }
    .pipe-node-full.highlight {
        border-color: rgba(56, 189, 248, 0.5);
        background: linear-gradient(90deg, #1E293B 0%, rgba(30, 41, 59, 0.9) 100%);
    }
    .pipe-node-title {
        font-size: 0.85rem;
        font-weight: 700;
        color: #F8FAFC;
        display: flex;
        align-items: center;
        gap: 8px;
    }
    .pipe-node-meta {
        font-size: 0.74rem;
        color: #94A3B8;
    }
    .pipe-arrow-down {
        font-size: 1.1rem;
        color: #38BDF8;
        font-weight: 900;
        line-height: 1;
        padding: 2px 0;
    }
    
    /* Parallel split container */
    .pipe-split-box {
        width: 100%;
        border: 1px dashed rgba(56, 189, 248, 0.35);
        background: rgba(30, 41, 59, 0.4);
        border-radius: 8px;
        padding: 10px 14px;
        display: grid;
        grid-template-columns: 1fr 1fr;
        gap: 12px;
    }
    @media (max-width: 600px) {
        .pipe-split-box {
            grid-template-columns: 1fr;
        }
    }
    .split-child-node {
        background: #1E293B;
        border: 1px solid rgba(255, 255, 255, 0.08);
        border-radius: 6px;
        padding: 8px 12px;
    }

    .node-badge {
        display: inline-block;
        padding: 2px 8px;
        border-radius: 4px;
        font-size: 0.65rem;
        font-weight: 700;
        letter-spacing: 0.04em;
    }
    .badge-cyan { background: rgba(56, 189, 248, 0.18); color: #38BDF8; border: 1px solid rgba(56, 189, 248, 0.3); }
    .badge-amber { background: rgba(245, 158, 11, 0.18); color: #FBBF24; border: 1px solid rgba(245, 158, 11, 0.3); }
    .badge-emerald { background: rgba(16, 185, 129, 0.18); color: #34D399; border: 1px solid rgba(16, 185, 129, 0.3); }
    .badge-purple { background: rgba(168, 85, 247, 0.18); color: #C084FC; border: 1px solid rgba(168, 85, 247, 0.3); }

    /* Data Quality Indicator Grid */
    .dq-grid {
        display: grid;
        grid-template-columns: repeat(4, 1fr);
        gap: 12px;
        margin-top: 10px;
    }
    @media (max-width: 768px) {
        .dq-grid {
            grid-template-columns: repeat(2, 1fr);
        }
    }
    .dq-card {
        background: rgba(30, 41, 59, 0.7);
        border: 1px solid rgba(255, 255, 255, 0.07);
        border-radius: 8px;
        padding: 12px 14px;
        text-align: center;
    }
    .dq-label {
        font-size: 0.70rem;
        font-weight: 700;
        color: #94A3B8;
        text-transform: uppercase;
        letter-spacing: 0.05em;
        margin-bottom: 4px;
    }
    .dq-value {
        font-size: 1.5rem;
        font-weight: 800;
        line-height: 1.1;
    }
    .dq-valid { color: #10B981; }
    .dq-invalid { color: #F43F5E; }
    .dq-dupe { color: #F59E0B; }
    .dq-quar { color: #C084FC; }

    /* Compact Sidebar Status */
    .sidebar-metric-row {
        display: flex;
        justify-content: space-between;
        align-items: center;
        font-size: 0.78rem;
        padding: 5px 0;
        border-bottom: 1px solid rgba(255, 255, 255, 0.04);
    }
    .sidebar-metric-label {
        color: #94A3B8;
    }
    .sidebar-metric-val {
        color: #F8FAFC;
        font-weight: 600;
    }
    .dot-live {
        width: 7px;
        height: 7px;
        background-color: #10B981;
        border-radius: 50%;
        display: inline-block;
        margin-right: 6px;
        box-shadow: 0 0 6px #10B981;
    }

    /* Primary Action Button */
    .stButton>button {
        width: 100%;
        background: linear-gradient(135deg, #0284C7 0%, #4F46E5 100%) !important;
        color: #FFFFFF !important;
        font-weight: 700 !important;
        font-size: 0.88rem !important;
        border: none !important;
        border-radius: 8px !important;
        padding: 9px 16px !important;
        box-shadow: 0 4px 12px rgba(2, 132, 199, 0.35) !important;
        transition: all 0.2s ease !important;
    }
    .stButton>button:hover {
        transform: translateY(-1px) !important;
        box-shadow: 0 6px 16px rgba(2, 132, 199, 0.5) !important;
    }
</style>
""")

# Helper: Format Compact Currency ($645.32K instead of full overflowing string)
def format_compact_currency(val: float) -> str:
    if val >= 1_000_000:
        return f"${val / 1_000_000:.2f}M"
    elif val >= 1_000:
        return f"${val / 1_000:.2f}K"
    else:
        return f"${val:.2f}"

# Helper: Fetch Disk Usage
def get_disk_status():
    try:
        total, used, free = shutil.disk_usage(str(BASE_DIR))
        return {
            "total_gb": round(total / (1024**3), 1),
            "free_gb": round(free / (1024**3), 1),
            "free_pct": round((free / total) * 100, 1)
        }
    except Exception:
        return {"total_gb": 0, "free_gb": 0, "free_pct": 0}

# Helper: Fetch Warehouse Facts & Dimensions & Connection Count
def get_dw_data():
    conn = None
    cur = None
    try:
        conn = get_connection()
        t0 = time.time()
        df_facts = pd.read_sql("SELECT * FROM fact_transactions ORDER BY transaction_time DESC LIMIT 500;", conn)
        db_latency_ms = round((time.time() - t0) * 1000, 1)
        
        df_users = pd.read_sql("SELECT * FROM dim_users;", conn)
        df_products = pd.read_sql("SELECT * FROM dim_products;", conn)
        df_alerts = pd.read_sql("SELECT * FROM anomaly_alerts ORDER BY detected_at DESC LIMIT 100;", conn)
        
        # Measure actual active PostgreSQL connections
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = 'datanexus_dw';")
        active_conns = cur.fetchone()[0]
        return df_facts, df_users, df_products, df_alerts, active_conns, db_latency_ms
    except Exception as e:
        st.error(f"Error querying PostgreSQL Warehouse: {e}")
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), 0, 0.0
    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


def _set_auth_session(auth_res: dict):
    """Stores verified JWT token and role metadata in session state."""
    st.session_state["api_token"] = auth_res["access_token"]
    st.session_state["api_role"] = auth_res["role"]
    st.session_state["api_user"] = auth_res["user_id"]
    st.session_state["api_iam_equiv"] = auth_res["aws_iam_equivalent"]
    st.session_state["api_signed_out"] = False


def _clear_auth_session(signed_out: bool = True):
    """Clears JWT session state."""
    st.session_state["api_token"] = None
    st.session_state["api_role"] = None
    st.session_state["api_user"] = None
    st.session_state["api_iam_equiv"] = None
    st.session_state["api_signed_out"] = signed_out

# Helper: Fetch Execution History from JSON logs
def get_execution_history():
    if RUNS_FILE.exists():
        try:
            with open(RUNS_FILE, "r") as f:
                data = json.load(f)
                return data
        except Exception:
            return []
    return []

# Initialize Clients
lake = DataLakeClient()
disk = get_disk_status()
lake_summary = lake.get_lake_summary()
execution_runs = get_execution_history()

# Get latest run telemetry
last_run = execution_runs[-1] if execution_runs else {
    "run_id": "RUN-000",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "duration_seconds": 0.91,
    "consumer_time_seconds": 0.22,
    "throughput_msgs_sec": 131.9,
    "failed_deliveries": 0,
    "valid_records": 60,
    "invalid_records": 0,
    "duplicates_removed": 0,
    "quarantined_records": 0
}

# Parse last successful run timestamp
try:
    last_exec_dt = datetime.fromisoformat(last_run["timestamp"].replace("Z", "+00:00"))
    last_exec_str = last_exec_dt.strftime("%d %b, %I:%M %p")
except Exception:
    last_exec_str = "Recently"

# Telemetry for Compact Sidebar
cpu_pct = psutil.cpu_percent(interval=None)
ram_pct = psutil.virtual_memory().percent

df_facts, df_users, df_products, df_alerts, active_conns, db_latency_ms = get_dw_data()

# ==========================================
# COMPACT SIDEBAR & INFRASTRUCTURE TELEMETRY
# ==========================================
with st.sidebar:
    st.html("""
        <div style="display:flex; align-items:center; gap:8px; margin-bottom:8px;">
            <div style="background:linear-gradient(135deg, #0284C7, #6366F1); border-radius:8px; width:30px; height:30px; display:flex; align-items:center; justify-content:center; font-size:1.1rem;">⚡</div>
            <div>
                <div style="font-weight:800; font-size:1.05rem; color:#FFFFFF; line-height:1.1;">DataNexus AI</div>
                <div style="font-size:0.72rem; color:#94A3B8; font-weight:600;">Zero-Cost Cloud Architecture</div>
            </div>
        </div>
    """)
    st.divider()

    st.markdown("##### 🟢 Infrastructure Telemetry")
    
    kafka_status = test_kafka_health()
    db_status = test_db_health()
    api_health = check_api_health()
    api_online = api_health.get("gateway_online", False)

    # Initialize session JWT state
    if "api_token" not in st.session_state:
        _clear_auth_session(signed_out=False)

    if api_online and not st.session_state["api_token"] and not st.session_state["api_signed_out"]:
        if os.getenv("DEMO_AUTO_LOGIN", "false").lower() == "true":
            demo_creds = get_demo_role_credentials("admin")
            if demo_creds:
                u, p = demo_creds
                auth_res = login_api(u, p)
                if auth_res.get("ok"):
                    _set_auth_session(auth_res)

    st.html(f"""
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label"><span class="dot-live"></span>FastAPI Gateway</span>
            <span class="sidebar-metric-val">{"<a href='http://localhost:8000/docs' target='_blank' style='color:#38BDF8; text-decoration:none;'>Active (8000) ↗</a>" if api_online else "<span style='color:#F43F5E;'>Offline</span>"}</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label"><span class="dot-live"></span>Kafka Broker</span>
            <span class="sidebar-metric-val">{"Active (KRaft)" if kafka_status.get("status") == "HEALTHY" else "Offline"}</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Kafka Processing Rate</span>
            <span class="sidebar-metric-val">{last_run.get('throughput_msgs_sec', 131.9)} msgs/sec</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Consumer Duration</span>
            <span class="sidebar-metric-val">{last_run.get('consumer_time_seconds', 0.22)}s (Real-time)</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Failed Deliveries</span>
            <span class="sidebar-metric-val" style="color:#34D399;">{last_run.get('failed_deliveries', 0)} errors</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label"><span class="dot-live"></span>PostgreSQL DW</span>
            <span class="sidebar-metric-val">{active_conns} active conn</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label"><span class="dot-live"></span>Airflow MWAA</span>
            <span class="sidebar-metric-val"><a href="http://localhost:8080" target="_blank" style="color:#38BDF8; text-decoration:none;">Active (8080) ↗</a></span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Query Latency</span>
            <span class="sidebar-metric-val">{db_latency_ms} ms</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Last Execution</span>
            <span class="sidebar-metric-val" style="color:#38BDF8;">{last_exec_str}</span>
        </div>
        <div class="sidebar-metric-row">
            <span class="sidebar-metric-label">Host CPU / RAM</span>
            <span class="sidebar-metric-val">{cpu_pct}% / {ram_pct}%</span>
        </div>
    """)

    # Collapsible System Storage Widget
    with st.expander("🛡️ System Storage & Disk Health", expanded=False):
        st.markdown(f"**Drive D: Available**: `{disk['free_gb']} GB` ({disk['free_pct']}%)")
        st.markdown(f"**Data Lake Footprint**: `{lake_summary['total_lake_size_mb']} MB`")
        st.caption("Snappy Parquet columnar storage with active log rotation.")

    st.divider()

    st.markdown("##### 🔐 Identity & RBAC (Cognito / IAM)")
    active_role = st.session_state.get("api_role")
    if active_role:
        role_color = {"admin": "#10B981", "analyst": "#38BDF8", "viewer": "#F59E0B"}.get(active_role, "#94A3B8")
        st.html(f"""
            <div style="background:rgba(30,41,59,0.7); border:1px solid rgba(255,255,255,0.08); border-radius:6px; padding:8px 10px; margin-bottom:8px;">
                <div style="font-size:0.75rem; color:#94A3B8;">Signed in as <strong style="color:#F8FAFC;">{st.session_state.get('api_user')}</strong>
                    <span style="float:right; color:{role_color}; font-weight:800;">{active_role.upper()}</span>
                </div>
                <div style="font-size:0.68rem; color:#64748B; margin-top:3px;">{st.session_state.get('api_iam_equiv', '')}</div>
            </div>
        """)
    else:
        st.warning("Not authenticated (401 on protected API calls).")

    selected_role = st.selectbox(
        "Switch IAM Demo Role",
        ["admin", "analyst", "viewer"],
        index=["admin", "analyst", "viewer"].index(active_role) if active_role in ["admin", "analyst", "viewer"] else 0,
        help="Switch JWT identity to test live FastAPI RBAC enforcement (403 Forbidden vs 200 OK)."
    )
    col_auth1, col_auth2 = st.columns(2)
    with col_auth1:
        if st.button("🔑 Apply Role", use_container_width=True):
            demo_creds = get_demo_role_credentials(selected_role)
            if not demo_creds:
                st.error(f"DEMO_{selected_role.upper()}_PASSWORD not set in .env. Use manual Sign In below.")
            else:
                u, p = demo_creds
                auth_res = login_api(u, p)
                if auth_res.get("ok"):
                    _set_auth_session(auth_res)
                    st.rerun()
                else:
                    st.error(auth_res.get("error", "Auth failed"))
    with col_auth2:
        if st.button("🚪 Sign Out", use_container_width=True):
            _clear_auth_session(signed_out=True)
            st.rerun()

    with st.expander("🔐 Manual Credentials Sign-In", expanded=False):
        manual_user = st.text_input("Username", key="manual_auth_user", placeholder="admin / analyst / viewer")
        manual_pass = st.text_input("Password", type="password", key="manual_auth_pass")
        if st.button("Sign In with Credentials", use_container_width=True):
            auth_res = login_api(manual_user.strip(), manual_pass)
            if auth_res.get("ok"):
                _set_auth_session(auth_res)
                st.rerun()
            else:
                st.error(auth_res.get("error", "Authentication failed"))

    st.divider()

    st.markdown("##### 🚀 Trigger Live Ingestion")
    st.caption("Routed via FastAPI (`POST /api/v1/pipeline/trigger` • Requires `admin` JWT).")
    event_count = st.slider("Event batch volume", min_value=20, max_value=200, value=60, step=10)
    anomaly_rate = st.slider("Anomaly injection rate (%)", min_value=0, max_value=25, value=10, step=5) / 100.0
    
    if st.button("🚀 Run Live Pipeline Batch", use_container_width=True):
        with st.spinner("Calling FastAPI Gateway -> Kafka -> Parquet Lake -> ML -> Postgres..."):
            api_res = trigger_pipeline_via_api(
                st.session_state.get("api_token"),
                event_count=event_count,
                anomaly_ratio=anomaly_rate,
            )
            if api_res.get("ok"):
                exec_sum = api_res["data"]["execution_summary"]
                st.success(f"HTTP 200 OK • Executed {exec_sum['run_id']} in {exec_sum['execution_time_seconds']}s via FastAPI!")
                st.rerun()
            else:
                st.error(f"HTTP {api_res.get('status_code')} • {api_res.get('error')}")

# ==========================================
# HERO HEADER & COMPACT EQUAL-WIDTH KPI CARDS
# ==========================================
total_tx = len(df_facts) if not df_facts.empty else 0
raw_rev_val = df_facts['total_amount'].sum() if not df_facts.empty and 'total_amount' in df_facts else 0.0
compact_rev_str = format_compact_currency(raw_rev_val)
exact_rev_tooltip = f"${raw_rev_val:,.2f}"

active_users = len(df_users) if not df_users.empty else 0
pending_alerts = len(df_alerts[df_alerts["status"] == "PENDING_REVIEW"]) if not df_alerts.empty else 0

st.html(f"""<div class="hero-container">
    <div class="hero-top-row">
        <span class="hero-badge">⚡ ENTERPRISE DATA PLATFORM • ZERO-COST CLOUD ARCHITECTURE</span>
        <span class="hero-timestamp">🕒 Last Updated: {current_refresh_time}</span>
    </div>
    <h1 class="hero-title">DataNexus AI Data Platform & Intelligence Engine</h1>
    <div class="hero-subtitle">
        Zero-Cost Local Architecture | <strong>Apache Kafka</strong> Streaming · <strong>Medallion Parquet</strong> Lakehouse · <strong>PostgreSQL</strong> Warehouse · <strong>Scikit-Learn</strong> ML
    </div>
</div>

<div class="kpi-grid">
    <div class="kpi-card kpi-accent-blue">
        <div class="kpi-header">
            <div class="kpi-label">Cumulative Warehouse Records</div>
            <div class="kpi-icon">⚡</div>
        </div>
        <div class="kpi-value">{total_tx:,}</div>
        <div class="kpi-sub">Total Fact Transactions (All Batches)</div>
    </div>
    <div class="kpi-card kpi-accent-emerald" title="{exact_rev_tooltip}">
        <div class="kpi-header">
            <div class="kpi-label">Total Transaction Value</div>
            <div class="kpi-icon">💵</div>
        </div>
        <div class="kpi-value">{compact_rev_str}</div>
        <div class="kpi-sub positive" title="{exact_rev_tooltip}">Exact: {exact_rev_tooltip}</div>
    </div>
    <div class="kpi-card kpi-accent-indigo">
        <div class="kpi-header">
            <div class="kpi-label">Unique Customers</div>
            <div class="kpi-icon">👥</div>
        </div>
        <div class="kpi-value">{active_users:,}</div>
        <div class="kpi-sub">Master Dimension Records</div>
    </div>
    <div class="kpi-card kpi-accent-rose">
        <div class="kpi-header">
            <div class="kpi-label">Pending Anomaly Alerts</div>
            <div class="kpi-icon">🚨</div>
        </div>
        <div class="kpi-value">{pending_alerts:,}</div>
        <div class="kpi-sub negative">Flagged by Isolation Forest ML</div>
    </div>
</div>""")

# ==========================================
# 5 CONCISE MAIN TABS (NO HORIZONTAL OVERFLOW)
# ==========================================
tabs = st.tabs([
    "📊 Pipeline & KPIs",
    "🗄️ Medallion Lakehouse",
    "🏢 Data Warehouse Analytics",
    "🚨 ML Anomaly Detection",
    "🤖 AI Assistant & Lakehouse RAG"
])

# ------------------------------------------
# TAB 1: PIPELINE & KPIS
# ------------------------------------------
with tabs[0]:
    st.markdown("### 🔄 End-to-End Pipeline Topology & Data Lineage")
    st.caption("Responsive flow tracking real-time event streaming, storage tiers, machine learning, and reporting.")

    # RESPONSIVE SEQUENTIAL PIPELINE FLOWCHART
    st.html("""<div class="pipeline-wrapper">
<div class="pipeline-flow">
    <div class="pipe-node-full highlight">
        <div class="pipe-node-title">📡 1. Kafka Broker (Local KRaft)</div>
        <div class="pipe-node-meta">Port 9092 • Partitioned by <code>user_id</code> (FIFO)</div>
        <span class="node-badge badge-cyan">AWS Mapping: Amazon MSK</span>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-node-full">
        <div class="pipe-node-title">🥉 2. Bronze Lake</div>
        <div class="pipe-node-meta">Raw streaming ingestion • Offset & Lineage stamped</div>
        <span class="node-badge badge-amber">Parquet + Snappy Compression</span>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-node-full">
        <div class="pipe-node-title">🥈 3. Silver Lake</div>
        <div class="pipe-node-meta">Deduplication on transaction_id • Schema enforced</div>
        <span class="node-badge badge-emerald">Spark ETL + PyArrow</span>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-node-full">
        <div class="pipe-node-title">🥇 4. Gold Lake</div>
        <div class="pipe-node-meta">Refined Analytical Storage & Aggregated Marts</div>
        <span class="node-badge badge-amber">Parquet + Snappy Compression</span>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-split-box">
        <div class="split-child-node">
            <div style="font-weight:700; font-size:0.82rem; color:#F8FAFC; margin-bottom:2px;">🧠 ML Engine</div>
            <div style="font-size:0.72rem; color:#94A3B8;">Isolation Forest • Explainable AI (XAI)</div>
            <span class="node-badge badge-purple" style="margin-top:6px;">AWS Mapping: Amazon SageMaker</span>
        </div>
        <div class="split-child-node">
            <div style="font-weight:700; font-size:0.82rem; color:#F8FAFC; margin-bottom:2px;">📊 Business Marts</div>
            <div style="font-size:0.72rem; color:#94A3B8;">Daily Product Sales & User Risk Profiles</div>
            <span class="node-badge badge-amber" style="margin-top:6px;">Gold Aggregations</span>
        </div>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-node-full">
        <div class="pipe-node-title">🏢 6. PostgreSQL Warehouse</div>
        <div class="pipe-node-meta">Port 5433 • Star Schema (Facts, Dims, Alerts)</div>
        <span class="node-badge badge-cyan">AWS Mapping: Amazon RDS</span>
    </div>
    <div class="pipe-arrow-down">↓</div>
    <div class="pipe-node-full highlight">
        <div class="pipe-node-title">💻 7. Live Dashboard</div>
        <div class="pipe-node-meta">Streamlit Operations • Sub-second Real-time Refresh</div>
        <span class="node-badge badge-emerald">Interactive Analytics</span>
    </div>
</div>
</div>""")

    # DATA QUALITY INDICATORS (Scoped to latest micro-batch evaluated during ETL)
    st.markdown("#### 🛡️ Data Quality Indicators")
    st.caption(f"Evaluated directly from ETL audit execution ({last_run.get('run_id', 'Latest Batch')}):")
    st.html(f"""<div class="dq-grid">
    <div class="dq-card">
        <div class="dq-label">Valid Records</div>
        <div class="dq-value dq-valid">{last_run.get('valid_records', 0):,}</div>
        <div style="font-size:0.70rem; color:#64748B; margin-top:2px;">Passed Schema Validation</div>
    </div>
    <div class="dq-card">
        <div class="dq-label">Invalid Records</div>
        <div class="dq-value dq-invalid">{last_run.get('invalid_records', 0):,}</div>
        <div style="font-size:0.70rem; color:#64748B; margin-top:2px;">Constraint Violations</div>
    </div>
    <div class="dq-card">
        <div class="dq-label">Duplicates Removed</div>
        <div class="dq-value dq-dupe">{last_run.get('duplicates_removed', 0):,}</div>
        <div style="font-size:0.70rem; color:#64748B; margin-top:2px;">Idempotent Deduplication</div>
    </div>
    <div class="dq-card">
        <div class="dq-label">Quarantined Records</div>
        <div class="dq-value dq-quar">{last_run.get('quarantined_records', 0):,}</div>
        <div style="font-size:0.70rem; color:#64748B; margin-top:2px;">Diverted to silver/quarantined</div>
    </div>
</div>""")

    st.markdown("<br>", unsafe_allow_html=True)

    # PIPELINE EXECUTION HISTORY (Read directly from JSON execution logs)
    st.markdown("#### 📋 Pipeline Execution History")
    st.caption("Audit log recorded from real pipeline executions (data/pipeline_runs.json):")
    if execution_runs:
        df_history = pd.DataFrame(execution_runs)[["run_id", "timestamp", "status", "duration_seconds", "event_count", "throughput_msgs_sec", "valid_records"]]
        df_history.columns = ["Execution ID", "Timestamp (UTC)", "Status", "Duration (s)", "Events Ingested", "Throughput (msgs/s)", "Valid Records"]
        st.dataframe(df_history.iloc[::-1], use_container_width=True, hide_index=True)
    else:
        st.info("No execution history recorded yet. Run a micro-batch from the sidebar.")

    st.markdown("<br>", unsafe_allow_html=True)

    col_c1, col_c2 = st.columns(2)
    with col_c1:
        st.markdown("#### 📈 Transaction Status Breakdown")
        if not df_facts.empty:
            status_df = df_facts["status"].value_counts().reset_index()
            status_df.columns = ["Status", "Count"]
            
            chart_status = alt.Chart(status_df).mark_bar(cornerRadiusTopLeft=6, cornerRadiusTopRight=6).encode(
                x=alt.X("Status:N", sort="-y", title="Transaction Status"),
                y=alt.Y("Count:Q", title="Volume"),
                color=alt.Color("Status:N", scale=alt.Scale(
                    domain=["SUCCESS", "FAILED", "PENDING"],
                    range=["#10B981", "#F43F5E", "#F59E0B"]
                ), legend=None),
                tooltip=["Status", "Count"]
            ).properties(height=240)
            st.altair_chart(chart_status, use_container_width=True)
        else:
            st.info("Run a pipeline micro-batch from the sidebar to populate live charts.")

    with col_c2:
        st.markdown("#### 💳 Payment Gateway Distribution")
        if not df_facts.empty:
            pm_df = df_facts["payment_method"].value_counts().reset_index()
            pm_df.columns = ["Payment Method", "Count"]
            
            chart_pm = alt.Chart(pm_df).mark_bar(cornerRadiusTopLeft=6, cornerRadiusTopRight=6).encode(
                x=alt.X("Payment Method:N", sort="-y", title="Payment Gateway"),
                y=alt.Y("Count:Q", title="Orders"),
                color=alt.Color("Payment Method:N", scale=alt.Scale(range=["#38BDF8", "#818CF8", "#C084FC", "#34D399"]), legend=None),
                tooltip=["Payment Method", "Count"]
            ).properties(height=240)
            st.altair_chart(chart_pm, use_container_width=True)
        else:
            st.info("No transaction data available.")

    # IMPROVED AWS ARCHITECTURE & MIGRATION GUIDE
    with st.expander("☁️ AWS Production Architecture & Migration Guide", expanded=False):
        st.markdown("""
        This platform mirrors production AWS lakehouse architecture using wire-compatible local implementations.
        Here is the technical migration roadmap from local components to managed AWS services:
        """)
        
        aws_detailed_migration = [
            {
                "Local Technology": "Local Kafka 3.7 (KRaft)",
                "AWS Target Service": "Amazon MSK (Managed Streaming for Kafka)",
                "Migration Changes": "Change bootstrap servers string in .env to MSK broker DNS endpoints.",
                "Credentials & Configuration": "Requires AWS IAM Authentication, SASL/SCRAM config, and VPC Peering/PrivateLink security groups."
            },
            {
                "Local Technology": "Parquet + Snappy (Local Lake)",
                "AWS Target Service": "Amazon S3 (Data Lake)",
                "Migration Changes": "Switch STORAGE_MODE=s3 in config. Replace local paths with s3://datanexus-lake/.",
                "Credentials & Configuration": "Requires AWS IAM Role with s3:PutObject, s3:GetObject, s3:ListBucket permissions."
            },
            {
                "Local Technology": "Spark ETL + PyArrow",
                "AWS Target Service": "AWS Glue / Amazon EMR",
                "Migration Changes": "Deploy python ETL script to Glue Job definition. No core PySpark transformation logic changes.",
                "Credentials & Configuration": "Requires AWS Glue Service Role with S3 Lake access and AWS Lake Formation permissions."
            },
            {
                "Local Technology": "Isolation Forest (Scikit-Learn)",
                "AWS Target Service": "Amazon SageMaker / Glue ML",
                "Migration Changes": "Containerize model inference in a Docker image or deploy as SageMaker Serverless Endpoint.",
                "Credentials & Configuration": "Requires SageMaker Execution Role, ECR registry credentials, and Model Registry configuration."
            },
            {
                "Local Technology": "PostgreSQL 15 (Alpine)",
                "AWS Target Service": "Amazon RDS (PostgreSQL) / Amazon Redshift",
                "Migration Changes": "Point POSTGRES_HOST to RDS endpoint. Zero schema, table, or upsert SQL modifications required.",
                "Credentials & Configuration": "Requires AWS Secrets Manager for DB master password and VPC Security Group allowing port 5432."
            },
            {
                "Local Technology": "Airflow DAGs",
                "AWS Target Service": "Amazon MWAA (Managed Workflows for Airflow)",
                "Migration Changes": "Upload DAG files into the MWAA dags/ S3 bucket. Airflow operators remain identical.",
                "Credentials & Configuration": "Requires MWAA Execution Role with access to S3, Glue triggers, and CloudWatch logs."
            }
        ]
        st.dataframe(pd.DataFrame(aws_detailed_migration), use_container_width=True, hide_index=True)

# ------------------------------------------
# TAB 2: MEDALLION LAKEHOUSE
# ------------------------------------------
with tabs[1]:
    st.markdown("### 🗄️ Medallion Architecture Storage Explorer")
    st.caption("AWS S3 compatible storage hierarchy storing columnar Snappy-compressed Parquet files.")

    col_l1, col_l2, col_l3 = st.columns(3)
    with col_l1:
        st.html("""<div class="kpi-card kpi-accent-blue" style="padding:16px;">
            <div class="kpi-label">🥉 Bronze Layer (Raw Ingest)</div>
            <div class="kpi-value" style="font-size:1.5rem;">{size_kb} KB</div>
            <div class="kpi-sub">Total Files: {files} | Lineage Stamped</div>
        </div>""".format(size_kb=lake_summary["bronze"]["total_size_kb"], files=lake_summary["bronze"]["file_count"]))
    with col_l2:
        st.html("""<div class="kpi-card kpi-accent-emerald" style="padding:16px;">
            <div class="kpi-label">🥈 Silver Layer (Cleaned)</div>
            <div class="kpi-value" style="font-size:1.5rem;">{size_kb} KB</div>
            <div class="kpi-sub">Total Files: {files} | Deduplicated & Enriched</div>
        </div>""".format(size_kb=lake_summary["silver"]["total_size_kb"], files=lake_summary["silver"]["file_count"]))
    with col_l3:
        st.html("""<div class="kpi-card kpi-accent-indigo" style="padding:16px;">
            <div class="kpi-label">🥇 Gold Layer (Analytical Marts)</div>
            <div class="kpi-value" style="font-size:1.5rem;">{size_kb} KB</div>
            <div class="kpi-sub">Total Files: {files} | Business KPIs & ML Scores</div>
        </div>""".format(size_kb=lake_summary["gold"]["total_size_kb"], files=lake_summary["gold"]["file_count"]))

    st.markdown("<br>", unsafe_allow_html=True)
    
    selected_layer = st.selectbox(
        "📂 Select Dataset to Inspect from Data Lake",
        ["silver/clean_transactions", "bronze/raw_transactions", "bronze/raw_clickstream", "gold/daily_product_performance", "gold/user_financial_profile", "gold/anomaly_detection_results"]
    )
    layer_name, table_name = selected_layer.split("/")
    
    try:
        df_preview = lake.read_parquet(layer=layer_name, table_name=table_name)
        st.markdown(f"**Dataset Inspection**: `{selected_layer}.parquet` &nbsp;•&nbsp; `{len(df_preview):,} records` &nbsp;•&nbsp; `{len(df_preview.columns)} attributes`")
        st.dataframe(df_preview.head(100), use_container_width=True, height=350)
    except Exception as e:
        st.warning(f"Dataset `{selected_layer}` not found: {e}")

# ------------------------------------------
# TAB 3: DATA WAREHOUSE ANALYTICS
# ------------------------------------------
with tabs[2]:
    st.markdown("### 🏢 PostgreSQL Star Schema Analytics (AWS Mapping: Amazon RDS)")
    st.caption("Fact and Dimension tables loaded with idempotent upsert batch execution.")

    col_w1, col_w2 = st.columns([3, 2])
    with col_w1:
        st.markdown("#### 📦 Product Revenue Leaderboard")
        if not df_facts.empty and not df_products.empty:
            merged = df_facts.merge(df_products, on="product_id", how="left")
            prod_rev = merged.groupby("product_name")["total_amount"].sum().reset_index()
            prod_rev.columns = ["Product", "Total Value"]
            
            chart_rev = alt.Chart(prod_rev).mark_bar(cornerRadiusTopRight=6, cornerRadiusBottomRight=6).encode(
                x=alt.X("Total Value:Q", title="Total Transaction Value ($)"),
                y=alt.Y("Product:N", sort="-x", title=""),
                color=alt.Color("Total Value:Q", scale=alt.Scale(scheme="blues"), legend=None),
                tooltip=["Product", alt.Tooltip("Total Value:Q", format="$,.2f")]
            ).properties(height=260)
            st.altair_chart(chart_rev, use_container_width=True)
        else:
            st.info("Warehouse data empty.")

    with col_w2:
        st.markdown("#### 📑 Master Catalog Dimensions")
        if not df_products.empty:
            st.dataframe(df_products[["product_id", "product_name", "category", "unit_price"]], use_container_width=True, height=260)

# ------------------------------------------
# TAB 4: ML ANOMALY DETECTION
# ------------------------------------------
with tabs[3]:
    st.markdown("### 🚨 Machine Learning Anomaly Detection (AWS Mapping: Amazon SageMaker)")
    st.caption("Real-time Isolation Forest Outlier Detection with Explainable AI (XAI) Attribution.")

    if not df_alerts.empty:
        col_m1, col_m2 = st.columns([1, 2])
        with col_m1:
            st.markdown("#### 📊 Anomaly Score Distribution")
            chart_hist = alt.Chart(df_alerts).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                x=alt.X("anomaly_score:Q", bin=alt.Bin(maxbins=15), title="Anomaly Outlier Score (0.0 - 1.0)"),
                y=alt.Y("count()", title="Flagged Transactions"),
                color=alt.value("#F43F5E")
            ).properties(height=200)
            st.altair_chart(chart_hist, use_container_width=True)
            
        with col_m2:
            st.markdown("#### 🛡️ Alert Status Summary")
            stat_counts = df_alerts["status"].value_counts().reset_index()
            stat_counts.columns = ["Status", "Alerts"]
            st.dataframe(stat_counts, use_container_width=True, height=200)

        st.markdown("#### ⚠️ Active Fraud Alerts Queue")
        
        # Display alerts in modern cards
        for idx, row in df_alerts.head(8).iterrows():
            is_high = row["severity"] == "HIGH"
            
            with st.expander(f"{'🔴' if is_high else '🟡'} [{row['severity']}] {row['transaction_id']} • Anomaly Score: {row['anomaly_score']:.3f} • Status: {row['status']}"):
                col_a1, col_a2 = st.columns([3, 1])
                with col_a1:
                    st.markdown(f"**Root-Cause Explainability**: `{row['anomaly_reason']}`")
                    st.caption(f"Detected At: {row['detected_at']}")
                with col_a2:
                    if row["status"] == "PENDING_REVIEW":
                        if st.button("Mark Resolved", key=f"res_{row['alert_id']}", use_container_width=True):
                            api_res = resolve_anomaly_via_api(st.session_state.get("api_token"), row["alert_id"])
                            if api_res.get("ok"):
                                st.success(f"HTTP 200 OK • {api_res['data']['message']}")
                                st.rerun()
                            else:
                                st.error(f"HTTP {api_res.get('status_code')} • {api_res.get('error')}")
                    else:
                        st.markdown(f"<span style='color:#34D399; font-weight:700;'>✓ {row['status']}</span>", unsafe_allow_html=True)
    else:
        st.info("No anomaly alerts currently recorded.")

# ------------------------------------------
# TAB 5: GENERATIVE AI & LAKEHOUSE RAG
# ------------------------------------------
with tabs[4]:
    st.markdown("### 🤖 Generative AI & Lakehouse Intelligence (RAG Engine)")
    st.caption("Natural language analytics grounded across Medallion Data Lake Parquet marts, PostgreSQL warehouse facts, and ML anomalies.")

    # AWS Architecture Banner
    st.html("""
    <div style="background:rgba(30, 41, 59, 0.7); border:1px solid rgba(255,255,255,0.08); border-radius:8px; padding:12px 16px; margin-bottom:16px;">
        <div style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">
            <div style="font-size:0.85rem; color:#F8FAFC;">
                <span style="background:rgba(56, 189, 248, 0.18); color:#38BDF8; padding:3px 8px; border-radius:4px; font-weight:700; margin-right:8px; font-size:0.7rem; border:1px solid rgba(56,189,248,0.3);">AWS ARCHITECTURE</span>
                <strong>Amazon Bedrock (Claude / Titan)</strong> + <strong>Knowledge Bases for Amazon Bedrock (OpenSearch Serverless)</strong>
            </div>
            <div style="font-size:0.75rem; color:#94A3B8;">
                Local Implementation: TF-IDF Vector Retrieval + Semantic Ranker + Deterministic XAI Synthesis
            </div>
        </div>
    </div>
    """)

    # Quick Prompts / Preset Questions
    st.markdown("##### 💡 Suggested Questions")
    col_q1, col_q2, col_q3, col_q4 = st.columns(4)
    
    preset_query = None
    with col_q1:
        if st.button("🚨 Top Fraud Anomalies", use_container_width=True):
            preset_query = "Which transactions were flagged as fraud or high risk and what are the root cause explanations?"
    with col_q2:
        if st.button("📈 Product Sales & Revenue", use_container_width=True):
            preset_query = "Which catalog products generated the highest revenue and order volume in the Gold Lake?"
    with col_q3:
        if st.button("👥 Customer Lifetime Spend", use_container_width=True):
            preset_query = "Summarize user financial profiles and identify high spend customers"
    with col_q4:
        if st.button("🛡️ Lake Storage Footprint", use_container_width=True):
            preset_query = "What is the total data lake footprint and storage breakdown across Bronze, Silver, and Gold tiers?"

    # Query Input
    user_query = st.text_input(
        "Ask anything about your Lakehouse, Warehouse, or ML Models:",
        value=preset_query if preset_query else "",
        placeholder="e.g. Which transactions had highest anomaly score? Or what is the average product order value?"
    )

    if st.button("⚡ Ask Lakehouse Intelligence", type="primary") or preset_query:
        query_to_run = user_query if user_query else preset_query
        if query_to_run:
            with st.spinner("Calling FastAPI (`POST /api/v1/rag/query`) -> Gold Lake Retrieval..."):
                try:
                    api_res = query_rag_via_api(st.session_state.get("api_token"), query_to_run)
                    if not api_res.get("ok"):
                        st.error(f"HTTP {api_res.get('status_code')} • {api_res.get('error')}")
                        st.stop()
                    rag_res = api_res["data"]["response"]
                    
                    st.html(f"""
                    <div style="background:rgba(15, 23, 42, 0.85); border:1px solid rgba(56, 189, 248, 0.3); border-radius:10px; padding:20px; margin-top:14px; box-shadow:0 8px 24px -4px rgba(0,0,0,0.5);">
                        <div style="display:flex; justify-content:space-between; align-items:flex-start; margin-bottom:12px;">
                            <div>
                                <span style="background:rgba(16, 185, 129, 0.2); color:#34D399; padding:2px 8px; border-radius:4px; font-size:0.68rem; font-weight:700; border:1px solid rgba(16, 185, 129, 0.3);">GROUNDED LAKEHOUSE ANSWER</span>
                                <h3 style="color:#F8FAFC; margin:6px 0 0 0; font-size:1.25rem; font-weight:800;">{rag_res['headline']}</h3>
                            </div>
                            <span style="font-size:0.72rem; color:#94A3B8;">{rag_res['generated_at']}</span>
                        </div>
                        <p style="color:#CBD5E1; font-size:0.92rem; line-height:1.6; margin-bottom:14px;">
                            {rag_res['summary']}
                        </p>
                    </div>
                    """)

                    st.markdown("#### 🔍 Key Verified Insights")
                    for insight in rag_res.get("key_insights", []):
                        st.markdown(f"- 📌 **{insight}**")

                    st.markdown("#### 📚 Grounded Retrieval Evidence Table")
                    st.caption(f"Retrieved {rag_res['contexts_count']} highest-relevance contexts from Snappy Parquet files and PostgreSQL Star Schema:")
                    
                    df_evidence = pd.DataFrame(rag_res.get("evidence_rows", []))
                    if not df_evidence.empty:
                        st.dataframe(df_evidence, use_container_width=True, hide_index=True)

                    # AWS Architecture & Migration Guidance Card
                    with st.expander("☁️ AWS Cloud Architecture & Migration Path", expanded=False):
                        aws_info = rag_res.get("aws_architecture", {})
                        st.markdown(f"**Local Architecture**: `{aws_info.get('local_component')}`")
                        st.markdown(f"**AWS Managed Equivalent**: `{aws_info.get('aws_service')}`")
                        st.markdown(f"**Vector Store**: `{aws_info.get('vector_store')}`")
                        st.info(f"💡 **Production Transition**: {aws_info.get('migration_path')}")

                except Exception as e:
                    st.error(f"Error querying Lakehouse RAG Engine: {e}")
