"""UrbanPulse 311 dashboard entry point. Run from the repository root."""

import os

import streamlit as st

st.set_page_config(
    page_title="UrbanPulse 311", page_icon=":material/location_city:",
    layout="wide", initial_sidebar_state="expanded",
)

pages = [
    st.Page("views/business.py", title="Business Analytics", icon=":material/monitoring:", default=True),
    st.Page("views/pipeline_health.py", title="Pipeline Health", icon=":material/account_tree:"),
    st.Page("views/data_quality.py", title="Data Quality", icon=":material/fact_check:"),
    st.Page("views/assistant.py", title="AI Assistant", icon=":material/auto_awesome:"),
]
page = st.navigation(pages, position="hidden")

with st.sidebar:
    st.html("""
        <div style="padding:14px 0 8px;font-weight:750;font-size:1.65rem;letter-spacing:-.04em">
            UrbanPulse <span style="color:#58DFCA">311</span>
        </div>
        <div style="color:#B4CAD9;font-size:.76rem;letter-spacing:.12em">
            NEW YORK CITY
        </div>
    """)
    st.divider()
    for item in pages:
        st.page_link(item, label=item.title, icon=item.icon)
    st.divider()
    st.caption("NYC Open Data · 311 service requests")

# Mode is controlled by the operator. Never fall back to local data for unknown modes.
mode = os.getenv("URBANPULSE_DASHBOARD_MODE", "local").strip().lower()
if mode != "local":
    st.error("Local dashboard only. Unset URBANPULSE_DASHBOARD_MODE to continue.")
    st.stop()

st.html("""
<style>
.st-key-business_metrics [data-testid="stElementContainer"] {min-width: 145px}
[data-testid="stMetric"] {
    background: white;
    border-radius: 12px;
}
[data-testid="stMetricValue"] {font-size: clamp(1.05rem, 1.8vw, 2rem)}
[data-testid="stMetric"] {border-top: 3px solid #008779}
.st-key-quality_warnings [data-testid="stMetric"] {border-top-color: #B57408}
.st-key-quality_failed [data-testid="stMetric"],
.st-key-runs_failed [data-testid="stMetric"] {border-top-color: #BC404B}
.st-key-quality_not_evaluated [data-testid="stMetric"],
.st-key-quality_unavailable [data-testid="stMetric"] {border-top-color: #8796A5}
.st-key-runs_active [data-testid="stMetric"] {border-top-color: #3875AC}
[data-testid="stMainBlockContainer"] {max-width: 1600px; padding-inline: 3vw}
</style>
""")
st.title(page.title, anchor=False)
page.run()
