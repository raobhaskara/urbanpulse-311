"""Dagster execution history and processing timestamps. No database access."""

from datetime import UTC, datetime, timedelta

import httpx
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dagster_api import GOLD, SILVER, load_health
from urbanpulse_311.dagster_monitoring import STALE_AFTER_HOURS

LABELS = ("Successful", "Failed", "Active", "Success rate")
COLORS = {"SUCCESS": "#00796D", "FAILURE": "#BC404B", "CANCELED": "#8796A5"}


def metrics(runs):
    values = ["—"] * 4
    if runs is not None:
        statuses = [run["Status"] for run in runs]
        passed, failed = statuses.count("SUCCESS"), statuses.count("FAILURE")
        active = sum(s in {"STARTING", "STARTED", "CANCELING"} for s in statuses)
        rate = f"{passed / (passed + failed):.1%}" if passed + failed else "—"
        values = [passed, failed, active, rate]
    for col, label, value in zip(st.columns(4), LABELS, values):
        with col.container(key=f"runs_{label.lower().replace(' ', '_')}"):
            st.metric(label, value, border=True)


def freshness(label, when, detail):
    with st.container(border=True):
        st.markdown(f"**{label}**")
        if when is None:
            st.badge("Unavailable", color="gray")
            st.write("—")
        else:
            stale = datetime.now(UTC) - when > timedelta(hours=STALE_AFTER_HOURS)
            st.badge("Stale" if stale else "Fresh", color="orange" if stale else "green")
            st.write(f"{when:%d %b %Y · %H:%M} UTC")
        st.caption(detail)


def render():
    header, refresh = st.columns([5, 1], vertical_alignment="center")
    if refresh.button("Refresh", icon=":material/refresh:", width="stretch"):
        load_health.clear()
    try:
        with st.spinner("Reading Dagster history…"):
            health = load_health()
    except (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError, OSError, OverflowError):
        header.badge("LOCAL · NOT CONNECTED", color="gray")
        st.warning("Dagster history is unavailable. Check that the local webserver is running and refresh.")
        metrics(None)
        return

    header.badge("LOCAL · DAGSTER", color="green")
    header.caption(f"Read {health['read_at']:%Y-%m-%d %H:%M:%S} UTC · Cached for up to 30 seconds")
    runs = health["runs"]
    metrics(runs)
    if runs is not None:
        st.caption(f"{len(runs)} UrbanPulse runs among the latest 50 instance runs. "
                   "Success rate uses successes and failures only. Active excludes queued runs.")
        if runs and runs[0]["Status"] == "FAILURE":
            st.error(f"Latest run failed · {runs[0]['Job']}. Inspect the run in Dagster.")

    st.subheader("Processing freshness", anchor=False)
    st.caption(f"Stale after {STALE_AFTER_HOURS} hours · Processing timestamps do not guarantee source completeness.")
    materials = health["materials"]
    for col, values in zip(st.columns(4), (
        ("Last successful ingestion", health["ingestion"], "Incremental job · Includes skips"),
        ("Bronze publication", health["published"], "Last 25 incremental events · "
         + (health["action"] or "No confirmed write")),
        ("Silver current", materials.get(SILVER), "Last asset materialization"),
        ("Gold refresh", health["analytics"], "Last successful analytics job"),
    )):
        with col:
            freshness(*values)
    with st.expander("Gold materializations"):
        st.table([{"Model": key, "Last materialization (UTC)":
                   materials[key].strftime("%Y-%m-%d %H:%M:%S") if materials.get(key) else "Unavailable"}
                  for key in GOLD])

    if runs is None:
        st.warning("Recent run history is unavailable.")
        return
    if not runs:
        st.info("No UrbanPulse executions in the recent run window.")
        return

    frame = pd.DataFrame(runs)
    completed = frame.dropna(subset=["Duration (s)"]).sort_values("Submitted (UTC)")
    with st.container(border=True):
        st.subheader("Execution duration", anchor=False)
        if completed.empty:
            st.caption("No completed durations available.")
        else:
            fig = go.Figure()
            for status, group in completed.groupby("Status"):
                fig.add_scatter(
                    x=group["Submitted (UTC)"], y=group["Duration (s)"], text=group.Job,
                    mode="markers", name=status.title(),
                    marker=dict(color=COLORS.get(status, "#6674C4"), size=11),
                    hovertemplate="%{text}<br>%{x|%b %d, %H:%M} UTC · %{y:.2f} s<extra>%{fullData.name}</extra>",
                )
            fig.update_layout(height=285, margin=dict(l=65, r=24, t=28, b=56),
                              legend=dict(orientation="h", y=1.18),
                              paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
            fig.update_yaxes(title="Seconds", rangemode="tozero", automargin=True, gridcolor="#E4ECF1")
            fig.update_xaxes(automargin=True)
            st.plotly_chart(fig, width="stretch", theme=None, config={"displayModeBar": False})
    st.subheader("Recent executions", anchor=False)
    st.caption("Duration excludes queue time. A dash means timing is unavailable.")
    frame["Submitted (UTC)"] = frame["Submitted (UTC)"].dt.strftime("%Y-%m-%d %H:%M:%S")
    frame["Duration (s)"] = frame["Duration (s)"].map(lambda x: "—" if pd.isna(x) else f"{x:,.2f}")
    st.dataframe(frame, hide_index=True, width="stretch")


render()
