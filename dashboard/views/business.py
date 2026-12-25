"""Interactive analytics from local Gold aggregates."""

from datetime import UTC, datetime, timedelta

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from queries import agency_summary, gold_path, load_gold

TEAL = "#00796D"
NAVY = "#183E5B"
COLORS = [TEAL, NAVY, "#E8A23D", "#6674C4", "#D76961", "#87C9C2", "#8796A5"]
LABELS = ("Total requests", "Open", "Closed", "Closure rate", "Avg. resolution")


def metrics(values):
    with st.container(horizontal=True, wrap=True, key="business_metrics"):
        for label, value in zip(LABELS, values):
            st.metric(label, value, border=True)


def reset_filters():
    for key in ("dates", "boroughs", "agencies"):
        st.session_state.pop(key, None)


def chart(fig, height=270, *, left=8, bottom=8):
    fig.update_layout(
        height=height, margin=dict(l=left, r=18, t=12, b=bottom),
        font=dict(color=NAVY, size=12), paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)", hoverlabel=dict(bgcolor=NAVY, font_color="white"),
    )
    st.plotly_chart(fig, width="stretch", theme=None, config={"displayModeBar": False})


def render():
    header, refresh = st.columns([5, 1], vertical_alignment="center")
    if refresh.button("Refresh", icon=":material/refresh:", width="stretch"):
        load_gold.clear()
    try:
        with st.spinner("Reading Gold analytics…"):
            data, fetched = load_gold(gold_path())
    except (duckdb.Error, OSError, ValueError, OverflowError):
        header.badge("LOCAL · NOT CONNECTED", color="gray")
        st.warning("Gold is unavailable. Check the data location and wait for any DuckDB writer to finish, then refresh.")
        metrics(["—"] * 5)
        st.caption("Coverage and refresh time unavailable")
        return

    header.badge("LOCAL · GOLD", color="green")
    header.caption(f"Dashboard data read {fetched:%Y-%m-%d %H:%M:%S} UTC · Cached for up to 5 minutes")
    if data.empty:
        st.info("The Gold fact table is empty.")
        metrics(["0", "0", "0", "—", "—"])
        return

    latest = data.latest_update.max()
    if pd.isna(latest):
        st.warning("Latest source update unavailable.")
    else:
        latest = latest.tz_convert("UTC")
        message = f"Latest source update in Gold: {latest:%Y-%m-%d %H:%M} UTC"
        if datetime.now(UTC) - latest > timedelta(hours=48):
            st.warning(message + " · More than 48 hours old.")
        else:
            st.caption(message)

    missing_dates = int(data.loc[data.request_date.isna(), "requests"].sum())
    if missing_dates:
        st.warning(f"{missing_dates:,} requests have no usable creation date and are excluded from date filters.")
        data = data.dropna(subset=["request_date"])
    if data.empty:
        metrics(["—"] * 5)
        return

    first, last = data.request_date.min().date(), data.request_date.max().date()
    st.caption(
        f"Partial historical coverage · {first:%b %d, %Y} – {last:%b %d, %Y} · "
        f"{data.request_date.nunique():,} dates represented. Missing days are not zero-volume days."
    )
    dates, boroughs, agencies, reset = st.columns([3, 2, 2, 1], vertical_alignment="bottom")
    period = dates.date_input("Creation dates", (first, last), min_value=first, max_value=last,
                              key="dates")
    areas = boroughs.multiselect("Borough", sorted(data.borough.unique()), key="boroughs",
                                 placeholder="All boroughs")
    teams = agencies.multiselect("Agency", sorted(data.agency.unique()), key="agencies",
                                 placeholder="All agencies")
    reset.button("Reset", on_click=reset_filters, width="stretch")
    if len(period) != 2:
        st.info("Choose both a start and an end date.")
        return

    rows = data[data.request_date.between(pd.Timestamp(period[0]), pd.Timestamp(period[1]))]
    if areas:
        rows = rows[rows.borough.isin(areas)]
    if teams:
        rows = rows[rows.agency.isin(teams)]
    if rows.empty:
        st.info("No observations for this selection. Expand the dates or reset the filters.")
        metrics(["—"] * 5)
        return

    statuses = rows.groupby("status").requests.sum().sort_values(ascending=False)
    total, closed, measured = rows.requests.sum(), rows.closed.sum(), rows.measured.sum()
    avg = f"{rows.hours.sum() / measured:,.1f} h" if measured else "—"
    metrics([f"{total:,}", f"{statuses.get('Open', 0):,}", f"{closed:,}", f"{closed/total:.2%}", avg])
    st.caption(
        f"Open counts only the Open status. {total - closed:,} requests are not marked Closed. "
        f"Average based on {measured:,} valid resolution times."
    )

    with st.container(border=True):
        st.subheader("Daily request volume", anchor=False)
        daily = rows.groupby("request_date").requests.sum()
        daily = daily.reindex(pd.date_range(*period))
        fig = go.Figure(go.Scatter(
            x=daily.index, y=daily.values, mode="lines+markers", connectgaps=False,
            line=dict(color=TEAL, width=2), marker=dict(size=4),
            hovertemplate="%{x|%b %d, %Y}<br>%{y:,.0f} requests<extra></extra>",
        ))
        fig.update_yaxes(
            rangemode="tozero", gridcolor="#E4ECF1", tickformat=",.0f",
            automargin=True, minallowed=0, title="Requests",
            dtick=1 if daily.max() <= 5 else None,
        )
        fig.update_xaxes(showgrid=False, automargin=True, nticks=8, tickangle=0)
        chart(fig, height=340, left=84, bottom=58)
        st.caption("Gaps indicate dates without matching records. Drag across the chart to zoom.")

    left, right = st.columns([1.2, 1])
    with left.container(border=True):
        st.subheader("Borough distribution", anchor=False)
        counts = rows.groupby("borough").requests.sum().sort_values()
        fig = go.Figure(go.Bar(
            x=counts.values, y=counts.index, orientation="h", marker_color=TEAL,
            texttemplate="%{x:,.0f}", textposition="outside", cliponaxis=False,
            hovertemplate="%{y}<br>%{x:,.0f} requests<extra></extra>",
        ))
        fig.update_xaxes(range=[0, counts.max() * 1.25], visible=False)
        fig.update_yaxes(automargin=True)
        chart(fig)
    with right.container(border=True):
        st.subheader("Request status", anchor=False)
        fig = go.Figure(go.Pie(
            labels=statuses.index, values=statuses.values, hole=.68, sort=False,
            marker=dict(colors=COLORS), textinfo="none",
            hovertemplate="%{label}<br>%{value:,.0f} requests · %{percent}<extra></extra>",
        ))
        fig.update_layout(legend=dict(y=.5, x=1.0))
        chart(fig)

    with st.container(border=True):
        st.subheader("Agency performance", anchor=False)
        st.dataframe(
            agency_summary(rows), hide_index=True, width="stretch",
            column_config={
                "agency": "Agency", "requests": "Requests", "closed": "Closed",
                "measured": "Valid durations",
                "closure_rate": st.column_config.NumberColumn("Closure rate", format="%.2f%%"),
                "average_hours": st.column_config.NumberColumn("Avg. hours", format="%.1f"),
            },
        )


render()
