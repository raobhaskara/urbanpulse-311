"""Display current Dagster evaluations. SQL is displayed only, never executed."""

import httpx
import streamlit as st

from dagster_api import load_quality

COLORS = {
    "Failed": "red", "Warning": "orange", "Unavailable": "gray",
    "Not evaluated": "gray", "Passed": "green",
}


def summary(checks):
    values = {"Total checks": len(checks), "Passed": 0, "Warnings": 0,
              "Failed": 0, "Not evaluated": 0}
    for item in checks:
        result = item["Result"]
        label = "Warnings" if result == "Warning" else result
        values[label] = values.get(label, 0) + 1
    with st.container(horizontal=True, wrap=True):
        for label, value in values.items():
            key = label.lower().replace(" ", "_")
            with st.container(key=f"quality_{key}"):
                st.metric(label, value if checks else "—", border=True)


def render():
    header, refresh = st.columns([5, 1], vertical_alignment="center")
    if refresh.button("Refresh", icon=":material/refresh:", width="stretch"):
        load_quality.clear()
    try:
        with st.spinner("Reading check evaluations…"):
            checks, fetched = load_quality()
    except (httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError, OSError, OverflowError):
        header.badge("LOCAL · NOT CONNECTED", color="gray")
        st.warning("Check history is unavailable or incomplete. Check Dagster and reload the code location.")
        summary([])
        return

    header.badge("LOCAL · DAGSTER", color="green")
    header.caption(f"Read {fetched:%Y-%m-%d %H:%M:%S} UTC · Cached for up to 60 seconds")
    summary(checks)
    st.caption("All registered checks on the latest materializations. A successful job can still have warnings or failures.")
    if any(c["Result"] == "Unavailable" for c in checks):
        st.info("Unavailable means an execution has no usable result. Not evaluated means there is no check execution for the current materialization.")

    left, right = st.columns(2)
    kind = left.selectbox("Check type", ["All", "Native Dagster", "dbt"])
    status = right.selectbox("Result", ["All", *COLORS])
    visible = [c for c in checks if kind in ("All", c["Type"]) and status in ("All", c["Result"])]
    visible.sort(key=lambda c: (list(COLORS).index(c["Result"]), c["Check"]))
    if not visible:
        st.info("No checks match these filters.")
        return
    st.subheader(f"Check results · {len(visible)} of {len(checks)}", anchor=False)
    st.dataframe(
        [{"Failure severity" if k == "Severity" else k: v
          for k, v in c.items() if k != "details"} for c in visible],
        width="stretch", hide_index=True,
        column_order=["Result", "Check", "Type", "Asset", "Failure severity", "Evaluated (UTC)"],
        column_config={
            "Result": st.column_config.TextColumn(width=115),
            "Type": st.column_config.TextColumn(width=125),
            "Failure severity": st.column_config.TextColumn(width=135),
            "Evaluated (UTC)": st.column_config.TextColumn(width=175),
        },
    )

    with st.container(border=True):
        st.subheader("Check details", anchor=False)
        options = {f"{c['Check']} · {c['Asset']}": c for c in visible}
        selected = options[st.selectbox("Inspect a check", list(options))]
        result = selected["Result"]
        st.badge(result, color=COLORS[result])
        st.caption(f"Failure severity · {selected['Severity']} · Evaluated (UTC) · {selected['Evaluated (UTC)']}")
        details = selected["details"]
        for key, value in details.items():
            if isinstance(value, int):
                st.write(f"**{key.replace('_', ' ').capitalize()}** · {value:,}")
        if "sql_scope" in details:
            st.caption(details["sql_scope"])
        for key in ("validation_sql", "investigation_sql"):
            if key in details:
                st.markdown(f"**{key.split('_')[0].capitalize()} SQL**")
                st.code(details[key], language="sql")
        if not any(key in details for key in ("validation_sql", "investigation_sql")):
            st.caption("No SQL was attached to this evaluation.")


render()
