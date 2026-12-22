"""Run with: streamlit run dashboard.py   (reads data/warehouse.duckdb, or $WAREHOUSE_PATH)"""
import streamlit as st

from dashboard_data import WarehouseUnavailable, connect, load
from warehouse import DEFAULT_PATH

st.set_page_config(page_title="E-commerce data platform", layout="wide")
st.title("E-commerce data platform")
st.caption(f"Reads from DuckDB: {DEFAULT_PATH}. Reload the page to refresh.")

try:
    con = connect(DEFAULT_PATH)
    try:
        data = load(con)
    finally:
        con.close()
except WarehouseUnavailable as problem:
    st.warning(str(problem))
    st.stop()

if data["raw_total"] == 0 and data["daily"].empty:
    st.info("The database is empty. No events have been processed yet. Run `producer.py` and then `consumer.py`, or trigger the Airflow DAG.")

st.header("Data quality")
quarantined, duplicates, late = st.columns(3)
quarantined.metric("Quarantined events", data["quarantined"], help="Malformed events rejected and stored in RustFS")
duplicates.metric("Duplicate events", data["duplicates"], help="Repeat copies of an event_id, not loaded")
late.metric("Late events", data["late"], help="Accepted events created more than 1 hour after they happened")

st.header("Daily orders")
daily = data["daily"]
if daily.empty:
    st.info("No daily summary yet. It is built after events are processed.")
else:
    left, middle, right = st.columns(3)
    with left:
        st.subheader("Order count")
        st.bar_chart(daily, x="order_date", y="order_count")
    with middle:
        st.subheader("Product revenue (GBP)")
        st.bar_chart(daily, x="order_date", y="product_revenue")
    with right:
        st.subheader("Cancelled orders")
        st.bar_chart(daily, x="order_date", y="cancelled_order_count")
    st.caption("Dates come from event_time. Product revenue excludes postage and manual charges, which are shown separately below.")
    st.dataframe(
        daily.rename(
            columns={
                "order_date": "Order date",
                "order_count": "Orders",
                "product_revenue": "Product revenue",
                "postage_revenue": "Postage",
                "manual_charges": "Manual charges",
                "cancelled_order_count": "Cancelled orders",
            }
        ),
        hide_index=True,
        width="stretch",
    )

st.header("Pipeline runs")
success, failure = st.columns(2)
with success:
    st.subheader("Latest successful run")
    if data["last_success"]:
        run_id, at = data["last_success"]
        st.write(f"Run: `{run_id}`")
        st.write(f"Recorded at: {at} (UTC)")
    else:
        st.info("No successful run has been recorded yet.")
with failure:
    st.subheader("Latest failure and recovery")
    if not data["last_failure"]:
        st.success("No failed run has been recorded.")
    else:
        run_id, at, tasks = data["last_failure"]
        st.write(f"Failed run: `{run_id}` at {at} (UTC)")
        st.write(f"Failed tasks: {tasks or 'unknown'}")
        if data["recovery"]:
            st.success(f"Recovered: run `{data['recovery'][0]}` succeeded at {data['recovery'][1]} (UTC).")
        else:
            st.error("Not recovered: no successful run has been recorded since this failure.")
st.caption("Only runs that end in failure are listed. A task that failed and then succeeded on an Airflow retry counts as a successful run.")
