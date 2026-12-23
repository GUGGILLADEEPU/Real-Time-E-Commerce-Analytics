import streamlit as st
import pandas as pd
import time
import json
import urllib.request
from urllib.error import HTTPError, URLError

# Wide scale application setup layout
st.set_page_config(page_title="Real-Time E-Commerce Analytics", layout="wide")
st.title("🛒 Real-Time E-Commerce Analytics Dashboard")

API_BASE_URL = "http://localhost:8000"
DATA_PATHS = {
    "category_sales": "/category-sales",
    "top_products": "/top-products",
    "kpis": "/kpis",
    "anomalies": "/anomalies",
}


def fetch_json(endpoint: str) -> list[dict]:
    url = f"{API_BASE_URL}{endpoint}"
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            if response.getcode() != 200:
                return []
            data = json.load(response)
            return data.get("data", [])
    except (HTTPError, URLError, ValueError):
        return []


def load_data(endpoint: str) -> pd.DataFrame:
    records = fetch_json(endpoint)
    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)
    df.columns = [str(col).strip() for col in df.columns]
    return df

# Primary placeholder tracking interactive layout
placeholder = st.empty()

# Initialize cache variables before the loop to prevent screen flashing during PySpark's overwrite cycle
last_kpis = pd.DataFrame()
last_cat_sales = pd.DataFrame()
last_top_prod = pd.DataFrame()
last_anomalies = pd.DataFrame()

# Dashboard auto-refresh core
while True:
    with placeholder.container():
        
        # Sequentially acquire latest available analytics data from FastAPI
        curr_kpis = load_data(DATA_PATHS["kpis"])
        df_kpis = curr_kpis if not curr_kpis.empty else last_kpis
        if not curr_kpis.empty:
            last_kpis = curr_kpis
        
        curr_cat_sales = load_data(DATA_PATHS["category_sales"])
        df_cat_sales = curr_cat_sales if not curr_cat_sales.empty else last_cat_sales
        if not curr_cat_sales.empty:
            last_cat_sales = curr_cat_sales
        
        curr_top_prod = load_data(DATA_PATHS["top_products"])
        df_top_prod = curr_top_prod if not curr_top_prod.empty else last_top_prod
        if not curr_top_prod.empty:
            last_top_prod = curr_top_prod
        
        curr_anomalies = load_data(DATA_PATHS["anomalies"])
        df_anomalies = curr_anomalies if not curr_anomalies.empty else last_anomalies
        if not curr_anomalies.empty:
            last_anomalies = curr_anomalies
        
        # ------------------------------------------------------------------------------
        #  KPIs Visualization Setup
        # ------------------------------------------------------------------------------
        st.subheader("📊 Live KPIs")
        kpi1, kpi2, kpi3 = st.columns(3)
        
        if not df_kpis.empty:
            latest_kpi = df_kpis.iloc[0]
            kpi1.metric("Total Revenue", f"${latest_kpi.get('total_revenue_overall', 0):,.2f}")
            kpi2.metric("Avg Order Value", f"${latest_kpi.get('average_order_value', 0):,.2f}")
            kpi3.metric("Total Transactions", int(latest_kpi.get('total_transactions', 0)))
        else:
            kpi1.metric("Total Revenue", "$0.00")
            kpi2.metric("Avg Order Value", "$0.00")
            kpi3.metric("Total Transactions", "0")

        st.markdown("---")

        col1, col2 = st.columns(2)
        
        # ------------------------------------------------------------------------------
        #  Category Sales & Revenue Trends Visualizations
        # ------------------------------------------------------------------------------
        with col1:
            st.subheader("📈 Category Revenue (Last 5-Mins)")
            if not df_cat_sales.empty:
                if 'window_end' in df_cat_sales.columns:
                    # Dynamically aggregate the last 5 sliding minutes without impacting PySpark streaming latency
                    df_cat_sales['window_end_dt'] = pd.to_datetime(df_cat_sales['window_end'])
                    max_window_dt = df_cat_sales['window_end_dt'].max()
                    time_threshold = max_window_dt - pd.Timedelta(minutes=5)
                    
                    latest_sales = df_cat_sales[df_cat_sales['window_end_dt'] > time_threshold]
                    cat_summary = latest_sales.groupby("category")["total_revenue"].sum().reset_index()
                    st.bar_chart(cat_summary.set_index("category"))
                else:
                    cat_summary = df_cat_sales.groupby("category")["total_revenue"].sum().reset_index()
                    st.bar_chart(cat_summary.set_index("category"))
            else:
                st.info("Awaiting category sales initialization...")

            st.subheader("⏱️ Time-Series Revenue Tracker")
            if not df_cat_sales.empty and 'window_end' in df_cat_sales.columns:
                time_series = df_cat_sales.groupby("window_end")["total_revenue"].sum().reset_index()
                st.line_chart(time_series.set_index("window_end"))
            else:
                st.info("Awaiting time-series records...")

        # ------------------------------------------------------------------------------
        #  Leaderboards and Exception Trapping
        # ------------------------------------------------------------------------------
        with col2:
            st.subheader("🏆 Top Selling Products")
            if not df_top_prod.empty:
                top_10 = df_top_prod.sort_values(by="total_revenue", ascending=False).head(10)
                st.dataframe(top_10[["product_id", "category", "total_orders", "total_revenue"]].reset_index(drop=True), use_container_width=True)
            else:
                st.info("Awaiting leading product accumulations...")

            st.subheader("🚨 Real-Time Anomaly Alerts")
            if not df_anomalies.empty:
                count = len(df_anomalies)
                st.error(f"Attention | Anomalous Transactions Caught: {count}")
                if 'timestamp' in df_anomalies.columns:
                    anom_display = df_anomalies.sort_values(by="timestamp", ascending=False).head(10)
                else:
                    anom_display = df_anomalies.tail(10)
                st.dataframe(anom_display, use_container_width=True)
            else:
                st.success("State Normal. No anomalies flagged concurrently.")

    # Refresh metric blocks automatically
    time.sleep(3)
