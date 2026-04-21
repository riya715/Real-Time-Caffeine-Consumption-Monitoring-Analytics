import streamlit as st
import pandas as pd
import mysql.connector
import plotly.express as px
from datetime import datetime

# ── Page config ───────────────────────────────────────────────
st.set_page_config(
    page_title="Caffeine Monitor",
    page_icon="☕",
    layout="wide"
)

# ── DB connection ─────────────────────────────────────────────
def get_connection():
    return mysql.connector.connect(
        host="localhost",
        user="root",
        password="12345678",   # <-- change this
        database="caffeine_db"
    )

# ── Data loaders — Main pipeline ──────────────────────────────
@st.cache_data(ttl=5)
def load_events():
    db = get_connection()
    df = pd.read_sql("""
        SELECT * FROM events
        ORDER BY event_time DESC LIMIT 2000
    """, db)
    db.close()
    return df

@st.cache_data(ttl=5)
def load_alerts():
    db = get_connection()
    df = pd.read_sql("""
        SELECT * FROM alerts
        ORDER BY alert_time DESC LIMIT 50
    """, db)
    db.close()
    return df

@st.cache_data(ttl=5)
def load_summary_stats():
    db = get_connection()
    df = pd.read_sql("""
        SELECT
            COUNT(*)                   AS total_events,
            SUM(caffeine_mg)           AS total_mg,
            ROUND(AVG(caffeine_mg), 1) AS avg_mg_per_event,
            COUNT(DISTINCT user_id)    AS unique_users
        FROM events
        WHERE DATE(event_time) = CURDATE()
    """, db)
    db.close()
    return df

# ── Data loaders — Spark aggregations ─────────────────────────
@st.cache_data(ttl=10)
def load_spark_city():
    db = get_connection()
    df = pd.read_sql("""
        SELECT city,
               SUM(total_mg)    AS total_mg,
               SUM(event_count) AS event_count,
               MAX(window_start) AS latest_window
        FROM spark_city_agg
        GROUP BY city
        ORDER BY total_mg DESC
    """, db)
    db.close()
    return df

@st.cache_data(ttl=10)
def load_spark_bev():
    db = get_connection()
    df = pd.read_sql("""
        SELECT beverage_type, brand,
               SUM(drink_count) AS drink_count,
               SUM(total_mg)    AS total_mg
        FROM spark_bev_agg
        GROUP BY beverage_type, brand
        ORDER BY drink_count DESC
    """, db)
    db.close()
    return df

@st.cache_data(ttl=10)
def load_spark_age():
    db = get_connection()
    df = pd.read_sql("""
        SELECT age_group,
               SUM(total_mg)    AS total_mg,
               SUM(event_count) AS event_count
        FROM spark_age_agg
        GROUP BY age_group
        ORDER BY age_group
    """, db)
    db.close()
    return df

@st.cache_data(ttl=10)
def load_spark_alerts():
    db = get_connection()
    df = pd.read_sql("""
        SELECT user_id, max_cumulative_mg, window_start
        FROM spark_alerts_agg
        ORDER BY max_cumulative_mg DESC
        LIMIT 50
    """, db)
    db.close()
    return df

@st.cache_data(ttl=10)
def load_spark_city_window():
    """For the windowed time-series chart."""
    db = get_connection()
    df = pd.read_sql("""
        SELECT window_start, city, total_mg, event_count
        FROM spark_city_agg
        ORDER BY window_start DESC
        LIMIT 200
    """, db)
    db.close()
    return df

# ── Tabs ──────────────────────────────────────────────────────
tab1, tab2 = st.tabs(["☕ Live Pipeline", "⚡ Spark Analytics"])

# ═══════════════════════════════════════════════════════════════
# TAB 1 — Main consumer pipeline (unchanged)
# ═══════════════════════════════════════════════════════════════
with tab1:
    st.title("☕ Public Caffeine Monitoring Dashboard")
    st.caption(f"Last refreshed: {datetime.now().strftime('%H:%M:%S')} · Source: Kafka → consumer.py → MySQL")

    df     = load_events()
    alerts = load_alerts()
    stats  = load_summary_stats()

    if df.empty:
        st.warning("No data yet. Make sure producer.py and consumer.py are running.")
        st.stop()

    df['event_time'] = pd.to_datetime(df['event_time'])
    df['hour']       = df['event_time'].dt.hour

    # KPI row
    st.subheader("Today at a glance")
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Total Events",        int(stats['total_events'].iloc[0]))
    k2.metric("Total Caffeine (mg)", int(stats['total_mg'].iloc[0] or 0))
    k3.metric("Avg per Drink (mg)",  float(stats['avg_mg_per_event'].iloc[0] or 0))
    k4.metric("Unique Users",        int(stats['unique_users'].iloc[0]))
    k5.metric("Alerts Triggered",    len(alerts))

    st.divider()

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Hourly caffeine intake")
        hourly = df.groupby('hour')['caffeine_mg'].sum().reset_index()
        hourly.columns = ['Hour', 'Total mg']
        st.plotly_chart(px.bar(hourly, x='Hour', y='Total mg',
            color='Total mg', color_continuous_scale='Oranges'),
            use_container_width=True)

    with col2:
        st.subheader("City-wise consumption")
        city_df = df.groupby('city')['caffeine_mg'].sum().reset_index()
        city_df.columns = ['City', 'Total mg']
        city_df = city_df.sort_values('Total mg', ascending=True)
        st.plotly_chart(px.bar(city_df, x='Total mg', y='City',
            orientation='h', color='Total mg', color_continuous_scale='Teal'),
            use_container_width=True)

    col3, col4 = st.columns(2)
    with col3:
        st.subheader("Beverage popularity")
        bev_df = df['beverage_type'].value_counts().reset_index()
        bev_df.columns = ['Beverage', 'Count']
        st.plotly_chart(px.pie(bev_df, names='Beverage', values='Count',
            color_discrete_sequence=px.colors.sequential.Oranges_r),
            use_container_width=True)

    with col4:
        st.subheader("Consumption by age group")
        age_df = df.groupby('age_group')['caffeine_mg'].sum().reset_index()
        age_df.columns = ['Age Group', 'Total mg']
        st.plotly_chart(px.bar(age_df, x='Age Group', y='Total mg',
            color='Age Group'),
            use_container_width=True)

    col5, col6 = st.columns(2)
    with col5:
        st.subheader("Top brands")
        brand_df = df['brand'].value_counts().reset_index()
        brand_df.columns = ['Brand', 'Count']
        st.plotly_chart(px.bar(brand_df, x='Count', y='Brand',
            orientation='h', color='Count', color_continuous_scale='Burg'),
            use_container_width=True)

    with col6:
        st.subheader("Events over time (last 100)")
        timeline = df.sort_values('event_time').tail(100)
        st.plotly_chart(px.line(timeline, x='event_time', y='cumulative_mg',
            color='user_id', labels={'event_time':'Time','cumulative_mg':'Cumulative mg'}),
            use_container_width=True)

    st.divider()
    st.subheader("⚠️ Alerts — users over 400mg today")
    if alerts.empty:
        st.success("No alerts yet. All users within safe limits.")
    else:
        for _, row in alerts.iterrows():
            st.error(f"**{row['user_id']}** consumed **{row['cumulative_mg']}mg** — "
                     f"{row['alert_message']}  |  {row['alert_time']}")

    st.divider()
    st.subheader("Live event feed")
    st.dataframe(df[['user_id','city','beverage_type','brand',
                      'caffeine_mg','cumulative_mg','event_time']].head(30),
                 use_container_width=True, hide_index=True)

    st.divider()
    col_r1, col_r2 = st.columns([1, 4])
    with col_r1:
        if st.button("🔄 Refresh now", key="refresh_tab1"):
            st.cache_data.clear()
            st.rerun()
    with col_r2:
        if st.toggle("Auto-refresh every 5 seconds", key="auto_tab1"):
            import time; time.sleep(5)
            st.cache_data.clear()
            st.rerun()

# ═══════════════════════════════════════════════════════════════
# TAB 2 — Spark Analytics
# ═══════════════════════════════════════════════════════════════
with tab2:
    st.title("⚡ Spark Structured Streaming Analytics")
    st.caption(f"Last refreshed: {datetime.now().strftime('%H:%M:%S')} · "
               f"Source: Kafka → PySpark (10-min windows) → MySQL")
    st.info("Data here is produced by **PySpark Structured Streaming** using "
            "10-minute tumbling windows. It updates every 15 seconds as new "
            "Kafka events arrive.", icon="ℹ️")

    # Load Spark tables
    spark_city    = load_spark_city()
    spark_bev     = load_spark_bev()
    spark_age     = load_spark_age()
    spark_alerts  = load_spark_alerts()
    spark_windows = load_spark_city_window()

    if spark_city.empty:
        st.warning("No Spark data yet. Make sure consumer_spark.py is running and "
                   "at least one 15-second trigger has completed.")
        st.stop()

    # ── KPI row ───────────────────────────────────────────────
    st.subheader("Spark aggregation summary")
    s1, s2, s3, s4 = st.columns(4)
    s1.metric("Cities tracked",      len(spark_city))
    s2.metric("Beverages tracked",   len(spark_bev))
    s3.metric("Age groups tracked",  len(spark_age))
    s4.metric("High-risk users",     len(spark_alerts))

    st.divider()

    # ── Row 1: City bar + Beverage bar ────────────────────────
    c1, c2 = st.columns(2)

    with c1:
        st.subheader("Total caffeine by city (Spark)")
        fig = px.bar(spark_city, x='total_mg', y='city',
                     orientation='h',
                     color='total_mg',
                     color_continuous_scale='Teal',
                     labels={'total_mg': 'Total mg', 'city': 'City'},
                     text='total_mg')
        fig.update_traces(texttemplate='%{text}mg', textposition='outside')
        fig.update_layout(coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)

    with c2:
        st.subheader("Beverage popularity (Spark)")
        fig2 = px.bar(spark_bev, x='drink_count', y='beverage_type',
                      orientation='h',
                      color='total_mg',
                      color_continuous_scale='Oranges',
                      labels={'drink_count': 'Drink count',
                              'beverage_type': 'Beverage',
                              'total_mg': 'Total mg'},
                      hover_data=['brand', 'total_mg'],
                      text='drink_count')
        fig2.update_traces(textposition='outside')
        fig2.update_layout(coloraxis_showscale=False)
        st.plotly_chart(fig2, use_container_width=True)

    # ── Row 2: Age group + Alerts ─────────────────────────────
    c3, c4 = st.columns(2)

    with c3:
        st.subheader("Caffeine by age group (Spark)")
        fig3 = px.pie(spark_age, names='age_group', values='total_mg',
                      color_discrete_sequence=px.colors.sequential.Teal,
                      hole=0.4)
        fig3.update_traces(textposition='inside', textinfo='percent+label')
        st.plotly_chart(fig3, use_container_width=True)

    with c4:
        st.subheader("⚠️ High-risk users over 400mg (Spark)")
        if spark_alerts.empty:
            st.success("No users over 400mg in any window yet.")
        else:
            fig4 = px.bar(spark_alerts, x='max_cumulative_mg', y='user_id',
                          orientation='h',
                          color='max_cumulative_mg',
                          color_continuous_scale='Reds',
                          labels={'max_cumulative_mg': 'Max mg today',
                                  'user_id': 'User'},
                          text='max_cumulative_mg')
            fig4.update_traces(texttemplate='%{text}mg', textposition='outside')
            fig4.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig4, use_container_width=True)

    # ── Row 3: Windowed city time-series ──────────────────────
    st.divider()
    st.subheader("City caffeine over time — windowed (Spark)")
    if not spark_windows.empty:
        spark_windows['window_start'] = pd.to_datetime(spark_windows['window_start'])
        fig5 = px.line(spark_windows,
                       x='window_start', y='total_mg', color='city',
                       markers=True,
                       labels={'window_start': 'Window start',
                               'total_mg': 'Total mg (window)',
                               'city': 'City'})
        fig5.update_layout(legend_title="City")
        st.plotly_chart(fig5, use_container_width=True)

    # ── Row 4: Raw Spark tables ────────────────────────────────
    st.divider()
    st.subheader("Raw Spark aggregation tables")

    with st.expander("spark_city_agg — city caffeine by window"):
        db = get_connection()
        raw_city = pd.read_sql(
            "SELECT * FROM spark_city_agg ORDER BY window_start DESC LIMIT 50", db)
        db.close()
        st.dataframe(raw_city, use_container_width=True, hide_index=True)

    with st.expander("spark_bev_agg — beverage popularity by window"):
        db = get_connection()
        raw_bev = pd.read_sql(
            "SELECT * FROM spark_bev_agg ORDER BY window_start DESC LIMIT 50", db)
        db.close()
        st.dataframe(raw_bev, use_container_width=True, hide_index=True)

    with st.expander("spark_age_agg — age group by window"):
        db = get_connection()
        raw_age = pd.read_sql(
            "SELECT * FROM spark_age_agg ORDER BY window_start DESC LIMIT 50", db)
        db.close()
        st.dataframe(raw_age, use_container_width=True, hide_index=True)

    with st.expander("spark_alerts_agg — high-risk users by window"):
        st.dataframe(spark_alerts, use_container_width=True, hide_index=True)

    # ── Refresh ────────────────────────────────────────────────
    st.divider()
    col_r1, col_r2 = st.columns([1, 4])
    with col_r1:
        if st.button("🔄 Refresh now", key="refresh_tab2"):
            st.cache_data.clear()
            st.rerun()
    with col_r2:
        if st.toggle("Auto-refresh every 10 seconds", key="auto_tab2"):
            import time; time.sleep(10)
            st.cache_data.clear()
            st.rerun()