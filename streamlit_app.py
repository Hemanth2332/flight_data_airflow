import streamlit as st
import requests
import time
import pandas as pd
import plotly.express as px
from datetime import datetime, timezone
from sqlalchemy import create_engine

# Configuration
AIRFLOW_URL = "http://localhost:8080"
DAG_ID = "flight_etl_dag"
PG_CONN = "postgresql+psycopg2://airflow:airflow@localhost:5432/airflow"

st.set_page_config(page_title="Flight ETL Dashboard", layout="wide", page_icon="✈️")

# Airflow helpers

def get_token():
    resp = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": "airflow", "password": "airflow"},
        headers={"Content-Type": "application/json"},
    )
    if resp.status_code != 201:
        raise Exception(f"Auth failed: {resp.status_code} — {resp.text}")
    return resp.json()["access_token"]


def make_headers(token):
    return {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}


def trigger_dag(token):
    logical_date = datetime.now(timezone.utc).isoformat()
    resp = requests.post(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns",
        json={"logical_date": logical_date, "conf": {}},
        headers=make_headers(token),
    )
    return resp.status_code, resp.json()


def poll_state(token, run_id):
    resp = requests.get(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/{run_id}",
        headers=make_headers(token),
    )
    return resp.json().get("state", "unknown")


def get_tasks(token, run_id):
    resp = requests.get(
        f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances",
        headers=make_headers(token),
    )
    return resp.json().get("task_instances", [])

# DB helper

@st.cache_resource
def get_engine():
    return create_engine(PG_CONN)


def fetch_flights():
    q = """
        SELECT icao24, callsign, origin_country, longitude, latitude,
               baro_altitude, velocity, heading, vertical_rate,
               on_ground, geo_altitude, ingested_at
        FROM aviation_data.flights
        ORDER BY ingested_at DESC
        LIMIT 5000
    """
    try:
        return pd.read_sql(q, get_engine())
    except Exception as e:
        return pd.DataFrame()

# Load data

if "df" not in st.session_state:
    st.session_state.df = fetch_flights()

# Sidebar

with st.sidebar:
    st.header("Controls")
    if st.button("🔄 Refresh Data", use_container_width=True):
        st.session_state.df = fetch_flights()
        st.rerun()

    df_raw = st.session_state.df

    if df_raw.empty:
        st.warning("No data loaded yet.")
    else:
        st.success(f"{len(df_raw):,} flights loaded")

# Tabs

st.title("✈️ Flight ETL Dashboard")

tab_trigger, tab_overview, tab_country, tab_altitude, tab_speed, tab_map, tab_raw = st.tabs(
    ["🚀 Trigger", "📊 Overview", "🌍 Countries", "📈 Altitude", "⚡ Speed", "🗺️ Map", "📋 Data"]
)

with tab_trigger:
    st.subheader("Trigger & Monitor Pipeline")
    if st.button("🚀 Trigger DAG Run", type="primary"):
        with st.status("Running…", expanded=True) as status:
            try:
                st.write("Authenticating…")
                token = get_token()

                st.write("Unpausing DAG…")
                requests.patch(
                    f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}",
                    json={"is_paused": False},
                    headers=make_headers(token),
                )

                st.write("Triggering…")
                code, data = trigger_dag(token)
                if code not in (200, 201):
                    status.update(label="Trigger failed", state="error")
                    st.error(f"Status {code}: {data}")
                    st.stop()

                run_id = data.get("dag_run_id") or data.get("run_id")
                st.write(f"Run ID: `{run_id}`")

                st.write("Polling…")
                prog = st.empty()
                while True:
                    state = poll_state(token, run_id)
                    prog.info(f"State: **{state}**")
                    if state in ("success", "failed"):
                        break
                    time.sleep(5)

                tasks = get_tasks(token, run_id)
                for t in tasks:
                    icon = "✅" if t["state"] == "success" else "❌"
                    st.write(f"{icon} {t['task_id']}: {t['state']}")

                if state == "success":
                    status.update(label="Done!", state="complete")
                    st.session_state.df = fetch_flights()
                else:
                    status.update(label="Failed", state="error")
            except Exception as e:
                status.update(label="Error", state="error")
                st.error(str(e))

def get_df():
    df = st.session_state.df.copy()
    # Clean up types
    for col in ["baro_altitude", "velocity", "heading", "vertical_rate", "geo_altitude", "longitude", "latitude"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "on_ground" in df.columns:
        df["on_ground"] = df["on_ground"].astype(bool)
    if "callsign" in df.columns:
        df["callsign"] = df["callsign"].fillna("").str.strip()
    return df


def check_data():
    if st.session_state.df.empty:
        st.info("No data yet. Trigger the DAG first, then click Refresh Data.")
        return False
    return True

with tab_overview:
    if check_data():
        df = get_df()

        # Metrics row
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Total Flights", f"{len(df):,}")
        c2.metric("Countries", df["origin_country"].nunique())
        c3.metric("Airborne", f"{(~df['on_ground']).sum():,}")
        c4.metric("Avg Altitude", f"{df['baro_altitude'].mean():,.0f} m" if df["baro_altitude"].notna().any() else "—")
        c5.metric("Avg Speed", f"{df['velocity'].mean():,.0f} m/s" if df["velocity"].notna().any() else "—")

        st.divider()
        left, right = st.columns(2)

        # Pie: ground vs airborne
        with left:
            counts = df["on_ground"].value_counts().reset_index()
            counts.columns = ["on_ground", "count"]
            counts["label"] = counts["on_ground"].map({True: "On Ground", False: "Airborne"})
            fig = px.pie(counts, values="count", names="label", hole=0.45,
                         color="label", color_discrete_map={"Airborne": "#636EFA", "On Ground": "#EF553B"})
            fig.update_layout(margin=dict(t=30, b=10, l=10, r=10), title_text="Ground vs Airborne")
            st.plotly_chart(fig, use_container_width=True)

        # Bar: top 15 countries
        with right:
            top = df["origin_country"].value_counts().head(15).reset_index()
            top.columns = ["country", "flights"]
            fig = px.bar(top, x="flights", y="country", orientation="h",
                         color="flights", color_continuous_scale="Blues")
            fig.update_layout(yaxis=dict(autorange="reversed"), margin=dict(t=30, b=10), title_text="Top 15 Countries")
            st.plotly_chart(fig, use_container_width=True)

        st.divider()
        left2, right2 = st.columns(2)

        with left2:
            alt_data = df.dropna(subset=["baro_altitude"])
            if not alt_data.empty:
                fig = px.histogram(alt_data, x="baro_altitude", nbins=50,
                                   color_discrete_sequence=["#636EFA"])
                fig.update_layout(margin=dict(t=30, b=10), title_text="Altitude Distribution",
                                  xaxis_title="Altitude (m)", yaxis_title="Count")
                st.plotly_chart(fig, use_container_width=True)

        with right2:
            vel_data = df.dropna(subset=["velocity"])
            if not vel_data.empty:
                fig = px.histogram(vel_data, x="velocity", nbins=50,
                                   color_discrete_sequence=["#00CC96"])
                fig.update_layout(margin=dict(t=30, b=10), title_text="Velocity Distribution",
                                  xaxis_title="Velocity (m/s)", yaxis_title="Count")
                st.plotly_chart(fig, use_container_width=True)

with tab_country:
    if check_data():
        df = get_df()

        stats = (
            df.groupby("origin_country", as_index=False)
            .agg(
                flights=("icao24", "count"),
                avg_alt=("baro_altitude", "mean"),
                avg_vel=("velocity", "mean"),
                airborne_pct=("on_ground", lambda x: round((~x).mean() * 100, 1)),
            )
            .sort_values("flights", ascending=False)
        )

        top20 = stats.head(20)

        left, right = st.columns(2)
        with left:
            fig = px.bar(top20, x="origin_country", y="flights",
                         color="flights", color_continuous_scale="Viridis")
            fig.update_layout(margin=dict(t=30, b=10), title_text="Flights per Country (Top 20)",
                              xaxis_title="Country", yaxis_title="Flights")
            st.plotly_chart(fig, use_container_width=True)

        with right:
            fig = px.bar(top20, x="origin_country", y="avg_alt",
                         color="avg_alt", color_continuous_scale="Sunset")
            fig.update_layout(margin=dict(t=30, b=10), title_text="Avg Altitude by Country",
                              xaxis_title="Country", yaxis_title="Altitude (m)")
            st.plotly_chart(fig, use_container_width=True)

        st.divider()
        left2, right2 = st.columns(2)

        with left2:
            fig = px.bar(top20, x="origin_country", y="avg_vel",
                         color="avg_vel", color_continuous_scale="Tealgrn")
            fig.update_layout(margin=dict(t=30, b=10), title_text="Avg Velocity by Country",
                              xaxis_title="Country", yaxis_title="Velocity (m/s)")
            st.plotly_chart(fig, use_container_width=True)

        with right2:
            fig = px.bar(top20, x="origin_country", y="airborne_pct",
                         color="airborne_pct", color_continuous_scale="RdYlGn")
            fig.update_layout(margin=dict(t=30, b=10), title_text="Airborne % by Country",
                              xaxis_title="Country", yaxis_title="%")
            st.plotly_chart(fig, use_container_width=True)

        st.divider()

        # Treemap
        fig = px.treemap(stats.head(30), path=["origin_country"], values="flights",
                         color="avg_alt", color_continuous_scale="RdBu")
        fig.update_layout(margin=dict(t=30, b=10), title_text="Flight Share Treemap (color = avg altitude)")
        st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Country Statistics")
        st.dataframe(stats, use_container_width=True, height=400)

with tab_altitude:
    if check_data():
        df = get_df()

        left, right = st.columns(2)

        with left:
            scatter_df = df.dropna(subset=["baro_altitude", "geo_altitude"])
            if len(scatter_df) > 0:
                sample = scatter_df.sample(min(2000, len(scatter_df)))
                fig = px.scatter(sample, x="baro_altitude", y="geo_altitude", opacity=0.3,
                                 color="origin_country")
                fig.update_layout(margin=dict(t=30, b=10), title_text="Baro vs Geo Altitude",
                                  showlegend=False, xaxis_title="Baro (m)", yaxis_title="Geo (m)")
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("Not enough data for baro vs geo scatter.")

        with right:
            alt_data = df.dropna(subset=["baro_altitude"]).copy()
            if not alt_data.empty:
                bins = [0, 1000, 3000, 6000, 9000, 12000, 50000]
                labels = ["0–1k", "1k–3k", "3k–6k", "6k–9k", "9k–12k", "12k+"]
                alt_data["band"] = pd.cut(alt_data["baro_altitude"], bins=bins, labels=labels, right=False)
                band_counts = alt_data["band"].value_counts().sort_index().reset_index()
                band_counts.columns = ["band", "count"]
                fig = px.bar(band_counts, x="band", y="count",
                             color="count", color_continuous_scale="Plasma")
                fig.update_layout(margin=dict(t=30, b=10), title_text="Altitude Bands",
                                  xaxis_title="Band (m)", yaxis_title="Flights")
                st.plotly_chart(fig, use_container_width=True)

        st.divider()
        left2, right2 = st.columns(2)

        with left2:
            vr = df.dropna(subset=["vertical_rate"])
            if not vr.empty:
                fig = px.histogram(vr, x="vertical_rate", nbins=60,
                                   color_discrete_sequence=["#AB63FA"])
                fig.update_layout(margin=dict(t=30, b=10), title_text="Vertical Rate Distribution",
                                  xaxis_title="Vertical Rate (m/s)")
                st.plotly_chart(fig, use_container_width=True)

        with right2:
            av = df.dropna(subset=["baro_altitude", "velocity"])
            if not av.empty:
                sample = av.sample(min(2000, len(av)))
                fig = px.scatter(sample, x="velocity", y="baro_altitude", opacity=0.3,
                                 color="on_ground",
                                 color_discrete_map={True: "#EF553B", False: "#636EFA"})
                fig.update_layout(margin=dict(t=30, b=10), title_text="Altitude vs Velocity",
                                  xaxis_title="Velocity (m/s)", yaxis_title="Altitude (m)")
                st.plotly_chart(fig, use_container_width=True)

        st.divider()
        top10 = df["origin_country"].value_counts().head(10).index.tolist()
        box_df = df[df["origin_country"].isin(top10)].dropna(subset=["baro_altitude"])
        if not box_df.empty:
            fig = px.box(box_df, x="origin_country", y="baro_altitude", color="origin_country")
            fig.update_layout(margin=dict(t=30, b=10), title_text="Altitude by Top 10 Countries",
                              showlegend=False, xaxis_title="Country", yaxis_title="Altitude (m)")
            st.plotly_chart(fig, use_container_width=True)

with tab_speed:
    if check_data():
        df = get_df()

        left, right = st.columns(2)

        with left:
            airborne = df[(df["on_ground"] == False) & df["velocity"].notna()]
            if not airborne.empty:
                fig = px.histogram(airborne, x="velocity", nbins=50,
                                   color_discrete_sequence=["#00CC96"])
                fig.update_layout(margin=dict(t=30, b=10), title_text="Velocity (Airborne Only)",
                                  xaxis_title="Velocity (m/s)")
                st.plotly_chart(fig, use_container_width=True)

        with right:
            hd = df.dropna(subset=["heading"]).copy()
            if not hd.empty:
                hd["dir"] = pd.cut(hd["heading"], bins=range(0, 375, 15),
                                   labels=[f"{i}°" for i in range(0, 360, 15)], right=False)
                rose = hd["dir"].value_counts().sort_index().reset_index()
                rose.columns = ["direction", "count"]
                fig = px.bar_polar(rose, r="count", theta="direction",
                                   color="count", color_continuous_scale="Viridis")
                fig.update_layout(margin=dict(t=40, b=10), title_text="Heading Distribution")
                st.plotly_chart(fig, use_container_width=True)

        st.divider()
        left2, right2 = st.columns(2)

        with left2:
            top10 = df["origin_country"].value_counts().head(10).index.tolist()
            sb = df[df["origin_country"].isin(top10)].dropna(subset=["velocity"])
            if not sb.empty:
                fig = px.box(sb, x="origin_country", y="velocity", color="origin_country")
                fig.update_layout(margin=dict(t=30, b=10), title_text="Speed by Top 10 Countries",
                                  showlegend=False)
                st.plotly_chart(fig, use_container_width=True)

        with right2:
            st.subheader("🏎️ Fastest Flights")
            fastest = (
                df.dropna(subset=["velocity"])
                .nlargest(20, "velocity")[["callsign", "origin_country", "velocity", "baro_altitude"]]
                .reset_index(drop=True)
            )
            fastest.index += 1
            st.dataframe(fastest, use_container_width=True, height=400)

        st.divider()
        polar = df.dropna(subset=["heading", "velocity"])
        if not polar.empty:
            sample = polar.sample(min(1000, len(polar)))
            fig = px.scatter_polar(sample, r="velocity", theta="heading",
                                   color="baro_altitude", opacity=0.4,
                                   color_continuous_scale="Turbo")
            fig.update_layout(margin=dict(t=40, b=10), title_text="Velocity vs Heading (Polar)")
            st.plotly_chart(fig, use_container_width=True)

with tab_map:
    if check_data():
        df = get_df()
        map_df = df.dropna(subset=["latitude", "longitude"])

        if map_df.empty:
            st.warning("No location data.")
        else:
            color_by = st.selectbox("Color by", ["origin_country", "baro_altitude", "velocity", "on_ground"])

            # Scatter map
            fig = px.scatter_mapbox(
                map_df, lat="latitude", lon="longitude",
                color=color_by, hover_name="callsign",
                hover_data=["origin_country", "baro_altitude", "velocity"],
                zoom=1, height=650, opacity=0.6,
            )
            fig.update_layout(mapbox_style="carto-positron",
                              margin=dict(t=0, b=0, l=0, r=0))
            st.plotly_chart(fig, use_container_width=True)

            st.divider()
            st.subheader("Density Heatmap")
            fig2 = px.density_mapbox(
                map_df, lat="latitude", lon="longitude",
                radius=6, zoom=1, height=500,
            )
            fig2.update_layout(mapbox_style="carto-positron",
                               margin=dict(t=0, b=0, l=0, r=0))
            st.plotly_chart(fig2, use_container_width=True)


with tab_raw:
    if check_data():
        df = get_df()
        st.subheader(f"Raw Data — {len(df):,} rows")

        search = st.text_input("🔍 Search callsign or ICAO24")
        if search:
            mask = (
                df["callsign"].str.contains(search, case=False, na=False)
                | df["icao24"].str.contains(search, case=False, na=False)
            )
            df = df[mask]
            st.caption(f"{len(df)} matches")

        st.dataframe(df, use_container_width=True, height=600)

        st.download_button(
            "📥 Download CSV",
            df.to_csv(index=False).encode("utf-8"),
            "flight_data.csv",
            "text/csv",
            use_container_width=True,
        )
