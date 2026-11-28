from pathlib import Path
import os

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="Cricket Performance Analytics", page_icon="🏏", layout="wide")
st.title("🏏 Cricket Performance and Analytics")
st.caption("IPL ball-by-ball insights | PySpark · Delta Lake · Streamlit")

DATA_DIR = Path(os.getenv("GOLD_DATA_DIR", "data/gold"))


def load_csv(filename: str):
    path = DATA_DIR / filename
    if not path.exists():
        return pd.DataFrame()
    try:
        return pd.read_csv(path)
    except Exception as exc:
        st.warning(f"Could not read {filename}: {exc}")
        return pd.DataFrame()


batters = load_csv("batter_stats.csv")
bowlers = load_csv("bowler_stats.csv")
teams = load_csv("team_stats.csv")
matches = load_csv("match_results.csv")

if all(df.empty for df in [batters, bowlers, teams, matches]):
    st.info(
        "Gold CSV files were not found. Run the Databricks ETL notebook, "
        "download its four Gold CSV exports, and place them in data/gold/."
    )
    st.code(
        "data/gold/batter_stats.csv\n"
        "data/gold/bowler_stats.csv\n"
        "data/gold/team_stats.csv\n"
        "data/gold/match_results.csv"
    )
    st.stop()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Batters", len(batters) if not batters.empty else "—")
c2.metric("Bowlers", len(bowlers) if not bowlers.empty else "—")
c3.metric("Teams", len(teams) if not teams.empty else "—")
c4.metric("Match-team rows", len(matches) if not matches.empty else "—")

tab1, tab2, tab3, tab4 = st.tabs(["Batting", "Bowling", "Teams", "Matches"])

with tab1:
    st.subheader("Batting leaderboard")
    if not batters.empty and "runs" in batters:
        top = batters.sort_values("runs", ascending=False).head(15)
        st.plotly_chart(px.bar(top, x="batter", y="runs", title="Top run scorers"), use_container_width=True)
        st.dataframe(batters, use_container_width=True)
    else:
        st.warning("batter_stats.csv is missing or has no expected columns.")

with tab2:
    st.subheader("Bowling leaderboard")
    if not bowlers.empty and "wickets" in bowlers:
        top = bowlers.sort_values("wickets", ascending=False).head(15)
        st.plotly_chart(px.bar(top, x="bowler", y="wickets", title="Top wicket takers"), use_container_width=True)
        if "economy" in bowlers:
            economy = bowlers.dropna(subset=["economy"]).sort_values("economy").head(15)
            st.plotly_chart(px.bar(economy, x="bowler", y="economy", title="Best economy (lower is better)"), use_container_width=True)
        st.dataframe(bowlers, use_container_width=True)
    else:
        st.warning("bowler_stats.csv is missing or has no expected columns.")

with tab3:
    st.subheader("Team comparison")
    if not teams.empty and "runs_scored" in teams:
        st.plotly_chart(px.bar(teams.sort_values("runs_scored", ascending=False), x="batting_team", y="runs_scored", title="Runs scored by team"), use_container_width=True)
        st.dataframe(teams, use_container_width=True)
    else:
        st.warning("team_stats.csv is missing or has no expected columns.")

with tab4:
    st.subheader("Match results")
    if not matches.empty:
        if "winner" in matches:
            wins = matches.dropna(subset=["winner"]).groupby("winner").size().reset_index(name="wins")
            if not wins.empty:
                st.plotly_chart(px.bar(wins.sort_values("wins", ascending=False), x="winner", y="wins", title="Matches won by team"), use_container_width=True)
        st.dataframe(matches, use_container_width=True)
    else:
        st.warning("match_results.csv is missing.")
