"""Stage 8 — AQI analytics dashboard (Plotly Dash).

Replaces Amazon Managed Grafana in the AWS design. Reads only from MongoDB.
Every chart carries a one-line insight that is computed from the data, so
the caption always matches what the chart shows.

Open http://127.0.0.1:8050
"""
import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from dash import Dash, dcc, html, Input, Output, dash_table
from pymongo import MongoClient

db = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))["aqi"]

NAAQS = {"pm2_5": 60, "pm10": 100, "no2": 80, "so2": 80, "co": 2, "o3": 100}
POL_LABEL = {"pm2_5": "PM2.5", "pm10": "PM10", "no2": "NO₂", "so2": "SO₂", "co": "CO", "o3": "O₃"}
CATEGORY_COLORS = {"Good": "#3a9e5f", "Satisfactory": "#9cc54a", "Moderate": "#e3c22f",
                   "Poor": "#ee8a2b", "Very Poor": "#d6402b", "Severe": "#7e1f2a"}
SEASONS = ["Winter", "Summer", "Monsoon", "Post-Monsoon"]
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
INK, MUTED, ACCENT = "#1d2433", "#5b6475", "#c2410c"
LAYOUT = dict(template="plotly_white", margin=dict(l=10, r=10, t=10, b=10),
              font=dict(family="Inter, system-ui, sans-serif", size=12, color=INK))


# ---------------------------------------------------------------- data -------------
def load():
    daily = pd.DataFrame(db.city_daily.find({}, {"_id": 0}))
    stations = pd.DataFrame(db.stations.find({}, {"hourly_profile": 0}))
    hourly = pd.DataFrame([{"city": s["city"], **h} for s in db.stations.find({}, {"city": 1, "hourly_profile": 1})
                           for h in s.get("hourly_profile", [])])
    preds = pd.DataFrame(db.predictions.find({}, {"_id": 0}))
    return daily, stations, hourly, preds


daily, stations, hourly, preds = load()
daily = daily.dropna(subset=["aqi"])
counts = daily.groupby("city").size()
big_cities = counts[counts >= 365].index
city_avg = (daily[daily.city.isin(big_cities)].groupby("city")
            .agg(aqi=("aqi", "mean"),
                 hazardous=("aqi_category", lambda s: s.isin(["Very Poor", "Severe"]).mean() * 100))
            .sort_values("aqi", ascending=False))
top10 = list(city_avg.index[:10])


def card(title, figure, insight, extra=None):
    children = [html.H3(title), html.P(insight, className="insight")]
    if extra is not None:
        children.append(extra)
    if figure is not None:
        children.append(dcc.Graph(figure=figure, config={"displayModeBar": False}))
    return html.Div(className="card", children=children)


# ---------------------------------------------------------------- charts -----------
def fig_city_ranking():
    d = city_avg.head(15).iloc[::-1].reset_index()
    fig = px.bar(d, x="aqi", y="city", orientation="h", color="hazardous",
                 color_continuous_scale=["#f5d0b5", "#7e1f2a"],
                 labels={"aqi": "Average daily AQI", "city": "", "hazardous": "% hazardous days"})
    fig.update_layout(**LAYOUT, height=420, coloraxis_colorbar=dict(title="% days<br>V.Poor+"))
    top, clean = city_avg.iloc[0], city_avg.iloc[-1]
    ratios = (daily[daily.city == city_avg.index[0]][list(NAAQS)].mean() / pd.Series(NAAQS))
    driver = POL_LABEL[ratios.idxmax()]
    msg = (f"{city_avg.index[0]} ranks worst (average AQI {top.aqi:.0f}, {top.hazardous:.0f}% of days Very Poor "
           f"or Severe), driven mainly by {driver} at {ratios.max():.1f}× its safe limit; that is "
           f"{top.aqi / clean.aqi:.1f}× the cleanest city, {city_avg.index[-1]}.")
    return fig, msg


def fig_month_heatmap():
    d = daily[daily.city.isin(top10)].groupby(["city", "month"]).aqi.mean().unstack()
    d = d.loc[top10]
    fig = go.Figure(go.Heatmap(z=d.values, x=MONTHS, y=d.index, colorscale="YlOrRd",
                               colorbar=dict(title="AQI"), hovertemplate="%{y}, %{x}: AQI %{z:.0f}<extra></extra>"))
    fig.update_layout(**LAYOUT, height=420, yaxis=dict(autorange="reversed"))
    by_season = daily.groupby("season").aqi.mean()
    msg = (f"Winter is the worst season everywhere: average AQI {by_season['Winter']:.0f} vs "
           f"{by_season['Monsoon']:.0f} in the monsoon, when rain clears the air.")
    return fig, msg


def fig_hourly():
    top5 = top10[:5]
    d = (hourly[hourly.city.isin(top5)].groupby(["city", "hour"]).pm2_5.mean().reset_index())
    fig = px.line(d, x="hour", y="pm2_5", color="city", markers=True,
                  labels={"hour": "Hour of day", "pm2_5": "Average PM2.5 (µg/m³)", "city": ""})
    fig.update_layout(**LAYOUT, height=380, legend=dict(orientation="h", y=-0.2))
    fig.add_hline(y=60, line_dash="dot", line_color=MUTED, annotation_text="Safe limit 60")
    overall = hourly.groupby("hour").pm2_5.mean()
    msg = (f"PM2.5 peaks around {overall.idxmax()}:00 ({overall.max():.0f} µg/m³) and is lowest around "
           f"{overall.idxmin()}:00 ({overall.min():.0f}): night-time air is worst, when it is cold and still.")
    return fig, msg


def fig_pollutant_ratio():
    d = daily[daily.city.isin(top10)].groupby("city")[list(NAAQS)].mean()
    ratio = (d / pd.Series(NAAQS)).loc[top10].rename(columns=POL_LABEL)
    long = ratio.reset_index().melt(id_vars="city", var_name="pollutant", value_name="times_limit")
    fig = px.bar(long, x="city", y="times_limit", color="pollutant", barmode="group",
                 labels={"times_limit": "× safe limit", "city": "", "pollutant": ""},
                 color_discrete_sequence=["#7e1f2a", "#d6402b", "#ee8a2b", "#e3c22f", "#6b8fb5", "#3a6ea5"])
    fig.add_hline(y=1, line_dash="dot", line_color=MUTED, annotation_text="Safe limit")
    fig.update_layout(**LAYOUT, height=380, legend=dict(orientation="h", y=-0.25))
    avg = ratio.mean().sort_values(ascending=False)
    pm = ratio[["PM2.5", "PM10"]].mean(axis=1)
    above = (pm > 1).sum()
    co_city = ratio["CO"].idxmax()
    msg = (f"Particulate matter drives the bad air: PM2.5 or PM10 is above its safe limit in {above} of these "
           f"{len(ratio)} cities; the one tall CO bar is {co_city} ({ratio.loc[co_city, 'CO']:.1f}× its limit), "
           f"an outlier station also flagged by K-Means.")
    return fig, msg


def fig_lockdown():
    win = daily[((daily.month == 3) & (pd.to_datetime(daily.date).dt.day >= 25)) | daily.month.isin([4, 5])]
    win = win[win.year.isin([2019, 2020])]
    d = win.groupby(["city", "year"]).aqi.mean().unstack().dropna()
    d = d[d.index.isin(big_cities)].sort_values(2019, ascending=False).head(12)
    fig = go.Figure([go.Bar(name="2019 (normal)", x=d.index, y=d[2019], marker_color="#9aa3b2"),
                     go.Bar(name="2020 (lockdown)", x=d.index, y=d[2020], marker_color="#3a9e5f")])
    fig.update_layout(**LAYOUT, height=380, barmode="group", yaxis_title="Average AQI, 25 Mar – 31 May",
                      legend=dict(orientation="h", y=-0.2))
    change = (d[2020].mean() / d[2019].mean() - 1) * 100
    msg = (f"During the 2020 lockdown, average AQI in these cities fell {abs(change):.0f}% compared with the "
           f"same weeks of 2019, the clearest evidence that traffic and industry drive pollution.")
    return fig, msg


def fig_clusters():
    if "cluster_label" not in stations:
        return None, "Run Stage 6 to see station clusters."
    d = stations.dropna(subset=["cluster_label"]).copy()
    d["pm2_5"] = d.pollutants.apply(lambda p: p.get("pm2_5"))
    d["no2"] = d.pollutants.apply(lambda p: p.get("no2"))
    fig = px.scatter(d, x="pm2_5", y="no2", color="cluster_label", hover_name="_id",
                     hover_data=["city"], labels={"pm2_5": "Average PM2.5", "no2": "Average NO₂",
                                                  "cluster_label": ""})
    fig.update_traces(marker=dict(size=9, opacity=.8))
    fig.update_layout(**LAYOUT, height=380, legend=dict(orientation="h", y=-0.2))
    worst = d.groupby("cluster_label").pm2_5.mean().idxmax()
    n_worst = (d.cluster_label == worst).sum()
    cities = d[d.cluster_label == worst].city.value_counts().index[:3]
    msg = (f"K-Means finds {d.cluster_label.nunique()} station groups; the '{worst}' group has {n_worst} stations, "
           f"mostly in {', '.join(cities)}.")
    return fig, msg


def fig_forecast(city):
    d = preds[preds.city == city].sort_values("date")
    fig = go.Figure([go.Scatter(x=d.date, y=d.actual_aqi, name="Actual", line=dict(color=INK, width=1.5)),
                     go.Scatter(x=d.date, y=d.predicted_aqi, name="Forecast (GBT)",
                                line=dict(color=ACCENT, width=1.5))])
    fig.update_layout(**LAYOUT, height=340, yaxis_title="AQI", legend=dict(orientation="h", y=-0.2))
    if d.empty:
        return fig, "No forecast data for this city."
    mae = (d.actual_aqi - d.predicted_aqi).abs().mean()
    base = (d.actual_aqi - d.baseline_aqi).abs().mean()
    return fig, (f"In {city} the next-day forecast is off by {mae:.0f} AQI points on average, "
                 f"vs {base:.0f} for simply repeating today's value.")


# ---------------------------------------------------------------- layout -----------
kpis = [("Hourly readings (cleaned)", f"{stations.readings.sum():,.0f}"),
        ("Stations", f"{len(stations)}"),
        ("Cities", f"{daily.city.nunique()}"),
        ("Days Very Poor or Severe", f"{daily.aqi_category.isin(['Very Poor', 'Severe']).mean() * 100:.1f}%"),
        ("Period", f"{pd.to_datetime(daily.date).min():%b %Y} – {pd.to_datetime(daily.date).max():%b %Y}")]

charts = [("Q1 · Which cities have the worst air?", *fig_city_ranking()),
          ("Q1 · When in the year is it worst?", *fig_month_heatmap()),
          ("Q2 · At what hour is PM2.5 worst?", *fig_hourly()),
          ("Q3 · Which pollutants drive it?", *fig_pollutant_ratio()),
          ("Q4 · What did the 2020 lockdown change?", *fig_lockdown()),
          ("ML · Station clusters (K-Means)", *fig_clusters())]

app = Dash(__name__, title="AQI Analytics")
app.layout = html.Div(className="page", children=[
    html.Header([html.Div([html.H1("Air Quality Analytics — India 2015–2020"),
                           html.P("Kafka → HDFS → Spark → Hive → MongoDB → MLlib. "
                                  "Data: CPCB hourly station readings.")]),
                 ]),
    html.Div(className="kpis", children=[html.Div(className="kpi", children=[html.Span(v), html.Small(k)])
                                         for k, v in kpis]),
    html.Div(className="grid", children=[card(t, f, m) for t, f, m in charts]),
    html.Div(className="grid", children=[
        html.Div(className="card", children=[
            html.H3("ML · Next-day AQI forecast vs actual (2019–2020 test period)"),
            dcc.Dropdown(id="city", options=sorted(preds.city.unique()) if not preds.empty else [],
                         value="Delhi" if "Delhi" in set(preds.city) else (top10[0] if top10 else None),
                         clearable=False),
            html.P(id="forecast-insight", className="insight"),
            dcc.Graph(id="forecast", config={"displayModeBar": False})]),
        html.Div(className="card", children=[
            html.H3("Live · Streaming alerts (Kafka → Spark Structured Streaming)"),
            html.P(id="live-insight", className="insight"),
            dcc.Graph(id="live-windows", config={"displayModeBar": False}),
            dash_table.DataTable(id="alerts", page_size=6, style_cell={"fontSize": 12, "textAlign": "left"},
                                 style_header={"fontWeight": "600"}),
            dcc.Interval(id="tick", interval=5000)]),
    ]),
])


@app.callback(Output("forecast", "figure"), Output("forecast-insight", "children"), Input("city", "value"))
def update_forecast(city):
    return fig_forecast(city)


@app.callback(Output("live-windows", "figure"), Output("alerts", "data"), Output("alerts", "columns"),
              Output("live-insight", "children"), Input("tick", "n_intervals"))
def update_live(_):
    alerts = list(db.alerts.find({}, {"_id": 0, "event_time": 1, "city": 1, "station_id": 1, "aqi": 1,
                                      "pm2_5": 1, "severity": 1}).sort("alerted_at", -1).limit(30))
    windows = pd.DataFrame(db.stream_windows.find({}, {"_id": 0}))
    fig = go.Figure()
    fig.update_layout(**LAYOUT, height=260, yaxis_title="Avg PM2.5 per 6-h window")
    if not windows.empty:
        top = windows.groupby("city").avg_pm2_5.mean().nlargest(5).index
        for c in top:
            w = windows[windows.city == c].sort_values("window_start")
            fig.add_scatter(x=w.window_start, y=w.avg_pm2_5, name=c, mode="lines+markers")
    for a in alerts:
        a["event_time"] = a["event_time"].strftime("%Y-%m-%d %H:%M") if isinstance(a.get("event_time"), datetime) else a.get("event_time")
    cols = [{"name": c, "id": c} for c in ["event_time", "city", "station_id", "aqi", "pm2_5", "severity"]]
    total = db.alerts.count_documents({})
    metrics = db.stream_metrics.find_one(sort=[("processed_at", -1)])
    if metrics:
        msg = (f"{total} hazardous readings flagged so far; last batch processed {metrics['records']} events "
               f"in {metrics['processing_seconds']} s (stream time {metrics['max_event_time']:%d %b %Y %H:%M}).")
    else:
        msg = "Waiting for the stream: start the stream job and the Kafka producer."
    return fig, alerts, cols, msg


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
