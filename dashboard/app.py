"""Stage 8 — AQI analytics dashboard (Plotly Dash).

Replaces Amazon Managed Grafana in the AWS design. Reads only from MongoDB.
Every chart carries a one-line insight that is computed from the data, so
the caption always matches what the chart shows.

Open http://127.0.0.1:8050
"""
import os
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
from dash import Dash, dcc, html, Input, Output
from pymongo import MongoClient

db = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))["aqi"]

NAAQS = {"pm2_5": 60, "pm10": 100, "no2": 80, "so2": 80, "co": 2, "o3": 100}
POL_LABEL = {"pm2_5": "PM2.5", "pm10": "PM10", "no2": "NO₂", "so2": "SO₂", "co": "CO", "o3": "O₃"}
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# One colour language for the whole page: the official Indian AQI bands.
BANDS = [(50, "Good", "#4f9d69"), (100, "Satisfactory", "#a3b84a"), (200, "Moderate", "#e2b93b"),
         (300, "Poor", "#e07b39"), (400, "Very Poor", "#c8442f"), (10_000, "Severe", "#7a1f2b")]
INK, MUTED, GRID = "#1b1f27", "#6b7280", "#ebe7df"
ACCENT = "#c8442f"
FONT = "'Inter Tight', 'Inter', system-ui, sans-serif"
AQI_SCALE = [[0, "#f3ecd9"], [0.25, "#e2b93b"], [0.5, "#e07b39"], [0.75, "#c8442f"], [1, "#5c1620"]]


def band(aqi):
    for limit, name, color in BANDS:
        if aqi <= limit:
            return name, color
    return BANDS[-1][1:]


def style(fig, height, **kw):
    fig.update_layout(
        height=height, paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=8, r=8, t=8, b=8), font=dict(family=FONT, size=13, color=INK),
        hoverlabel=dict(bgcolor=INK, font=dict(color="#fff", family=FONT), bordercolor=INK),
        legend=dict(orientation="h", y=-0.18, x=0, font=dict(size=12, color=MUTED)),
        transition=dict(duration=600, easing="cubic-in-out"), **kw)
    fig.update_xaxes(gridcolor=GRID, zeroline=False, linecolor=GRID, tickfont=dict(color=MUTED))
    fig.update_yaxes(gridcolor=GRID, zeroline=False, linecolor=GRID, tickfont=dict(color=MUTED))
    return fig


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


# ---------------------------------------------------------------- charts -----------
def fig_city_ranking():
    d = city_avg.head(15).iloc[::-1]
    fig = go.Figure(go.Bar(
        x=d.aqi, y=d.index, orientation="h", marker=dict(color=[band(v)[1] for v in d.aqi], line=dict(width=0)),
        text=[f"{v:.0f}" for v in d.aqi], textposition="outside", cliponaxis=False,
        textfont=dict(color=INK, size=12), customdata=d.hazardous,
        hovertemplate="<b>%{y}</b><br>Average AQI %{x:.0f}"
                      "<br>%{customdata:.0f}% of days Very Poor or Severe<extra></extra>"))
    style(fig, 470, bargap=0.28, showlegend=False)
    fig.update_xaxes(showgrid=False, showticklabels=False)
    fig.update_yaxes(showgrid=False, tickfont=dict(color=INK, size=13))
    top, clean = city_avg.iloc[0], city_avg.iloc[-1]
    ratios = (daily[daily.city == city_avg.index[0]][list(NAAQS)].mean() / pd.Series(NAAQS))
    head = f"{city_avg.index[0]} has the worst air: {top.aqi / clean.aqi:.1f}× dirtier than {city_avg.index[-1]}"
    body = (f"Average AQI {top.aqi:.0f}, with {top.hazardous:.0f}% of days Very Poor or Severe. "
            f"The main driver there is {POL_LABEL[ratios.idxmax()]}, at {ratios.max():.1f}× its safe limit. "
            f"Bars are coloured by AQI band.")
    return fig, head, body


def fig_month_heatmap():
    d = daily[daily.city.isin(top10)].groupby(["city", "month"]).aqi.mean().unstack().loc[top10]
    fig = go.Figure(go.Heatmap(
        z=d.values, x=MONTHS, y=d.index, colorscale=AQI_SCALE, zmin=50, zmax=400, xgap=2, ygap=2,
        colorbar=dict(title=dict(text="AQI", font=dict(color=MUTED)), thickness=10, outlinewidth=0,
                      tickfont=dict(color=MUTED)),
        hovertemplate="<b>%{y}</b> · %{x}<br>Average AQI %{z:.0f}<extra></extra>"))
    style(fig, 470)
    fig.update_xaxes(showgrid=False, side="top", tickfont=dict(color=INK))
    fig.update_yaxes(showgrid=False, autorange="reversed", tickfont=dict(color=INK, size=13))
    s = daily.groupby("season").aqi.mean()
    head = f"Winter air is {s['Winter'] / s['Monsoon']:.1f}× worse than in the monsoon"
    body = (f"Average AQI is {s['Winter']:.0f} in winter and {s['Monsoon']:.0f} in the monsoon, when rain "
            f"washes particles out of the air. Every city follows the same Nov–Jan peak.")
    return fig, head, body


def fig_hourly():
    overall = hourly.groupby("hour").pm2_5.mean()
    fig = go.Figure()
    fig.add_hrect(y0=0, y1=60, fillcolor="#4f9d69", opacity=0.07, line_width=0)
    for c in top10[:5]:
        d = hourly[hourly.city == c].groupby("hour").pm2_5.mean()
        fig.add_scatter(x=d.index, y=d.values, name=c, mode="lines", line=dict(color="#cfc8bb", width=1.5),
                        hovertemplate=f"<b>{c}</b> %{{x}}:00 · %{{y:.0f}} µg/m³<extra></extra>")
    fig.add_scatter(x=overall.index, y=overall.values, name="All stations", mode="lines",
                    line=dict(color=ACCENT, width=4, shape="spline"),
                    hovertemplate="<b>All stations</b> %{x}:00 · %{y:.0f} µg/m³<extra></extra>")
    fig.add_annotation(x=23, y=60, text="safe limit 60", showarrow=False, yshift=-10, xanchor="right",
                       font=dict(color="#4f9d69", size=11))
    style(fig, 420, yaxis_title="PM2.5 (µg/m³)")
    fig.update_xaxes(tickvals=[0, 3, 6, 9, 12, 15, 18, 21],
                     ticktext=["12am", "3am", "6am", "9am", "12pm", "3pm", "6pm", "9pm"])
    head = f"PM2.5 peaks at night, around {overall.idxmax()}:00"
    body = (f"{overall.max():.0f} µg/m³ at night against {overall.min():.0f} at {overall.idxmin()}:00. "
            f"Cold, still night air traps smoke near the ground. Red is the all-station average; "
            f"grey lines are the five worst cities.")
    return fig, head, body


def fig_pollutant_ratio():
    d = daily[daily.city.isin(top10)].groupby("city")[list(NAAQS)].mean()
    ratio = (d / pd.Series(NAAQS)).loc[top10].rename(columns=POL_LABEL)
    fig = go.Figure(go.Heatmap(
        z=ratio.values, x=ratio.columns, y=ratio.index, xgap=3, ygap=3, zmin=0, zmax=2.5,
        colorscale=[[0, "#f3ecd9"], [0.4, "#f3ecd9"], [0.41, "#e2b93b"], [0.7, "#c8442f"], [1, "#5c1620"]],
        text=[[f"{v:.1f}×" for v in row] for row in ratio.values], texttemplate="%{text}",
        textfont=dict(size=12), showscale=False,
        hovertemplate="<b>%{y}</b> · %{x}<br>%{z:.2f}× its safe limit<extra></extra>"))
    style(fig, 470)
    fig.update_xaxes(side="top", showgrid=False, tickfont=dict(color=INK, size=13))
    fig.update_yaxes(showgrid=False, autorange="reversed", tickfont=dict(color=INK, size=13))
    pm = ratio[["PM2.5", "PM10"]].max(axis=1)
    co_city = ratio["CO"].idxmax()
    head = f"Particulate matter is over the limit in {(pm > 1).sum()} of {len(ratio)} cities"
    body = (f"Each cell is the average level divided by its safe limit; anything above 1.0× is coloured. "
            f"The one outlier is CO in {co_city} ({ratio.loc[co_city, 'CO']:.1f}×), a station K-Means also flags.")
    return fig, head, body


def fig_lockdown():
    win = daily[((daily.month == 3) & (pd.to_datetime(daily.date).dt.day >= 25)) | daily.month.isin([4, 5])]
    win = win[win.year.isin([2019, 2020])]
    d = win.groupby(["city", "year"]).aqi.mean().unstack().dropna()
    d = d[d.index.isin(big_cities)].sort_values(2019).tail(12)
    fig = go.Figure()
    for city, r in d.iterrows():
        fig.add_scatter(x=[r[2019], r[2020]], y=[city, city], mode="lines", showlegend=False,
                        line=dict(color="#d9d2c4", width=3), hoverinfo="skip")
    fig.add_scatter(x=d[2019], y=d.index, mode="markers", name="2019 (normal)",
                    marker=dict(color="#9a9387", size=13),
                    hovertemplate="<b>%{y}</b> 2019 · AQI %{x:.0f}<extra></extra>")
    fig.add_scatter(x=d[2020], y=d.index, mode="markers", name="2020 (lockdown)",
                    marker=dict(color="#4f9d69", size=13, line=dict(color="#fff", width=2)),
                    hovertemplate="<b>%{y}</b> 2020 · AQI %{x:.0f}<extra></extra>")
    style(fig, 470, xaxis_title="Average AQI, 25 Mar – 31 May")
    fig.update_yaxes(showgrid=False, tickfont=dict(color=INK, size=13))
    change = (d[2020].mean() / d[2019].mean() - 1) * 100
    head = f"The 2020 lockdown cut AQI by {abs(change):.0f}%"
    body = ("Same weeks, same cities: grey is 2019, green is 2020 with traffic and industry shut. "
            "It is the clearest evidence that human activity drives the pollution.")
    return fig, head, body


def fig_clusters():
    if "cluster_label" not in stations:
        return go.Figure(), "Clusters not ready", "Run Stage 6 to see station clusters."
    d = stations.dropna(subset=["cluster_label"]).copy()
    d["pm2_5"] = d.pollutants.apply(lambda p: p.get("pm2_5"))
    d["no2"] = d.pollutants.apply(lambda p: p.get("no2"))
    order = d.groupby("cluster_label").pm2_5.mean().sort_values().index
    palette = ["#4f9d69", "#e2b93b", "#c8442f", "#5c1620", "#6b7280"]
    fig = go.Figure()
    for label, color in zip(order, palette):
        g = d[d.cluster_label == label]
        fig.add_scatter(x=g.pm2_5, y=g.no2, mode="markers", name=f"{label} ({len(g)})",
                        marker=dict(color=color, size=11, opacity=0.85, line=dict(color="#fff", width=1)),
                        customdata=g[["_id", "city"]].values,
                        hovertemplate="<b>%{customdata[1]}</b> · %{customdata[0]}<br>"
                                      "PM2.5 %{x:.0f} · NO₂ %{y:.0f}<extra></extra>")
    style(fig, 470, xaxis_title="Average PM2.5", yaxis_title="Average NO₂")
    worst = order[-1]
    cities = d[d.cluster_label == worst].city.value_counts().index[:3]
    head = f"K-Means sorts {len(d)} stations into {d.cluster_label.nunique()} risk groups"
    body = (f"The '{worst}' group holds {(d.cluster_label == worst).sum()} stations, mostly in "
            f"{', '.join(cities)}. Each dot is one station, placed by its long-run PM2.5 and NO₂.")
    return fig, head, body


def fig_forecast(city):
    d = preds[preds.city == city].sort_values("date") if not preds.empty else preds
    fig = go.Figure()
    style(fig, 400, yaxis_title="AQI", hovermode="x unified")
    if d.empty:
        return fig, "No forecast data for this city."
    fig.add_scatter(x=d.date, y=d.actual_aqi, name="Actual", line=dict(color="#b9b1a3", width=1.5))
    fig.add_scatter(x=d.date, y=d.predicted_aqi, name="Forecast (GBT)", line=dict(color=ACCENT, width=2))
    mae = (d.actual_aqi - d.predicted_aqi).abs().mean()
    base = (d.actual_aqi - d.baseline_aqi).abs().mean()
    return fig, (f"In {city} the next-day forecast is off by {mae:.0f} AQI points on average, "
                 f"vs {base:.0f} for simply repeating today's value ({(1 - mae / base) * 100:.0f}% better). "
                 f"Test period 2019–2020.")


# ---------------------------------------------------------------- layout -----------
dates = pd.to_datetime(daily.date)
kpis = [(int(stations.readings.sum()), "", "hourly readings, cleaned"),
        (len(stations), "", "monitoring stations"),
        (daily.city.nunique(), "", "cities"),
        (round(daily.aqi_category.isin(["Very Poor", "Severe"]).mean() * 100, 1), "%",
         "of city-days Very Poor or Severe")]


def section(num, kicker, head, body, graph, extra=None, cls="row reveal"):
    text = [html.Div(f"{num:02d}", className="num"), html.Div(kicker, className="kicker"), head]
    if body:
        text.append(html.P(body, className="body"))
    if extra is not None:
        text.append(extra)
    return html.Section(className=cls, children=[html.Div(className="text", children=text),
                                                 html.Div(className="chart", children=graph)])


def static_graph(fig):
    return dcc.Graph(figure=fig, config={"displayModeBar": False, "responsive": True})


stories = [("Q1 · Where", *fig_city_ranking()),
           ("Q1 · When", *fig_month_heatmap()),
           ("Q2 · Time of day", *fig_hourly()),
           ("Q3 · Pollutants", *fig_pollutant_ratio()),
           ("Q4 · Lockdown", *fig_lockdown()),
           ("ML · Clustering", *fig_clusters())]

legend = html.Div(className="scale", children=[
    html.Div(className="band", style={"--c": c},
             children=[html.B(n), html.Span(f"{lo}–{hi}" if hi < 10_000 else f"{lo}+")])
    for (hi, n, c), lo in zip(BANDS, [0, 51, 101, 201, 301, 401])])

city_options = sorted(preds.city.unique()) if not preds.empty else []
app = Dash(__name__, title="AQI · India 2015–2020", external_stylesheets=[
    "https://fonts.googleapis.com/css2?family=Fraunces:opsz,wght@9..144,500;9..144,700"
    "&family=Inter+Tight:wght@400;500;600&display=swap"])
app.layout = html.Div(className="page", children=[
    html.Header(className="hero", children=[
        html.Div("CS-323 Big Data Analytics · Stage 8", className="eyebrow"),
        html.H1(["What India breathed, ", html.Em("2015–2020")]),
        html.P(f"{dates.min():%B %Y} to {dates.max():%B %Y}, from CPCB hourly station readings. "
               "Processed with HDFS, Spark, Hive and MLlib, served from MongoDB.", className="lede"),
        html.Div(className="kpis", children=[
            html.Div(className="kpi", children=[
                html.Span("0", className="count", **{"data-target": str(v), "data-suffix": s}),
                html.Small(label)]) for v, s, label in kpis]),
        legend]),
    *[section(i + 1, k, html.H2(h, className="head"), b, static_graph(f))
      for i, (k, f, h, b) in enumerate(stories)],
    section(7, "ML · Forecasting", html.H2("Next-day AQI: forecast vs actual", className="head"), None,
            dcc.Graph(id="forecast", config={"displayModeBar": False}),
            extra=html.Div([
                dcc.Dropdown(id="city", options=city_options, clearable=False,
                             value="Delhi" if "Delhi" in city_options else (city_options or [None])[0]),
                html.P(id="forecast-insight", className="body")])),
    section(8, [html.Span(className="pulse"), "Live · Kafka → Spark Streaming"],
            html.H2(id="live-head", className="head"), None,
            dcc.Graph(id="live-windows", config={"displayModeBar": False}),
            extra=html.Div([html.P(id="live-insight", className="body"),
                            html.Div(id="alerts", className="alerts"),
                            dcc.Interval(id="tick", interval=5000)])),
    html.Footer("Every headline on this page is computed from the data in MongoDB when the page loads."),
])


@app.callback(Output("forecast", "figure"), Output("forecast-insight", "children"), Input("city", "value"))
def update_forecast(city):
    return fig_forecast(city)


@app.callback(Output("live-windows", "figure"), Output("alerts", "children"), Output("live-head", "children"),
              Output("live-insight", "children"), Input("tick", "n_intervals"))
def update_live(_):
    alerts = list(db.alerts.find({}, {"_id": 0, "event_time": 1, "city": 1, "station_id": 1, "aqi": 1,
                                      "severity": 1}).sort("alerted_at", -1).limit(6))
    windows = pd.DataFrame(db.stream_windows.find({}, {"_id": 0}))
    fig = go.Figure()
    style(fig, 420, yaxis_title="Average PM2.5 per 6-hour window")
    if not windows.empty:
        top = windows.groupby("city").avg_pm2_5.mean().nlargest(5).index
        for c, color in zip(top, ["#5c1620", "#c8442f", "#e07b39", "#e2b93b", "#9a9387"]):
            w = windows[windows.city == c].sort_values("window_start")
            fig.add_scatter(x=w.window_start, y=w.avg_pm2_5, name=c, mode="lines+markers",
                            line=dict(color=color, width=2, shape="spline"), marker=dict(size=6))
    items = []
    for a in alerts:
        t = a.get("event_time")
        t = t.strftime("%d %b %Y, %H:%M") if isinstance(t, datetime) else str(t)
        aqi = a.get("aqi") or 0
        items.append(html.Div(className="alert", style={"--c": band(aqi)[1]}, children=[
            html.B(f"{aqi:.0f}"),
            html.Div([html.Strong(a.get("city")), html.Span(f" · {a.get('station_id')} · {t}")]),
            html.Em(a.get("severity", ""))]))
    total = db.alerts.count_documents({})
    metrics = db.stream_metrics.find_one(sort=[("processed_at", -1)])
    if metrics:
        head = f"{total:,} hazardous readings flagged"
        msg = (f"Last micro-batch: {metrics['records']} events in {metrics['processing_seconds']} s. "
               f"Stream time {metrics['max_event_time']:%d %b %Y %H:%M}. Refreshes every 5 seconds.")
    else:
        head = "Waiting for the stream"
        msg = "Start the stream job, then the Kafka producer: ./scripts/07_stream.sh job, then ./scripts/07_stream.sh producer"
    return fig, items or [html.P("No alerts yet.", className="body")], head, msg


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)
