"""Dash reads one atomically published snapshot, never the lake or raw traffic."""

import json
import os
import time
from collections import Counter, defaultdict
from datetime import datetime
from functools import lru_cache
from pathlib import Path

import plotly.graph_objects as go
from dash import Dash, Input, Output, dcc, html

from apps.reference_data import ROAD_BY_ID, WEATHER, ZONE_BY_ID
from apps.traffic_silver import IST

PATH = Path(os.getenv("DATA_DIR", "./warehouse/pulse")) / "snapshot.json"
TEAL, BLUE, ORANGE = "#008274", "#4666bd", "#df7336"
SECTIONS = ["Overview", "Traffic Analysis", "Data Quality", "Pipeline Health"]
app = Dash(__name__, title="Traffic Pulse · Chennai", update_title=None)


@lru_cache(maxsize=1)
def read_snapshot(version):
    return json.loads(PATH.read_bytes())


def stamp(epoch, fmt="%d %b · %H:%M:%S"):
    return datetime.fromtimestamp(epoch, IST).strftime(fmt)


def select(name, options, default="All"):
    return dcc.Dropdown(
        id=name,
        options=[{"label": v, "value": k} for k, v in options.items()],
        value=default,
        clearable=False,
        searchable=False,
    )


app.layout = html.Main(
    [
        html.Header(
            [
                html.Div([html.B("Traffic Pulse"), html.Span("CHENNAI  /  SIMULATED")]),
                html.Small(id="refresh"),
            ]
        ),
        dcc.RadioItems(SECTIONS, SECTIONS[0], id="tab", className="tabs"),
        html.Div(
            [
                select(
                    "hours",
                    {6: "Last 6 hours", 24: "Last 24 hours", 48: "Last 48 hours"},
                    24,
                ),
                select(
                    "zone",
                    {
                        "All": "All zones",
                        **{k: v["name"] for k, v in ZONE_BY_ID.items()},
                    },
                ),
                select(
                    "weather", {"All": "All weather", **{w: w.title() for w in WEATHER}}
                ),
            ],
            id="filters",
        ),
        html.Div(id="content"),
        dcc.Interval(id="tick", interval=15000),
    ]
)


def cards(*values):
    return html.Div(
        [html.Article([html.Small(k), html.Strong(v)]) for k, v in values],
        className="cards",
    )


def chart(title, *traces, **layout):
    fig = go.Figure(data=list(traces))
    fig.update_layout(
        template="plotly_white",
        height=310,
        margin=dict(t=12, r=15, l=36, b=40),
        font=dict(family="Segoe UI, sans-serif", color="#435569"),
        legend=dict(orientation="h", y=-0.18),
        **layout,
    )
    return html.Section(
        [
            html.H3(title),
            dcc.Graph(figure=fig, config={"displayModeBar": False, "responsive": True}),
        ]
    )


def bar(title, counts, color=TEAL):
    return chart(
        title,
        go.Bar(x=list(counts), y=list(counts.values()), marker_color=color),
        xaxis_type="category",
    )


def grouped(rows, key):
    groups = defaultdict(list)
    for r in rows:
        groups[r[key]].append(r)
    return dict(sorted(groups.items()))


def total(rows, key="count"):
    return sum(r[key] for r in rows)


def average(rows, key="congestion_sum"):
    return total(rows, key) / total(rows)


def distribution(rows, key):
    result = Counter()
    for r in rows:
        result.update(r[key])
    return result


def panels(*items):
    return html.Div(list(items), className="plots")


def traffic(rows, overview):
    if not rows:
        return html.Section(
            "No accepted events in this selection. Widen the time range or clear a filter."
        )
    hours = grouped(rows, "hour_start")
    zones = {ZONE_BY_ID[z]["name"]: g for z, g in grouped(rows, "city_zone").items()}
    # Compare unrounded values for ranking and the 3.5 heavy-zone threshold.
    loads = {z: average(g) for z, g in zones.items()}
    times = [stamp(h, "%d %b %H:%M") for h in hours]
    activity = dict(zip(times, [total(g) for g in hours.values()]))
    modes = distribution(rows, "vehicles")
    incidents = distribution(rows, "incidents")
    level = average(rows)
    status = "Heavy" if level >= 3.5 else "Moderate" if level >= 2.5 else "Light"
    if overview:
        return html.Div(
            [
                cards(
                    ("Processed events", f"{total(rows):,}"),
                    ("Mean speed", f"{average(rows, 'speed_sum'):.1f} km/h"),
                    ("Congestion", f"{status} · {level:.1f}/5"),
                    ("Most congested zone", max(loads, key=loads.get)),
                ),
                panels(
                    bar("Traffic activity · events per hour", activity),
                    bar(
                        "Zone congestion · out of 5",
                        dict(sorted(loads.items(), key=lambda x: -x[1])),
                        BLUE,
                    ),
                ),
                cards(
                    ("Incident events", total(rows) - incidents["NONE"]),
                    ("Above model speed limit", total(rows, "violations")),
                    ("Heavy zones", sum(v >= 3.5 for v in loads.values())),
                    ("Leading mode", modes.most_common(1)[0][0].title()),
                ),
            ]
        )
    indices = list(grouped(rows, "city_zone"))
    geo = go.Scattermapbox(
        lat=[ZONE_BY_ID[z]["lat"] for z in indices],
        lon=[ZONE_BY_ID[z]["lon"] for z in indices],
        text=list(loads),
        marker=dict(
            size=19,
            color=list(loads.values()),
            cmin=1,
            cmax=5,
            colorscale=[TEAL, "#ffc04a", "#cb3434"],
            showscale=True,
        ),
        hovertemplate="%{text} · %{marker.color:.2f}/5<extra></extra>",
    )
    trend = [average(g) for g in hours.values()]
    rolling = [
        average([r for r in rows if h - 7200 <= r["hour_start"] <= h]) for h in hours
    ]
    inbound = [total(g, "inbound") for g in hours.values()]
    impacts = distribution(rows, "incident_congestion")
    return panels(
        chart(
            "Chennai · mean congestion",
            geo,
            mapbox=dict(
                style="carto-positron", zoom=9.5, center=dict(lat=13.012, lon=80.20)
            ),
            uirevision="chennai",
        ),
        bar("Zone congestion · out of 5", loads),
        chart(
            "Hourly congestion",
            go.Scatter(x=times, y=trend, name="Hourly", line_color=TEAL),
            go.Scatter(x=times, y=rolling, name="3-hour mean", line_color=ORANGE),
        ),
        chart(
            "Directional flow · events",
            go.Bar(x=times, y=inbound, name="Inbound", marker_color=BLUE),
            go.Bar(
                x=times,
                y=[n - i for n, i in zip(activity.values(), inbound)],
                name="Outbound",
                marker_color=TEAL,
            ),
            barmode="stack",
        ),
        bar(
            "Mean speed · km/h",
            {
                ROAD_BY_ID[k]["name"]: round(average(g, "speed_sum"), 1)
                for k, g in grouped(rows, "road_id").items()
            },
        ),
        chart(
            "Vehicle share by zone",
            *[
                go.Bar(
                    name=m.title(),
                    x=list(zones),
                    y=[distribution(g, "vehicles")[m] for g in zones.values()],
                )
                for m in sorted(modes)
            ],
            barmode="stack",
            barnorm="percent",
        ),
        bar(
            "Weather · mean congestion",
            {
                k.title(): round(average(g), 2)
                for k, g in grouped(rows, "weather").items()
            },
            BLUE,
        ),
        bar(
            "Incident · mean congestion",
            {
                f"{k.title()} ({v})": round(impacts[k] / v, 2)
                for k, v in incidents.items()
            },
            ORANGE,
        ),
        bar("Vehicle mix · events", modes),
        bar(
            "Heavy zones · events",
            {k: total(zones[k]) for k, v in loads.items() if v >= 3.5},
            ORANGE,
        )
        if max(loads.values()) >= 3.5
        else html.Section("No zones at or above 3.5 average congestion."),
    )


def monitoring(s, quality, now):
    reasons = Counter(s["reasons"])
    bad = sum(reasons.values())
    if quality:
        return html.Div(
            [
                cards(
                    ("Valid", s["valid"]),
                    ("Rejected", bad),
                    ("Duplicates", reasons["duplicate"]),
                    ("Malformed JSON", reasons["malformed_json"]),
                    ("Late incl. backfill", s["late"]),
                ),
                panels(
                    chart(
                        "Validation outcomes",
                        go.Pie(
                            labels=["Valid", "Rejected"],
                            values=[s["valid"], bad],
                            hole=0.65,
                            marker_colors=[TEAL, ORANGE],
                        ),
                    ),
                    bar("Rejection reasons", reasons, ORANGE)
                    if bad
                    else html.Section("No rejections recorded."),
                ),
            ]
        )
    age = now - s["processed"]
    fresh = age < max(120, 3 * int(os.getenv("BATCH_SECONDS", "45")))
    return html.Div(
        [
            cards(
                ("Processing", "Recent" if fresh else "Stale or idle"),
                ("Events ingested", s["valid"] + bad),
                ("Last success", stamp(s["processed"])),
                ("Latest ingestion", stamp(s["ingested"])),
                ("Since success", f"{age:.0f} s"),
                ("Batch duration", f"{s['duration']:.1f} s"),
                ("Ingestion to Gold", f"{s['processed'] - s['ingested']:.1f} s"),
                (
                    "Throughput",
                    f"{s['throughput']:.2f} events/s"
                    if s["throughput"]
                    else "Awaiting batch 2",
                ),
            ),
            html.Section(
                f"Batch {s['batch']} processed {s['size']} events. Throughput uses the time between completed batches. An idle source can also cause stale results."
            ),
        ]
    )


@app.callback(
    Output("content", "children"),
    Output("refresh", "children"),
    Output("filters", "style"),
    Input("tab", "value"),
    Input("hours", "value"),
    Input("zone", "value"),
    Input("weather", "value"),
    Input("tick", "n_intervals"),
)
def update(tab, hours, zone, weather, tick):
    now = time.time()
    style = {} if tab in SECTIONS[:2] else {"display": "none"}
    refresh = "Dashboard refreshed " + stamp(now, "%H:%M:%S IST")
    try:
        stat = PATH.stat()
        s = read_snapshot((stat.st_mtime_ns, stat.st_size))
    except FileNotFoundError:
        return (
            html.Section(
                "Waiting for the first batch. Start the pipeline and check docker compose logs spark for progress."
            ),
            refresh,
            style,
        )
    except (OSError, ValueError):
        app.logger.exception("Cannot load snapshot")
        return (
            html.Section("Snapshot unavailable. Check the data folder and Spark logs."),
            refresh,
            style,
        )
    if tab in SECTIONS[:2]:
        cutoff = (
            datetime.fromtimestamp(now, IST)
            .replace(minute=0, second=0, microsecond=0)
            .timestamp()
            - (hours - 1) * 3600
        )
        body = traffic(
            [
                r
                for r in s["groups"]
                if cutoff <= r["hour_start"] <= now
                and zone in ("All", r["city_zone"])
                and weather in ("All", r["weather"])
            ],
            tab == SECTIONS[0],
        )
        note = "Event hours in IST · Includes current hour"
    else:
        body = monitoring(s, tab == SECTIONS[2], now)
        note = "All completed batches · Unfiltered"
    return (
        html.Div(
            [html.P(note + " · Processed " + stamp(s["processed"]) + " IST"), body]
        ),
        refresh,
        style,
    )


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=int(os.getenv("DASH_PORT", "8050")), debug=False)
