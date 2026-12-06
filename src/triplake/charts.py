"""Charts: matplotlib figures in one style, saved as PNGs to docs/figures/.

Each function takes the DataFrame a query or notebook cell produced and returns the Figure;
save() writes it to docs/figures/. The notebooks show each chart next to its data table.

Style rules (from the dataviz method):
  * Each powertrain keeps one color in every chart (POWERTRAIN_COLORS). The palette was
    checked for color-blind safety; three of the colors are light on white, so every chart
    labels its marks directly instead of relying on color alone.
  * One y-axis per panel. Values of very different size go in separate panels.
  * Thin bars, light grid, no top/right frame; text in gray/black, never in a series color.
"""

from __future__ import annotations

from math import cos, radians
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
from matplotlib.axes import Axes
from matplotlib.collections import LineCollection
from matplotlib.figure import Figure
from matplotlib.ticker import MaxNLocator

from . import config

FIGURES_DIR = config.ROOT / "docs" / "figures"

# Categorical slots 1-4 of the reference palette, fixed per powertrain.
POWERTRAIN_COLORS = {"ICE": "#257de0", "HEV": "#f47230", "PHEV": "#00b894", "EV": "#f2a600"}
SERIES_1, SERIES_2 = "#257de0", "#f47230"
TEXT, TEXT_SECONDARY, GRID, BASELINE_GRAY = "#191919", "#666666", "#e6e6e6", "#bdbdbd"

# Temperature bands in order, cold to hot: band_name prefix -> axis label.
TEMP_BAND_LABELS = {
    "severe cold": "below −10",
    "freezing": "−10 to 0",
    "cold": "0 to 10",
    "mild": "10 to 20",
    "warm": "20 to 30",
    "hot": "30+",
}
BASELINE_BAND = "mild"


def use_style() -> None:
    """Apply the shared look to every figure drawn after this call."""
    plt.rcParams.update(
        {
            "figure.dpi": 110,
            "savefig.dpi": 200,
            "savefig.bbox": "tight",
            "font.size": 9.5,
            "axes.titlesize": 10.5,
            "axes.titleweight": "bold",
            "axes.titlelocation": "left",
            "axes.edgecolor": BASELINE_GRAY,
            "axes.labelcolor": TEXT_SECONDARY,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "axes.grid.axis": "y",
            "axes.axisbelow": True,
            "grid.color": GRID,
            "grid.linewidth": 0.8,
            "xtick.color": TEXT_SECONDARY,
            "ytick.color": TEXT_SECONDARY,
            "text.color": TEXT,
            "legend.frameon": False,
        }
    )


def save(fig: Figure, name: str) -> Path:
    """Write the figure to docs/figures/<name>.png and return the path."""
    FIGURES_DIR.mkdir(parents=True, exist_ok=True)
    path = FIGURES_DIR / f"{name}.png"
    fig.savefig(path)
    return path


def _finish(fig: Figure, title: str, subtitle: str) -> None:
    """Lay the plots out below a left-aligned title and gray subtitle."""
    height = fig.get_figheight()
    header_in = 0.62 + 0.17 * subtitle.count("\n")  # each extra subtitle line needs room
    fig.tight_layout(rect=(0, 0, 1, 1 - header_in / height))
    fig.text(0.01, 1 - 0.06 / height, title, ha="left", va="top", fontsize=12, fontweight="bold")
    fig.text(0.01, 1 - 0.33 / height, subtitle, ha="left", va="top", color=TEXT_SECONDARY)


def _label_bars(ax: Axes, bars, texts: list[str]) -> None:
    """Print each bar's value just beyond its end (above a positive bar, below a negative)."""
    for bar, text in zip(bars, texts, strict=True):
        height = bar.get_height()
        ax.annotate(
            text,
            (bar.get_x() + bar.get_width() / 2, height),
            xytext=(0, 3 if height >= 0 else -3),
            textcoords="offset points",
            ha="center",
            va="bottom" if height >= 0 else "top",
            fontsize=8,
        )


# --- Q1: the winter penalty -------------------------------------------------------------


def winter_penalty(q1: pd.DataFrame) -> Figure:
    """Small multiples: % change in median consumption per temperature band, one panel per
    powertrain (fuel for ICE/HEV/PHEV, energy for EV). Each panel has its own y-axis because
    PHEV's +200 % would flatten the others. A 2 × 2 grid, so it stays readable at the width
    of a document page."""
    panels = [("ICE", "fuel"), ("HEV", "fuel"), ("PHEV", "fuel"), ("EV", "energy")]
    fig, axes = plt.subplots(2, 2, figsize=(7.4, 5.6))
    for ax, (powertrain, measure) in zip(axes.flat, panels, strict=True):
        rows = q1[q1["powertrain"] == powertrain]
        _penalty_panel(ax, rows, powertrain, measure)
    _finish(
        fig,
        "Cold raises consumption for every powertrain; plug-in hybrids burn 3× the fuel",
        "Median trip consumption per 100 km, % change vs the same powertrain at 10 to 20 °C\n"
        "(baseline). Trips ≥ 0.5 km; bands with ≥ 30 trips.",
    )
    return fig


def _penalty_panel(ax: Axes, rows: pd.DataFrame, powertrain: str, measure: str) -> None:
    by_band = {name.split(" (")[0]: row for name, row in rows.set_index("band_name").iterrows()}
    bands = [band for band in TEMP_BAND_LABELS if band in by_band]
    values = [float(by_band[band][f"{measure}_penalty_pct"]) for band in bands]
    colors = [
        BASELINE_GRAY if band == BASELINE_BAND else POWERTRAIN_COLORS[powertrain] for band in bands
    ]
    bars = ax.bar([TEMP_BAND_LABELS[b] for b in bands], values, width=0.7, color=colors)
    _label_bars(ax, bars, [_percent_label(band, v) for band, v in zip(bands, values, strict=True)])
    ax.axhline(0, color=BASELINE_GRAY, linewidth=0.8)
    ax.set_title(f"{powertrain} {measure}")
    ax.set_xlabel("°C")
    ax.tick_params(axis="x", labelsize=8.5, rotation=25)
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:+.0f}%" if v else "0")
    ax.margins(y=0.18)


def _percent_label(band: str, value: float) -> str:
    if band == BASELINE_BAND:
        return "baseline"
    return f"{value:+.0f}" if abs(value) >= 1 else f"{value:+.1f}"


# --- Q5: fleet distance per month -------------------------------------------------------


def monthly_distance(q5: pd.DataFrame, partial_month: str = "2018-11") -> Figure:
    """Bars of the fleet's distance per month; the partial last month is drawn hatched."""
    months = pd.to_datetime(q5["month"])
    distance = q5["distance_km"].astype(float) / 1000
    is_partial = months.dt.strftime("%Y-%m") == partial_month
    fig, ax = plt.subplots(figsize=(8, 3.2))
    bars = ax.bar(months.dt.strftime("%b\n%y"), distance, width=0.7, color=SERIES_1)
    for bar, partial in zip(bars, is_partial, strict=True):
        if partial:
            bar.set_facecolor("white")
            bar.set_edgecolor(SERIES_1)
            bar.set_hatch("////")
    _label_bars(ax, bars, [f"{d:.1f}" for d in distance])
    ax.set_ylabel("thousand km")
    ax.margins(y=0.15)
    _finish(
        fig,
        "Fleet distance per month",
        f"All 384 vehicles; hatched: {months[is_partial].dt.strftime('%b %Y').iloc[0]} "
        "has only 10 days of data.",
    )
    return fig


# --- Q6: fuel by engine size -------------------------------------------------------------


def displacement(q6: pd.DataFrame) -> Figure:
    """Median trip L/100 km per engine-size band, with the middle 50 % of trips as a range."""
    fig, ax = plt.subplots(figsize=(7, 3.2))
    x = range(len(q6))
    median, p25, p75 = (q6[c].astype(float) for c in ("median_fuel_l_per_100km", "p25", "p75"))
    ax.vlines(x, p25, p75, color=SERIES_1, linewidth=2, alpha=0.45)
    ax.scatter(x, median, s=48, color=SERIES_1, edgecolor="white", linewidth=1.5, zorder=3)
    for i, value in zip(x, median, strict=True):
        ax.annotate(
            f"{value:.1f}",
            (i, value),
            xytext=(8, 0),
            textcoords="offset points",
            va="center",
            fontsize=8.5,
        )
    labels = [
        f"{band}\n{n} cars" for band, n in zip(q6["displacement_band"], q6["vehicles"], strict=True)
    ]
    ax.set_xticks(list(x), labels)
    ax.set_ylabel("L / 100 km")
    ax.set_ylim(bottom=0)
    _finish(
        fig,
        "Bigger engines burn more fuel per km",
        "Gas (ICE) cars by engine size: median trip (dot) and middle 50 % of trips (line). "
        "Trips ≥ 0.5 km.",
    )
    return fig


# --- Q4: harsh-event rate per vehicle ----------------------------------------------------


def risk_by_powertrain(q4: pd.DataFrame) -> Figure:
    """One dot per vehicle: harsh events per 100 km, grouped by powertrain, median marked."""
    order = [p for p in POWERTRAIN_COLORS if p in set(q4["powertrain"])]
    fig, ax = plt.subplots(figsize=(7, 3.4))
    for i, powertrain in enumerate(order):
        # Spread the dots sideways in veh_id order, which is unrelated to the rate (the rows
        # arrive sorted by rate, which would draw a diagonal).
        cars = q4[q4["powertrain"] == powertrain].sort_values("veh_id")
        rates = cars["harsh_per_100km"].astype(float)
        ax.scatter(
            [i + offset for offset in _spread(len(rates))],
            rates,
            s=14,
            color=POWERTRAIN_COLORS[powertrain],
            alpha=0.75,
            edgecolor="white",
            linewidth=0.5,
        )
        ax.hlines(rates.median(), i - 0.3, i + 0.3, color=TEXT, linewidth=1.5)
        ax.annotate(
            f"median {rates.median():.1f}", (i + 0.32, rates.median()), va="center", fontsize=8.5
        )
    ax.set_xticks(range(len(order)), [f"{p}\n{(q4['powertrain'] == p).sum()} cars" for p in order])
    ax.set_xlim(-0.6, len(order) - 0.1)
    ax.set_ylabel("harsh events per 100 km")
    _finish(
        fig,
        "Harsh events per 100 km: a wide spread between cars; hybrids rate highest",
        "One dot per vehicle with ≥ 100 km; harsh = braking ≤ −3.0 or accelerating ≥ +2.5 m/s².",
    )
    return fig


def _spread(n: int, width: float = 0.5) -> list[float]:
    """Evenly spaced horizontal offsets (deterministic, so the figure never changes)."""
    if n <= 1:
        return [0.0] * n
    return [width * (i / (n - 1) - 0.5) for i in range(n)]


# --- CSV vs Parquet -----------------------------------------------------------------------


def format_benchmark(timings: pd.DataFrame) -> Figure:
    """Grouped horizontal bars: seconds per query on CSV and on Parquet.

    `timings` has columns query, csv_s, parquet_s.
    """
    fig, ax = plt.subplots(figsize=(7, 2.8))
    y = range(len(timings))
    height = 0.36
    for offset, column, label, color in (
        (-height / 2, "csv_s", "CSV (3.0 GB)", SERIES_2),
        (height / 2, "parquet_s", "Parquet (264 MB)", SERIES_1),
    ):
        seconds = timings[column].astype(float)
        bars = ax.barh(
            [i + offset for i in y], seconds, height=height * 0.9, color=color, label=label
        )
        for bar, value in zip(bars, seconds, strict=True):
            ax.annotate(
                f"{value:.2f} s",
                (value, bar.get_y() + bar.get_height() / 2),
                xytext=(4, 0),
                textcoords="offset points",
                va="center",
                fontsize=8.5,
            )
    speedups = timings["csv_s"].astype(float) / timings["parquet_s"].astype(float)
    ax.set_yticks(
        list(y), [f"{q}\n{s:.0f}× faster" for q, s in zip(timings["query"], speedups, strict=True)]
    )
    ax.invert_yaxis()
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", visible=True)
    ax.set_xlabel("seconds (fastest run)")
    ax.margins(x=0.12)
    ax.legend(loc="upper right")
    _finish(
        fig,
        "The same Spark SQL on CSV and on Parquet",
        "22.4M readings, 54 weekly files; Parquet reads only the columns, row-count "
        "metadata and week folders a query needs.",
    )
    return fig


# --- Sample-and-hold -----------------------------------------------------------------------


def speed_trace(trace: pd.DataFrame) -> Figure:
    """One trip's speed, row by row: every logged row (small gray) and the rows where the
    speed actually changed (blue). `trace` has columns seconds, speed_kmh, is_update."""
    fig, ax = plt.subplots(figsize=(8, 3.2))
    ax.step(trace["seconds"], trace["speed_kmh"], where="post", color=BASELINE_GRAY, linewidth=1.2)
    ax.scatter(
        trace["seconds"],
        trace["speed_kmh"],
        s=10,
        color="#8a8a8a",
        zorder=2,
        label="every logged row",
    )
    updates = trace[trace["is_update"]]
    ax.scatter(
        updates["seconds"],
        updates["speed_kmh"],
        s=42,
        color=SERIES_1,
        zorder=3,
        edgecolor="white",
        linewidth=1.2,
        label="a new speed value",
    )
    ax.set_xlabel("seconds into the trip")
    ax.set_ylabel("km/h")
    ax.legend(loc="upper left")
    _finish(
        fig,
        "Sample-and-hold: rows repeat the last speed until the next update",
        f"{len(trace)} rows, {len(updates)} new speed values. Acceleration is measured between "
        "new values 1 to 3 s apart, never between copies.",
    )
    return fig


# --- Maps (trip replay, braking hotspots) --------------------------------------------------
# No map tiles (they'd need the internet): a sample of every car's routes is drawn faintly
# underneath, and the roads appear from the traffic itself.

BRAKE_COLOR, ACCEL_COLOR = SERIES_2, "#00b894"
ROAD_GRAY = "#d4d4d4"
Roads = list[list[list[float]]]  # one [[lon, lat], ...] list per route


def trip_replay(trip: dict, trip_id: int, roads: Roads) -> Figure:
    """One replayed trip (the q7 document): its route, start and end, and its harsh events."""
    fig, ax = plt.subplots(figsize=(6.2, 6.6))
    _draw_trip(ax, trip, roads)
    vehicle, summary = trip["vehicle"], trip["trip"]
    _finish(
        fig,
        f"Trip replay: car {vehicle['veh_id']}, trip {trip_id}, from one document",
        f"{vehicle['powertrain']}, {summary['distance_km']:.1f} km, "
        f"{len(trip['route']['coordinates'])} route points, {len(trip['events'])} harsh events.\n"
        "Gray: other cars' routes, which trace the roads.",
    )
    return fig


def brake_hotspots(hotspots: pd.DataFrame, roads: Roads) -> Figure:
    """The q9 grid cells: circle area = harsh brakes; the top few are numbered."""
    fig, ax = plt.subplots(figsize=(6.2, 7.0))
    _draw_hotspots(ax, hotspots, roads)
    _finish(
        fig,
        "Where cars brake hard: the top 20 cells of a 0.002° grid",
        "Circle area = harsh brakes in the cell; labels: rank: brakes.\n"
        "Each cell has at least 5 different cars. Gray: a sample of all routes.",
    )
    return fig


def documents_on_a_map(trip: dict, trip_id: int, hotspots: pd.DataFrame, roads: Roads) -> Figure:
    """Both maps side by side, sized for the full width of a document page."""
    fig, (left, right) = plt.subplots(1, 2, figsize=(7.4, 4.5))
    _draw_trip(left, trip, roads)
    left.set_title(f"Q7: car {trip['vehicle']['veh_id']}'s trip {trip_id}, replayed")
    _draw_hotspots(right, hotspots, roads, label_size=8)
    right.set_title("Q9: top 20 harsh-braking cells")
    right.set_ylabel("")
    _finish(
        fig,
        "One trip document on a map, and where the fleet brakes hard",
        "Left: route and harsh events of one gas car's 8.1 km trip. Right: circle area = harsh "
        "brakes in a\n0.002° cell (labels: rank: brakes), 5+ different cars each. Gray: a sample "
        "of all routes.",
    )
    return fig


def _draw_trip(ax: Axes, trip: dict, roads: Roads) -> None:
    route = trip["route"]["coordinates"]
    lons, lats = [p[0] for p in route], [p[1] for p in route]
    _map_axes(ax, (lons, lats), roads, margin=0.15)
    ax.plot(lons, lats, color=SERIES_1, linewidth=2, zorder=2, label="route")
    for kind, color, marker in (("brake", BRAKE_COLOR, "v"), ("accel", ACCEL_COLOR, "^")):
        events = [e for e in trip["events"] if e["type"] == kind]
        ax.scatter(
            [e["lon"] for e in events],
            [e["lat"] for e in events],
            s=60,
            marker=marker,
            color=color,
            edgecolor="white",
            linewidth=1,
            zorder=3,
            label=f"harsh {'brake' if kind == 'brake' else 'acceleration'} ({len(events)})",
        )
    for (lon, lat), text in ((route[0], "start"), (route[-1], "end")):
        ax.annotate(text, (lon, lat), xytext=(6, 4), textcoords="offset points", color=TEXT)
    ax.legend(loc="lower left", frameon=True, framealpha=0.9, edgecolor="none", fontsize=8)


def _draw_hotspots(ax: Axes, hotspots: pd.DataFrame, roads: Roads, label_size: int = 9) -> None:
    _map_axes(ax, (list(hotspots["lon"]), list(hotspots["lat"])), roads, margin=0.25)
    ax.scatter(
        hotspots["lon"],
        hotspots["lat"],
        s=hotspots["brakes"] * 0.9,
        color=BRAKE_COLOR,
        alpha=0.85,
        edgecolor="white",
        linewidth=1.2,
        zorder=3,
    )
    top = hotspots.head(5)
    for rank, row in enumerate(top.itertuples(), start=1):
        # Label on the left when another numbered cell sits just to the right, or they collide.
        crowded = (
            (top["lon"] - row.lon).between(0.001, 0.025) & ((top["lat"] - row.lat).abs() < 0.006)
        ).any()
        ax.annotate(
            f"{rank}: {row.brakes}",
            (row.lon, row.lat),
            xytext=(-8, 6) if crowded else (8, 6),
            textcoords="offset points",
            ha="right" if crowded else "left",
            color=TEXT,
            fontsize=label_size,
        )


def _map_axes(ax: Axes, points: tuple[list, list], roads: Roads, margin: float) -> None:
    """Fit the view to the (lons, lats) points, draw the faint roads, and keep distances true."""
    lons, lats = points
    lon_pad = (max(lons) - min(lons)) * margin + 0.003
    lat_pad = (max(lats) - min(lats)) * margin + 0.003
    ax.add_collection(LineCollection(roads, colors=ROAD_GRAY, linewidths=0.4, zorder=1))
    ax.set_xlim(min(lons) - lon_pad, max(lons) + lon_pad)
    ax.set_ylim(min(lats) - lat_pad, max(lats) + lat_pad)
    # A degree of longitude is shorter than a degree of latitude away from the equator.
    ax.set_aspect(1 / cos(radians((min(lats) + max(lats)) / 2)))
    ax.grid(False)
    ax.tick_params(labelsize=8)
    ax.xaxis.set_major_locator(MaxNLocator(4))
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
