#!/usr/bin/env python3
"""Generate a small synthetic copy of the Kaggle "Air Quality Data in India" hourly files (stdlib only).

    python3 aws/scripts/make_sample_data.py --out data/sample

Writes, in the exact Kaggle schemas:
  stations.csv      StationId,StationName,City,State,Status
  station_hour.csv  StationId,Datetime,PM2.5,PM10,NO,NO2,NOx,NH3,CO,SO2,O3,Benzene,Toluene,Xylene,AQI,AQI_Bucket

24 stations in 6 cities, hourly 2019-10-01 00:00 .. 2020-06-30 23:00, with staggered station start dates and
outages (~100k rows). Patterns: winter/post-monsoon smog peak in the north (Nov-Dec severe episodes), monsoon
clean-up, evening/morning PM peaks and an afternoon ozone peak, a 2020 lockdown dip (25 Mar - 31 May).
Data-quality issues for the cleaning step: blank values, a few negative and absurdly high readings, a few
duplicate rows. AQI is a CPCB-style max of the PM2.5/PM10 sub-indices and AQI_Bucket always matches AQI.
The RNG is seeded, so the output is reproducible.
"""
import argparse
import csv
import math
import os
import random
from datetime import date, datetime, timedelta

START = datetime(2019, 10, 1)
END = datetime(2020, 6, 30, 23)
LOCKDOWN = (date(2020, 3, 25), date(2020, 5, 31))

# city: (state, station-id prefix, base PM2.5, winter amplitude, station names)
CITIES = {
    "Delhi": ("Delhi", "DL", 88, 1.0, ["Anand Vihar", "ITO", "Punjabi Bagh", "R K Puram", "Dwarka Sector 8"]),
    "Lucknow": ("Uttar Pradesh", "UP", 82, 0.9, ["Talkatora", "Lalbagh", "Gomti Nagar", "Central School"]),
    "Kolkata": ("West Bengal", "WB", 65, 0.8, ["Victoria", "Ballygunge", "Jadavpur", "Rabindra Bharati"]),
    "Mumbai": ("Maharashtra", "MH", 42, 0.5, ["Bandra", "Colaba", "Worli", "Powai"]),
    "Chennai": ("Tamil Nadu", "TN", 32, 0.3, ["Alandur", "Velachery", "Manali"]),
    "Bengaluru": ("Karnataka", "KA", 30, 0.3, ["BTM Layout", "Peenya", "Silk Board", "Hebbal"]),
}

# Month multiplier for a north-Indian city (scaled by each city's winter amplitude).
MONTH_FACTOR = {10: 1.35, 11: 2.05, 12: 1.9, 1: 1.75, 2: 1.4, 3: 1.0, 4: 0.85, 5: 0.8, 6: 0.55}
# Hour-of-day multiplier for PM: morning rush peak, afternoon dilution low, late-evening peak.
DIURNAL = [1.30, 1.25, 1.20, 1.15, 1.10, 1.10, 1.15, 1.25, 1.30, 1.20, 1.05, 0.90,
           0.80, 0.72, 0.68, 0.70, 0.78, 0.90, 1.05, 1.20, 1.32, 1.40, 1.42, 1.38]

PM25_BP = [(0, 30, 0, 50), (30, 60, 50, 100), (60, 90, 100, 200), (90, 120, 200, 300),
           (120, 250, 300, 400), (250, 500, 400, 500)]
PM10_BP = [(0, 50, 0, 50), (50, 100, 50, 100), (100, 250, 100, 200), (250, 350, 200, 300),
           (350, 430, 300, 400), (430, 800, 400, 500)]
BUCKETS = [(50, "Good"), (100, "Satisfactory"), (200, "Moderate"), (300, "Poor"), (400, "Very Poor"),
           (10_000, "Severe")]

HEADER = ["StationId", "Datetime", "PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
          "Benzene", "Toluene", "Xylene", "AQI", "AQI_Bucket"]


def sub_index(value, breakpoints):
    for lo, hi, ilo, ihi in breakpoints:
        if value <= hi:
            return ilo + (ihi - ilo) * (value - lo) / (hi - lo)
    return 500.0


def bucket(aqi):
    for hi, label in BUCKETS:
        if aqi <= hi:
            return label
    return "Severe"


def fmt(v, nd=2):
    return "" if v is None else f"{v:.{nd}f}"


def build_stations(rng):
    stations = []
    for city, (state, prefix, base, amp, names) in CITIES.items():
        for i, name in enumerate(names, start=1):
            sid = f"{prefix}{i:03d}"
            stations.append({
                "StationId": sid, "StationName": f"{name}, {city} - CPCB", "City": city, "State": state,
                "Status": "Active", "base": base * rng.uniform(0.85, 1.2), "amp": amp,
                # stagger start dates so coverage differs per station (like the real data)
                "start": START + timedelta(days=rng.choice([0, 0, 0, 20, 45, 75, 100])),
                "has_xylene": rng.random() < 0.4, "has_benzene": rng.random() < 0.8,
            })
    return stations


def outage_hours(rng):
    """A set of hour offsets when the station reports nothing (multi-day outages + single dropped hours)."""
    total = int((END - START).total_seconds() // 3600) + 1
    off = set()
    for _ in range(rng.randint(4, 9)):
        s = rng.randrange(total)
        off.update(range(s, min(total, s + rng.randint(24, 24 * 16))))
    off.update(rng.sample(range(total), total // 25))
    return off


def generate(out_dir, seed):
    rng = random.Random(seed)
    stations = build_stations(rng)
    os.makedirs(out_dir, exist_ok=True)

    with open(os.path.join(out_dir, "stations.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["StationId", "StationName", "City", "State", "Status"])
        for s in stations:
            w.writerow([s["StationId"], s["StationName"], s["City"], s["State"], s["Status"]])

    # One shared daily "weather" factor per city: stagnant days (smog episodes) vs windy/rainy days.
    days = (END.date() - START.date()).days + 1
    city_day = {}
    for city in CITIES:
        level, series = 0.0, []
        for _ in range(days):
            level = 0.75 * level + rng.gauss(0, 0.28)        # AR(1) -> multi-day episodes
            series.append(math.exp(level))
        city_day[city] = series

    rows, stats = 0, {"severe": 0, "invalid": 0, "dups": 0}
    with open(os.path.join(out_dir, "station_hour.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(HEADER)
        for s in stations:
            off = outage_hours(rng)
            t, k = s["start"], int((s["start"] - START).total_seconds() // 3600)
            while t <= END:
                if k not in off:
                    row = make_row(rng, s, t, city_day[s["City"]][(t.date() - START.date()).days], stats)
                    w.writerow(row)
                    rows += 1
                    if rng.random() < 0.0005:                  # exact duplicate line
                        w.writerow(row)
                        rows += 1
                        stats["dups"] += 1
                t += timedelta(hours=1)
                k += 1
    return len(stations), rows, stats


def make_row(rng, s, t, day_factor, stats):
    m, h = t.month, t.hour
    season = 1 + (MONTH_FACTOR[m] - 1) * s["amp"] if MONTH_FACTOR[m] > 1 else MONTH_FACTOR[m]
    lockdown = 0.55 if LOCKDOWN[0] <= t.date() <= LOCKDOWN[1] else 1.0
    noise = rng.lognormvariate(0, 0.18)
    pm25 = s["base"] * season * DIURNAL[h] * day_factor * lockdown * noise
    pm10 = pm25 * rng.uniform(1.6, 2.1) * (1.1 if m in (4, 5) and lockdown == 1.0 else 1.0)
    traffic = DIURNAL[h] * lockdown ** 1.4
    no = max(0.5, 18 * traffic * season ** 0.5 * rng.lognormvariate(0, 0.35))
    no2 = max(1.0, 35 * traffic ** 0.8 * season ** 0.4 * rng.lognormvariate(0, 0.25))
    nox = no + no2 + rng.uniform(0, 8)
    nh3 = 25 * season ** 0.5 * rng.lognormvariate(0, 0.3)
    co = 1.2 * traffic * season ** 0.6 * rng.lognormvariate(0, 0.3)
    so2 = 12 * rng.lognormvariate(0, 0.35)
    o3 = 15 + 45 * max(0.0, math.sin(math.pi * (h - 7) / 12)) * (1.2 if m in (3, 4, 5) else 0.9) \
        * rng.lognormvariate(0, 0.25)
    benzene = 3.0 * traffic * season ** 0.5 * rng.lognormvariate(0, 0.4) if s["has_benzene"] else None
    toluene = 12 * traffic * season ** 0.5 * rng.lognormvariate(0, 0.4) if s["has_benzene"] else None
    xylene = 2.0 * traffic * rng.lognormvariate(0, 0.5) if s["has_xylene"] else None

    vals = [pm25, pm10, no, no2, nox, nh3, co, so2, o3, benzene, toluene, xylene]
    # blanks: individual sensors drop out
    vals = [None if (v is not None and rng.random() < 0.04) else v for v in vals]

    pm25_v, pm10_v = vals[0], vals[1]
    aqi = None
    if pm25_v is not None or pm10_v is not None:
        aqi = round(max(sub_index(pm25_v, PM25_BP) if pm25_v is not None else 0,
                        sub_index(pm10_v, PM10_BP) if pm10_v is not None else 0))
    if aqi is not None and aqi > 400:
        stats["severe"] += 1

    # sensor errors (after AQI so AQI stays plausible): negative and absurdly high values
    if rng.random() < 0.002:
        i = rng.randrange(12)
        if vals[i] is not None:
            vals[i] = rng.choice([-1.0 * rng.uniform(1, 50), rng.uniform(5000, 99999)])
            stats["invalid"] += 1
    if rng.random() < 0.0003 and aqi is not None:
        aqi = rng.choice([-1, 1500])                       # invalid AQI (cleaning nulls it)
        stats["invalid"] += 1

    return [s["StationId"], t.strftime("%Y-%m-%d %H:%M:%S"), *[fmt(v) for v in vals],
            "" if aqi is None else f"{aqi:.1f}", "" if aqi is None else bucket(aqi)]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", default="data/sample", help="output directory (default data/sample)")
    ap.add_argument("--seed", type=int, default=42, help="random seed (default 42)")
    a = ap.parse_args()
    n_stations, rows, stats = generate(a.out, a.seed)
    print(f"wrote {a.out}/stations.csv ({n_stations} stations) and {a.out}/station_hour.csv ({rows} rows); "
          f"severe-AQI rows={stats['severe']}, invalid values={stats['invalid']}, duplicate rows={stats['dups']}")


if __name__ == "__main__":
    main()
