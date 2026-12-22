"""Build sample raw and dashboard CSVs without Snowflake, by running your dbt SQL in DuckDB.

  python demo.py /path/to/weather_lab/dbt
Writes raw.csv, metrics.csv, and *_broken.csv copies with deliberate faults.
"""
import re
import sys
from pathlib import Path

import duckdb
import pandas as pd

from agent import fetch_source

CITIES = ["San Jose:37.34:-121.89", "Seattle:47.61:-122.33"]   # sample cities

models = Path(sys.argv[1]) / "models"
staging = (models / "staging/stg_weather.sql").read_text()
final = (models / "analytics/weather_metrics.sql").read_text()

raw = fetch_source(CITIES)
raw["is_forecast"] = raw.date > pd.Timestamp.now().normalize()
coords = {c.split(":")[0]: c.split(":")[1:] for c in CITIES}
raw["latitude"] = raw.city.map(lambda c: float(coords[c][0]))
raw["longitude"] = raw.city.map(lambda c: float(coords[c][1]))


def build_metrics(raw_df):
    con = duckdb.connect()
    con.register("weather_daily", raw_df)
    s = staging.replace("{{ source('raw', 'weather_daily') }}", "weather_daily")
    s = re.sub(r"to_char\(date, 'YYYY-MM-DD'\)", "strftime(date, '%Y-%m-%d')", s)
    con.execute(f"create view stg_weather as {s}")
    return con.execute(final.replace("{{ ref('stg_weather') }}", "stg_weather")).df()


metrics = build_metrics(raw)
raw.to_csv("raw.csv", index=False)
metrics.to_csv("metrics.csv", index=False)

# Faults: a missing day, a wrong raw value, and a stale dashboard number
bad_raw = raw.drop(index=10).reset_index(drop=True)
bad_raw.loc[20, "temp_max"] += 15
bad_metrics = metrics.copy()
bad_metrics.loc[30, "rainfall_7d_total"] += 25
bad_raw.to_csv("raw_broken.csv", index=False)
bad_metrics.to_csv("metrics_broken.csv", index=False)
print("Sample files written.")
