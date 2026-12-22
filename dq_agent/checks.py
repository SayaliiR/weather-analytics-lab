"""Deterministic data quality checks. No LLM here: pass/fail is always computed in code.

Each check returns a list of problem strings (empty list = passed).
Inputs are DataFrames with lower-case column names:
  raw     = RAW.WEATHER_DAILY
  metrics = ANALYTICS.WEATHER_METRICS
  source  = a fresh Open-Meteo pull
"""
import pandas as pd

KEY = ["city", "date"]
VALUES = ["temp_max", "temp_min", "temp_mean", "precipitation_sum", "wind_speed_max"]


def _rows(df):
    return [f"{r.city} {r.date:%Y-%m-%d}" for r in df.itertuples()]


def _summary(label, df):
    if df.empty:
        return []
    return [f"{label}: {len(df)} row(s), e.g. {', '.join(_rows(df)[:3])}"]


def freshness(raw, metrics, source, today):
    out = []
    for city, g in raw.groupby("city"):
        observed = g[~g.is_forecast]
        if observed.empty or (today - observed.date.max()).days > 1:
            last = "none" if observed.empty else f"{observed.date.max():%Y-%m-%d}"
            out.append(f"{city}: latest observed day is {last}")
    out += [f"{c}: in source but not in raw" for c in sorted(set(source.city) - set(raw.city))]
    return out


def completeness(raw, metrics, source, today):
    out = _summary("duplicate city/date in raw", raw[raw.duplicated(KEY)])
    for city, g in raw.groupby("city"):
        gaps = pd.date_range(g.date.min(), g.date.max()).difference(g.date)
        if len(gaps):
            out.append(f"{city}: {len(gaps)} missing date(s), first {gaps[0]:%Y-%m-%d}")
    m = raw[KEY].drop_duplicates().merge(metrics[KEY], on=KEY, how="outer", indicator=True)
    out += _summary("in raw but not in dashboard table", m[m._merge == "left_only"])
    out += _summary("in dashboard table but not in raw", m[m._merge == "right_only"])
    return out


def validity(raw, metrics, source, today):
    out = []
    for col in VALUES:
        out += _summary(f"null {col}", raw[raw[col].isna()])
    out += _summary("temp_min/mean/max out of order",
                    raw[(raw.temp_min > raw.temp_mean) | (raw.temp_mean > raw.temp_max)])
    out += _summary("negative precipitation", raw[raw.precipitation_sum < 0])
    # stg_weather coalesces missing rain to 0, which the dashboard then counts as a dry day
    out += _summary("missing rain counted as a dry day", raw[raw.precipitation_sum.isna()])
    return out


def source_reconciliation(raw, metrics, source, today, tolerance=0.5):
    """Observed days only: forecasts change between pulls by design."""
    m = raw[~raw.is_forecast].merge(source, on=KEY, suffixes=("", "_src"))
    if m.empty:
        return ["no overlapping observed days between raw and source"]
    out = []
    for col in VALUES:
        a, b = m[col], m[f"{col}_src"]
        bad = ((a - b).abs() > tolerance) | (a.isna() != b.isna())
        out += _summary(f"{col} differs from source by more than {tolerance}", m[bad])
    return out


def metric_reconciliation(raw, metrics, source, today, tolerance=0.02):
    """Recompute dashboard metrics from raw and compare with the dbt table."""
    exp = raw.drop_duplicates(KEY).sort_values(KEY).reset_index(drop=True)
    rain = exp.precipitation_sum.fillna(0)
    by_city = exp.city
    exp["temp_mean_7d_avg"] = exp.groupby("city").temp_mean.transform(lambda s: s.rolling(7, 1).mean())
    exp["temp_mean_30d_avg"] = exp.groupby("city").temp_mean.transform(lambda s: s.rolling(30, 1).mean())
    exp["rainfall_7d_total"] = rain.groupby(by_city).transform(lambda s: s.rolling(7, 1).sum())
    baseline = exp.temp_mean.where(~exp.is_forecast).groupby(by_city).transform("mean")
    exp["temp_anomaly"] = exp.temp_mean - baseline
    dry = rain < 1
    run_id = (~dry).astype(int).groupby(by_city).cumsum()
    exp["dry_spell_length"] = dry.astype(int).groupby([by_city, run_id]).cumsum()

    m = metrics.merge(exp, on=KEY, suffixes=("", "_exp"))
    out = []
    for col in ["temp_mean_7d_avg", "temp_mean_30d_avg", "rainfall_7d_total",
                "temp_anomaly", "dry_spell_length"]:
        a, b = m[col], m[f"{col}_exp"]
        bad = ((a - b).abs() > tolerance) | (a.isna() != b.isna())
        out += _summary(f"{col} does not match recomputation from raw", m[bad])
    return out


CHECKS = {
    "freshness": (freshness, "Is the latest observed data recent for every city?"),
    "completeness": (completeness, "Missing or duplicate dates, and rows lost between raw and dashboard."),
    "validity": (validity, "Nulls and impossible values in raw data."),
    "source_reconciliation": (source_reconciliation, "Compare raw values with the Open-Meteo API."),
    "metric_reconciliation": (metric_reconciliation, "Recompute dashboard metrics from raw and compare."),
}
