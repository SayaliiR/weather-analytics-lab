"""Data quality agent for the weather pipeline.

A local Ollama model picks which checks to run (tool calling) and explains failures.
Checks are plain Python, so results do not depend on the model. Any check the model
skips is run anyway.

  python agent.py --city "San Jose:37.34:-121.89" --raw raw.csv --metrics metrics.csv
  python agent.py --city "San Jose:37.34:-121.89" --snowflake
"""
import argparse
import json
import os
import urllib.parse
import urllib.request

import pandas as pd

from checks import CHECKS

OLLAMA = "http://localhost:11434/api/chat"
FIELDS = {"temperature_2m_max": "temp_max", "temperature_2m_min": "temp_min",
          "temperature_2m_mean": "temp_mean", "precipitation_sum": "precipitation_sum",
          "wind_speed_10m_max": "wind_speed_max", "weather_code": "weather_code"}


def fetch_source(cities, past_days=60):
    frames = []
    for spec in cities:
        name, lat, lon = spec.split(":")
        query = urllib.parse.urlencode({"latitude": lat, "longitude": lon, "daily": ",".join(FIELDS),
                                        "past_days": past_days, "forecast_days": 7, "timezone": "auto"})
        with urllib.request.urlopen(f"https://api.open-meteo.com/v1/forecast?{query}", timeout=30) as r:
            daily = json.load(r)["daily"]
        df = pd.DataFrame(daily).rename(columns=FIELDS | {"time": "date"})
        df.insert(0, "city", name)
        frames.append(df)
    out = pd.concat(frames, ignore_index=True)
    out["date"] = pd.to_datetime(out.date)
    return out


def clean(df):
    df.columns = [c.lower() for c in df.columns]
    df["date"] = pd.to_datetime(df.date)
    df["is_forecast"] = df.is_forecast.astype(str).str.lower().isin(["true", "1"])
    return df


def load_snowflake():
    """Read-only. Uses the same environment variables as dbt/profiles.yml."""
    import snowflake.connector
    e = os.environ
    con = snowflake.connector.connect(
        account=e["DBT_ACCOUNT"], user=e["DBT_USER"], role=e["DBT_ROLE"],
        warehouse=e["DBT_WAREHOUSE"], database=e["DBT_DATABASE"],
        private_key_file=e["DBT_PRIVATE_KEY_PATH"],
        private_key_file_pwd=e["DBT_PRIVATE_KEY_PASSPHRASE"])
    cur = con.cursor()
    try:
        return [clean(cur.execute(f"select * from {t}").fetch_pandas_all())
                for t in ("raw.weather_daily", "analytics.weather_metrics")]
    finally:
        con.close()


def chat(model, messages, tools=None):
    body = {"model": model, "messages": messages, "stream": False, "options": {"temperature": 0}}
    if tools:
        body["tools"] = tools
    req = urllib.request.Request(OLLAMA, json.dumps(body).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=180) as r:
        return json.load(r)["message"]


def run_agent(data, model, max_steps=6):
    results, chosen = {}, []
    tools = [{"type": "function", "function": {"name": n, "description": d,
              "parameters": {"type": "object", "properties": {}}}} for n, (_, d) in CHECKS.items()]
    messages = [{"role": "system", "content": "You are a data quality agent. Call every check tool once."},
                {"role": "user", "content": "Check the weather pipeline."}]

    def run(name):
        results[name] = CHECKS[name][0](*data)
        return results[name]

    if model:
        try:
            for _ in range(max_steps):
                msg = chat(model, messages, tools)
                messages.append(msg)
                calls = msg.get("tool_calls") or []
                if not calls:
                    left = [n for n in CHECKS if n not in results]
                    messages.append({"role": "user", "content": "Still not run: " + ", ".join(left) + ". Call them now."})
                    continue
                for call in calls:
                    name = call["function"]["name"]
                    if name in CHECKS:
                        chosen.append(name)
                        reply = json.dumps(run(name)) or "passed"
                    else:
                        reply = "unknown tool"
                    messages.append({"role": "tool", "tool_name": name, "content": reply})
                if len(results) == len(CHECKS):
                    break
        except OSError as err:
            print(f"Ollama unavailable ({err}); running checks without it.")
            model = None

    for name in CHECKS:          # guardrail: nothing is skipped
        if name not in results:
            run(name)

    failures = {n: p for n, p in results.items() if p}
    explanation = ""
    if model and failures:       # one short call, only when something failed
        try:
            explanation = chat(model, [{"role": "user", "content":
                "These data quality checks failed in a pipeline: Open-Meteo API -> Airflow -> "
                "Snowflake raw table -> dbt metrics table -> Tableau. In under 120 words, give the "
                "likely cause and what to check first. A fault in an earlier stage causes failures in later "
                "ones, so start with the earliest stage that failed. Use only these findings:\n"
                + json.dumps(failures)}])["content"].strip()
        except OSError as err:
            explanation = f"(no explanation: {err})"
    return results, chosen, explanation


def report(results, chosen, explanation):
    for name in CHECKS:
        problems = results[name]
        print(f"[{'FAIL' if problems else 'PASS'}] {name}")
        for p in problems:
            print(f"       - {p}")
    print(f"\nChecks picked by the model: {len(set(chosen))}/{len(CHECKS)}")
    if explanation:
        print(f"\nLikely cause (model-written, verify it):\n{explanation}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--city", action="append", required=True, help="name:lat:lon (repeatable)")
    ap.add_argument("--raw")
    ap.add_argument("--metrics")
    ap.add_argument("--snowflake", action="store_true")
    ap.add_argument("--model", default="llama3.2:3b")
    ap.add_argument("--no-llm", action="store_true")
    a = ap.parse_args()
    if a.snowflake:
        raw, metrics = load_snowflake()
    elif a.raw and a.metrics:
        raw, metrics = clean(pd.read_csv(a.raw)), clean(pd.read_csv(a.metrics))
    else:
        ap.error("give --snowflake, or both --raw and --metrics")
    data = (raw, metrics, fetch_source(a.city), pd.Timestamp.now().normalize())
    results, chosen, explanation = run_agent(data, None if a.no_llm else a.model)
    report(results, chosen, explanation)
    raise SystemExit(1 if any(results.values()) else 0)   # non-zero fails an Airflow task


if __name__ == "__main__":
    main()
