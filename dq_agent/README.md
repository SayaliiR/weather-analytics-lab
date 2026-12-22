# Weather data quality agent

Checks Open-Meteo -> RAW.WEATHER_DAILY -> ANALYTICS.WEATHER_METRICS.
A local Ollama model (llama3.2:3b, no API cost) picks checks by tool calling and explains failures.
Pass/fail is decided by Python code; any check the model skips still runs.

## Run
    pip install pandas            # plus: duckdb (demo), "snowflake-connector-python[pandas]" (Snowflake)
    python demo.py /path/to/weather_lab/dbt
    python agent.py --city "San Jose:37.34:-121.89" --city "Seattle:47.61:-122.33" --raw raw_broken.csv --metrics metrics_broken.csv

Against Snowflake: `source dbt.env`, then use `--snowflake` with your own cities. It only reads.
Exit code is 1 when a check fails. `--no-llm` skips the model.

## Limits
- Tested on sample data (dbt SQL run in DuckDB), not on Snowflake.
- Tableau is not checked, only the table behind it.
- Open-Meteo revises recent values, so small mismatches on an older load can be expected.
