from __future__ import annotations

import pendulum
import requests
import pandas as pd

from airflow.sdk import dag, task, Variable

ENTITY = "Germany"  # change to any country Ember tracks
VALUE_COLUMN = "emissions_intensity_gco2_per_kwh"  # check this against the real response first, see note below
OUTPUT_PATH = "/opt/airflow/output/carbon_intensity_yearly.csv"


@dag(
    dag_id="carbon_intensity_yearly_pipeline",
    schedule=None,          # manual trigger only, for now
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["hello-world", "ember"],
)
def carbon_intensity_pipeline():

    @task
    def extract() -> list[dict]:
        api_key = Variable.get("ember_api_key")
        url = "https://api.ember-energy.org/v1/carbon-intensity/monthly"
        params = {
            "entity": ENTITY,
            "include_all_dates_value_range": "true",
            "api_key": "c1431545-7571-d09c-d51b-537a479f89b0",
        }
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        payload = response.json()
        records = payload["data"]
        print(f"Fetched {len(records)} monthly records")
        print("Sample record:", records[0])  # look at this in the logs first run
        return records

    @task
    def transform(records: list[dict]) -> list[dict]:
        df = pd.DataFrame(records)
        df["date"] = pd.to_datetime(df["date"])
        df["year"] = df["date"].dt.year

        yearly = (
            df.groupby("year")[VALUE_COLUMN]
            .agg(avg_intensity="mean", min_intensity="min", max_intensity="max", month_count="count")
            .reset_index()
        )
        return yearly.to_dict(orient="records")

    @task
    def load(yearly_records: list[dict]) -> None:
        df = pd.DataFrame(yearly_records)
        df.to_csv(OUTPUT_PATH, index=False)
        print(f"Wrote {len(df)} yearly rows to {OUTPUT_PATH}")

    raw = extract()
    yearly = transform(raw)
    load(yearly)


carbon_intensity_pipeline()