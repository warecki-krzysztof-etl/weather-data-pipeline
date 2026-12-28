import json
import logging
from pathlib import Path
import pandas as pd
import numpy as np

logger = logging.getLogger(__name__)

CURRENT_METRICS = (
    "temperature_2m",
    "relative_humidity_2m",
    "surface_pressure",
    "wind_speed_10m",
    "precipitation"
)

def parse_payload(payload: object) -> dict:
    if (isinstance(payload, dict)):
        return payload
    if(isinstance(payload, str)):
        return json.loads(payload)

    return {}

def flatten_bronze_records(input_path: Path, output_path: Path) -> Path:
    input_path = Path(input_path)
    output_path = Path(output_path)
    bronze_df = pd.read_parquet(input_path)
    rows: list[dict] = []

    for record in bronze_df.to_dict(orient="records"):
        payload = parse_payload(record.get("payload"))
        current = payload.get("current")
        if not isinstance(current, dict):
            continue

        row = {
            "geo_name_id": record.get("geo_name_id"),
            "city": record.get("city"),
            "country": record.get("country"),
            "source": record.get("source"),
            "fetched_at": record.get("fetched_at"),
            "observed_at": current.get("time"),
            "api_latitude": payload.get("latitude"),
            "api_longitude": payload.get("longitude"),
        }

        for metric in CURRENT_METRICS:
            row[metric] = current.get(metric)

        rows.append(row)

    silver_df = pd.DataFrame(rows)
    if silver_df.empty:
        return str(output_path)

    silver_df["observed_at"] = pd.to_datetime(silver_df["observed_at"], errors="coerce")
    silver_df["fetched_at"] = pd.to_datetime(
        silver_df["fetched_at"],
        utc=True,
        errors="coerce",
    )

    output_path.parent.mkdir(parents=True, 
                            exist_ok=True)
    silver_df.to_parquet(output_path, 
                                index=False)

    return str(output_path)