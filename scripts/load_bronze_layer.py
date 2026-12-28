import requests
import pandas as pd
import numpy as np
import logging
import time
from pathlib import Path
from datetime import  datetime, timezone

logging.basicConfig(format='%(asctime)s :: %(levelname)s :: %(funcName)s :: %(lineno)d \
:: %(message)s', level = logging.INFO)

logger = logging.getLogger(__name__)

def load_raw_data(file_path: Path) -> list[dict]:
    try:
        logger.info("-----Starting loading data from %s-----", file_path)

        with file_path.open("r", 
                            encoding="utf-8", 
                            newline="") as file:
            raw_weather_frame = pd.read_csv(file)

        logger.info("Loaded %d rows", len(raw_weather_frame))      
        return raw_weather_frame.to_dict(orient = "records")

    except FileNotFoundError:
        logger.critical("File not found - %s", file_path)
        raise

def build_params(batch: list[dict]) -> dict:
    return {
        "latitude": ",".join(str(row["latitude"]) for row in batch),
        "longitude": ",".join(str(row["longitude"]) for row in batch),
        "current": "temperature_2m,relative_humidity_2m,surface_pressure,wind_speed_10m,precipitation",
        "timezone": "auto",
    }

def fetch_batch(session: requests.Session, batch: list[dict], max_retries: int = 3):
    url = "https://api.open-meteo.com/v1/forecast"
    params = build_params(batch)

    for attempt in range(max_retries):
        try:
            response = session.get(url, params=params, timeout=20)

            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                wait_seconds = int(retry_after) if retry_after and retry_after.isdigit() else 10 * (attempt + 1)
                logger.warning(
                    "HTTP 429 (Too Many Requests). Waiting %ds before retry (%d/%d)",
                    wait_seconds,
                    attempt + 1,
                    max_retries,
                )
                time.sleep(wait_seconds)
                continue

            response.raise_for_status()
            return response.json()

        except requests.RequestException as e:
            logger.critical("Error with request: %s", e)
            raise

    raise RuntimeError(f"Open-Meteo returned 429 after {max_retries} retries")

def pair_batch_with_payload(
        batch: list[dict],
        payload: list[dict] | dict,
) -> list[dict]:
    items = payload if isinstance(payload, list) else [payload]

    if len(batch) != len(items):
        raise ValueError(f"Package length and API answer error: pack_len: {len(batch)}, api_ans: {len(items)}")

    fetched_at = datetime.now(timezone.utc).isoformat()
    paires: list[dict] = []

    for city_row, weather_object in zip(batch, items):
        paires.append({
            "source": "open-meteo",
            "fetched_at": fetched_at,
            "geo_name_id": city_row.get("geo_name_id"),
            "city": city_row.get("city"),
            "country": city_row.get("country"),
            "input_latitude": city_row.get("latitude"),
            "input_longitude": city_row.get("longitude"),
            "payload": weather_object,
        })

    return paires

def bronze_layer_records(input_path: Path, output_path: Path, batch_size: int = 50) -> Path:
        cities = load_raw_data(input_path)
        all_paired :list[dict] = []
    
        with requests.Session() as session:
            for start in range(0, len(cities), batch_size):
                batch = cities[start:start+batch_size]
                logger.info("Fetching batch %d to %d cities", start, start+len(batch)-1)
                payload = fetch_batch(session, batch)
                paired = pair_batch_with_payload(batch, payload)
                all_paired.extend(paired)
                time.sleep(1)
    
        bronze_layer_data = pd.DataFrame(all_paired)
        output_path.parent.mkdir(parents=True, 
                          exist_ok=True)
        bronze_layer_data.to_parquet(output_path, 
                                     index=False)
    
        cleaned_bronze_layer_data = bronze_layer_data.dropna()
        deleted_count = len(bronze_layer_data) - len(cleaned_bronze_layer_data)
        print(f"Deleted {deleted_count} NULL data rows\n")
    
    
        logger.info("Data already fetched. Paired records: %d", len(all_paired))

        return str(output_path)