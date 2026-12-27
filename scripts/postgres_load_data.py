import sqlalchemy
from pathlib import Path
from sqlalchemy import text
import pandas as pd
import os

def load_data_to_postgres(input_path:Path, 
                          table_name: str = "weather_silver_layer", 
                          schema: str = "public",) -> int:

    input_path = Path(input_path)
    silver_layer = pd.read_parquet(input_path)

    if silver_layer.empty:
        return 0

    postgres_path = (
                        os.getenv("WEATHER_PG_URL")
                        or os.getenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
                        or "postgresql+psycopg2://chrisdata:weatherenv@localhost:5434/weather_data"
                    )

    engine = sqlalchemy.create_engine(postgres_path)
    ## zmienic localhosta na postgres i 5434 na 5432 jak juz to bedzie w dag'u

    staging_table = f"_stg_{table_name}"
    full_target = f'"{schema}"."{table_name}"'
    full_staging = f'"{schema}"."{staging_table}"'


    create_sql_table = text(f"""
                        CREATE TABLE IF NOT EXISTS {full_target}
                        (
                        geo_name_id BIGINT NOT NULL,
                        city TEXT,
                        country TEXT,
                        source TEXT,
                        fetched_at TIMESTAMPTZ,
                        observed_at TIMESTAMP NOT NULL,
                        api_latitude DOUBLE PRECISION,
                        api_longitude DOUBLE PRECISION,
                        temperature_2m DOUBLE PRECISION,
                        relative_humidity_2m BIGINT,
                        surface_pressure DOUBLE PRECISION,
                        wind_speed_10m DOUBLE PRECISION,
                        precipitation DOUBLE PRECISION,
                        PRIMARY KEY (geo_name_id, observed_at)
                        );
                            """)

    upsert_sql = text(f"""
        INSERT INTO {full_target} (
            geo_name_id, city, country, source, fetched_at, observed_at,
            api_latitude, api_longitude, temperature_2m, relative_humidity_2m,
            surface_pressure, wind_speed_10m, precipitation
        )
        SELECT
            geo_name_id, city, country, source, fetched_at, observed_at,
            api_latitude, api_longitude, temperature_2m, relative_humidity_2m,
            surface_pressure, wind_speed_10m, precipitation
        FROM {full_staging}
        ON CONFLICT (geo_name_id, observed_at) DO UPDATE SET
            fetched_at = EXCLUDED.fetched_at,
            temperature_2m = EXCLUDED.temperature_2m,
            relative_humidity_2m = EXCLUDED.relative_humidity_2m,
            surface_pressure = EXCLUDED.surface_pressure,
            wind_speed_10m = EXCLUDED.wind_speed_10m,
            precipitation = EXCLUDED.precipitation;
    """)

    with engine.begin() as conn:
        conn.execute(create_sql_table)

        silver_layer.to_sql(
            name = staging_table,
            con = conn,
            schema = schema,
            if_exists="replace",
            index=False,
            method="multi",
            chunksize=1000,
        )

        conn.execute(upsert_sql)
        conn.execute(text(f"DROP TABLE IF EXISTS {full_staging};"))

    return len(silver_layer)


