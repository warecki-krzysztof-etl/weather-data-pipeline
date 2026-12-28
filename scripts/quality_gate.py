import logging
from pathlib import Path
import pandas as pd

logger = logging.getLogger(__name__)

DATA_COLUMNS = (
    "geo_name_id",
    "city",
    "country",
    "observed_at",
    "temperature_2m",
    "relative_humidity_2m",
    "surface_pressure",
    "wind_speed_10m",
    "precipitation",
)


def struct_validation(input_path: Path, min_rows: int = 1) -> str:
    input_path = Path(input_path)
    silver_layer = pd.read_parquet(input_path)

    if silver_layer.empty or len(silver_layer) < min_rows:
        msg = f"Quality gate failed: rows = {len(silver_layer)} < min_rows = {min_rows}"
        logger.error(msg)
        raise ValueError(msg)

    missing_columns = sorted(set(DATA_COLUMNS) - set(silver_layer.columns))
    if missing_columns:
        msg = f"Quality gate failed: missing columns {missing_columns}"
        logger.error(msg)
        raise ValueError(msg)

    pk_cols = ["geo_name_id", "observed_at"]
    if silver_layer[pk_cols].isna().any().any():
        msg = "Quality gate failed: empty values in geo_name_id or observed_at"
        logger.error(msg)
        raise ValueError(msg)

    dup_count = int(silver_layer.duplicated(subset=pk_cols).sum())
    if dup_count > 0:
        msg = f"Quality gate failed: {dup_count} duplicate rows on {pk_cols}"
        logger.error(msg)
        raise ValueError(msg)

    checks = {
        "temperature_2m": lambda s: ~s.between(-90, 60),
        "relative_humidity_2m": lambda s: ~s.between(0, 100),
        "surface_pressure": lambda s: ~s.between(500, 1150),
        "precipitation": lambda s: s < 0,
        "wind_speed_10m": lambda s: s < 0,
    }

    for col, predicate in checks.items():
        series = silver_layer[col].dropna()
        bad_count = int(predicate(series).sum())
        if bad_count > 0:
            msg = f"Quality gate failed: {bad_count} invalid values in {col}"
            logger.error(msg)
            raise ValueError(msg)

    logger.info("Quality gate passed for %d rows (%s)", len(silver_layer), input_path)
    return str(input_path)
