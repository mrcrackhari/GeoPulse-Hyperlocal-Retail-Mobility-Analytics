"""GeoPulse Day 13 H3 Snowflake load & row-count verifier (Member 2).

Checks local Parquet output (data/processed/h3_hexbins/) against Contract 9.4 and,
when Snowflake credentials are configured in .env, verifies that RAW.H3_HEXBINS
row count and ping_count sum match the local Parquet files.
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import Dict, Optional, Tuple

LOG = logging.getLogger("geopulse.verify_h3_load")

DEFAULT_PATH = "data/processed/h3_hexbins"
DEFAULT_TABLE = "RAW.H3_HEXBINS"
REQUIRED_SF_VARS = (
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_USER",
    "SNOWFLAKE_PASSWORD",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_WAREHOUSE",
)
EXPECTED_COLUMNS: Tuple[str, ...] = (
    "hex_id",
    "resolution",
    "hour_of_day",
    "day_type",
    "ping_count",
    "unique_devices",
    "center_lat",
    "center_lon",
)


def load_dotenv_if_present() -> None:
    try:
        from dotenv import load_dotenv  # type: ignore

        load_dotenv()
    except ImportError:
        pass


def inspect_local_parquet(path: str) -> Dict[str, object]:
    """Read local H3 Parquet folder metadata and exact row/ping totals."""
    import pyarrow.parquet as pq  # type: ignore

    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"H3 Parquet path does not exist: {p}")
    files = [p] if p.is_file() else sorted(f for f in p.glob("*.parquet") if f.is_file())
    if not files:
        raise FileNotFoundError(f"No *.parquet files found in {p}")

    schema_names = tuple(pq.ParquetFile(files[0]).schema_arrow.names)
    if tuple(c.lower() for c in schema_names) != EXPECTED_COLUMNS:
        raise ValueError(f"Schema mismatch: got {schema_names}, expected {EXPECTED_COLUMNS}")

    total_rows = 0
    total_pings = 0
    weekday_pings = 0
    weekend_pings = 0
    sample_hexes = []

    for f in files:
        tbl = pq.read_table(f, columns=["hex_id", "day_type", "ping_count"])
        total_rows += tbl.num_rows
        df = tbl.to_pandas()
        if not df.empty:
            total_pings += int(df["ping_count"].sum())
            weekday_pings += int(df.loc[df["day_type"] == "weekday", "ping_count"].sum())
            weekend_pings += int(df.loc[df["day_type"] == "weekend", "ping_count"].sum())
            if len(sample_hexes) < 3:
                for h in df["hex_id"].drop_duplicates().tolist():
                    if h not in sample_hexes:
                        sample_hexes.append(h)
                    if len(sample_hexes) == 3:
                        break

    return {
        "files": len(files),
        "parquet_rows": total_rows,
        "total_pings": total_pings,
        "weekday_pings": weekday_pings,
        "weekend_pings": weekend_pings,
        "sample_hexes": sample_hexes,
    }


def fetch_snowflake_counts(table: str) -> Tuple[int, int]:
    """Return (row_count, sum_ping_count) from Snowflake RAW.H3_HEXBINS."""
    import snowflake.connector  # type: ignore

    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        role=os.getenv("SNOWFLAKE_ROLE") or None,
    )
    try:
        cur = conn.cursor()
        try:
            cur.execute(f"SELECT COUNT(*), COALESCE(SUM(ping_count), 0) FROM {table}")
            row_count, ping_sum = cur.fetchone()
            return int(row_count), int(ping_sum)
        finally:
            cur.close()
    finally:
        conn.close()


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Verify RAW.H3_HEXBINS Snowflake load against local Parquet.")
    ap.add_argument("--path", default=DEFAULT_PATH, help=f"local H3 Parquet folder (default {DEFAULT_PATH})")
    ap.add_argument("--table", default=DEFAULT_TABLE, help=f"Snowflake table (default {DEFAULT_TABLE})")
    ap.add_argument("--dry-run", action="store_true", help="check local Parquet without connecting to Snowflake")
    return ap


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    load_dotenv_if_present()

    try:
        stats = inspect_local_parquet(args.path)
        print("H3 LOCAL PARQUET READY CHECK (Contract 9.4)")
        print("-" * 58)
        print(f"parquet path    : {args.path} ({stats['files']} file(s))")
        print(f"parquet rows    : {stats['parquet_rows']:,}")
        print(f"total pings     : {stats['total_pings']:,}")
        print(f"weekday pings   : {stats['weekday_pings']:,}")
        print(f"weekend pings   : {stats['weekend_pings']:,}")
        print(f"sample hexes    : {', '.join(stats['sample_hexes'])}")
        print("-" * 58)

        missing_env = [v for v in REQUIRED_SF_VARS if not os.getenv(v)]
        if args.dry_run or missing_env:
            if not args.dry_run and missing_env:
                # TODO(contract): run Member 1's load_raw_data.py once Snowflake .env credentials are shared
                print(f"[SKIP] Snowflake check skipped - missing env vars: {', '.join(missing_env)}")
                print("Run after setting .env:")
                print(f"  python -m src.ingestion.load_raw_data --table H3_HEXBINS --path {args.path}")
                print(f"  python -m src.spatial.verify_h3_load --path {args.path}")
                return 0
            print("[PASS] Local Parquet matches Contract 9.4 (--dry-run).")
            return 0

        sf_rows, sf_pings = fetch_snowflake_counts(args.table)
        rows_ok = sf_rows == stats["parquet_rows"]
        pings_ok = sf_pings == stats["total_pings"]
        print(f"Snowflake {args.table} rows  : {sf_rows:,}  (expected {stats['parquet_rows']:,})")
        print(f"Snowflake {args.table} pings : {sf_pings:,}  (expected {stats['total_pings']:,})")
        print("[PASS] row count matches Parquet" if rows_ok else "[FAIL] row count mismatch")
        print("[PASS] summed ping_count matches Parquet" if pings_ok else "[FAIL] ping_count mismatch")
        return 0 if (rows_ok and pings_ok) else 1
    except Exception as exc:  # noqa: BLE001
        LOG.error("H3 load verification failed: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())