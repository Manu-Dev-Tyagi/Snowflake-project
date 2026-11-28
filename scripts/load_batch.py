"""Upload a directory of NDJSON files to the Bronze stage and COPY them into Bronze tables.

    python scripts/load_batch.py --dir data/batch_1

File name prefix decides the target: customers*.jsonl -> RAW_CUSTOMERS, orders*.jsonl -> RAW_ORDERS, ...
Safe to re-run: PUT skips existing files (OVERWRITE=FALSE) and COPY INTO skips already-loaded files.
"""
import argparse
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from sf import connect  # noqa: E402

ENTITIES = ["customers", "products", "orders", "events"]
ROOT = Path(__file__).resolve().parent.parent


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dir", required=True)
    args = ap.parse_args()
    src = Path(args.dir).resolve()

    conn = connect()
    cur = conn.cursor()
    cur.execute("USE ROLE MEDALLION_ENGINEER")
    cur.execute("USE WAREHOUSE MEDALLION_WH")
    cur.execute("USE DATABASE MEDALLION_DB")

    total = 0
    for entity in ENTITIES:
        files = sorted(src.glob(f"{entity}*.jsonl"))
        for f in files:
            cur.execute(f"PUT 'file://{f.as_posix()}' @BRONZE.RAW_STAGE/{entity}/ "
                        "AUTO_COMPRESS=TRUE OVERWRITE=FALSE")
            print(f"uploaded {f.name}: {cur.fetchone()[6]}")
            total += 1
    if not total:
        sys.exit(f"No *.jsonl files found in {src}")

    copy_sql = (ROOT / "sql" / "utils" / "copy_into_bronze.sql").read_text(encoding="utf-8")
    for c in conn.execute_stream(io.StringIO(copy_sql), remove_comments=True):
        if c.query and c.query.lstrip().upper().startswith("COPY"):
            table = c.query.split()[2]
            rows = [r for r in c.fetchall() if len(r) > 3]  # a no-op COPY returns a 1-column message row
            loaded = sum(r[3] for r in rows if isinstance(r[3], int))
            print(f"COPY {table}: {len(rows)} new file(s), {loaded} rows loaded")
    conn.close()
    print("\nBronze load done. Silver runs on the 5-minute task schedule, or run: make process")


if __name__ == "__main__":
    main()
