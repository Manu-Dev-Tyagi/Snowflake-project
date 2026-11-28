"""Run one or more .sql files, in order, on a single Snowflake session.

    python scripts/run_sql.py sql/00_setup.sql sql/01_bronze.sql ...

All files share one session, so session variables (e.g. SET me = ...) persist.
If a file with Snowflake Scripting ($$ ... $$) blocks fails to split, paste that file
into a Snowsight worksheet and "Run all" instead.
"""
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from sf import connect  # noqa: E402


def run_files(conn, files):
    for f in files:
        print(f"\n=== {f}")
        text = Path(f).read_text(encoding="utf-8")
        for cur in conn.execute_stream(io.StringIO(text), remove_comments=True):
            q = (cur.query or "").strip().splitlines()[0][:90] if cur.query else ""
            rows = cur.fetchmany(5) if cur.description else []
            print(f"  ok  {q}")
            for r in rows:
                print(f"      {r}")


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    conn = connect()
    try:
        run_files(conn, sys.argv[1:])
    finally:
        conn.close()


if __name__ == "__main__":
    main()
