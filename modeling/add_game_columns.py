"""
Adds game_date (DATE) and game_type (TEXT: R regular, S spring, D/F/L/W postseason) to the games
table and backfills them from the MLB API data cached in cache/meta.pkl.

DRY RUN by default. With --apply it runs ALTER TABLE ... ADD COLUMN IF NOT EXISTS and the backfill
in one transaction. Existing columns/rows are not modified apart from filling the two new columns.
Must be applied BEFORE deploying the updated src/function.py (its INSERT writes these columns).
"""
import os, sys
import pandas as pd, psycopg2
from fetch_external import fetch_meta

T = os.environ["MLB_DB_TABLE_NAME"]
conn = psycopg2.connect(os.environ["PSQL_CONNECTION_STRING"]); cur = conn.cursor()
cur.execute(f"select game_id from {T}")
ids = [r[0] for r in cur.fetchall()]
meta = fetch_meta(set(ids)).set_index("game_id")
rows = [(meta.at[g, "date"], meta.at[g, "gtype"], int(g)) for g in ids if g in meta.index]
print(f"{len(ids)} games in table, {len(rows)} with date/type available")
print(pd.Series([r[1] for r in rows]).value_counts().to_dict())
if "--apply" not in sys.argv:
    print("DRY RUN - nothing changed. Re-run with --apply."); sys.exit()
try:
    cur.execute(f"alter table {T} add column if not exists game_date date, add column if not exists game_type text")
    cur.executemany(f"update {T} set game_date = %s, game_type = %s where game_id = %s", rows)
    conn.commit(); print("done:", len(rows), "rows updated")
except Exception:
    conn.rollback(); raise
finally:
    conn.close()
