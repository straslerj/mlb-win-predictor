"""
Honest historical backfill of games.predicted_winner.

Every game is predicted by a model trained ONLY on earlier games (refit every REFIT games),
using the same point-in-time features as production, so the displayed accuracy is what the
approach would really have achieved. The first MIN_TRAIN games have no prior history and are left NULL.

Default is a DRY RUN: it saves a backup of the current values and the new predictions to
cache/ and prints accuracy. Nothing is written to the database unless you pass --apply,
which does the whole update in one transaction (all or nothing).

Usage: PSQL_CONNECTION_STRING=... MLB_DB_TABLE_NAME=games python backfill_predictions.py [--apply]
"""
import csv, datetime, os, sys, warnings
import numpy as np, pandas as pd, psycopg2
import train_improved as ti
import mlb_state as ms
from fetch_external import fetch_boxscores

warnings.filterwarnings("ignore")
MIN_TRAIN, REFIT = 600, 150
TABLE = os.environ["MLB_DB_TABLE_NAME"]

raw = ti.load()
box = fetch_boxscores(set(raw.game_id))
lab, _ = ti.build(raw, box)
ids = raw[raw.y.notna()].game_id.reset_index(drop=True)

pred = pd.Series(np.nan, index=lab.index)
for s in range(MIN_TRAIN, len(lab), REFIT):
    m = ti.make_model().fit(lab[ms.FEATURES].iloc[:s], lab.y[:s])
    e = min(s + REFIT, len(lab))
    pred.iloc[s:e] = (m.predict_proba(lab[ms.FEATURES].iloc[s:e])[:, 1] >= 0.5).astype(float)

res = pd.DataFrame({"game_id": ids, "new": pred, "y": lab.y})
res["gtype"] = raw[raw.y.notna()].gtype.reset_index(drop=True)
res.loc[res.gtype.isin(["S", "E"]), "new"] = np.nan  # spring training / exhibitions are not shown on the site
scored = res.dropna(subset=["new"])
print(f"Backtest predictions: {len(scored)} games ({len(res) - len(scored)} early games left NULL)")
print(f"Accuracy: {(scored.new == scored.y).mean():.4f}   always-home: {scored.y.mean():.4f}")
by_year = raw[raw.y.notna()].reset_index(drop=True).assign(ok=(res.new == res.y), has=res.new.notna())
print(by_year[by_year.has].groupby(by_year.date.dt.year).ok.agg(["mean", "size"]).round(4))

conn = psycopg2.connect(os.environ["PSQL_CONNECTION_STRING"])
cur = conn.cursor()
cur.execute(f"select game_id, predicted_winner from {TABLE}")
old = cur.fetchall()
stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
os.makedirs("cache", exist_ok=True)
bk = f"cache/predicted_winner_backup_{stamp}.csv"
with open(bk, "w", newline="") as f:
    w = csv.writer(f); w.writerow(["game_id", "predicted_winner"]); w.writerows(old)
print(f"Backed up {sum(1 for _, p in old if p is not None)} existing predictions ({len(old)} rows) to {bk}")
res.to_csv(f"cache/backfill_{stamp}.csv", index=False)

if "--apply" not in sys.argv:
    print("DRY RUN - database untouched. Re-run with --apply to write.")
    conn.close(); sys.exit()

try:
    cur.execute(f"update {TABLE} set predicted_winner = NULL where winning_team is not null")
    print("nulled", cur.rowcount, "resolved games")
    rows = [(int(p), int(g)) for g, p in zip(res.game_id, res.new) if p == p]
    cur.executemany(f"update {TABLE} set predicted_winner = %s where game_id = %s", rows)
    conn.commit()
    print("wrote", len(rows), "backtest predictions")
except Exception:
    conn.rollback(); raise
finally:
    conn.close()
