"""
Pulls per-game dates/scores and boxscores from the public MLB Stats API for every
game_id in the games table. Cached in modeling/cache/ (incremental: only fetches what's missing).
"""
import os, json, datetime as dt
import pandas as pd, requests
from concurrent.futures import ThreadPoolExecutor

CACHE = os.path.join(os.path.dirname(__file__), "cache")
os.makedirs(CACHE, exist_ok=True)
API = "https://statsapi.mlb.com/api/v1"


def fetch_meta(ids):
    path = os.path.join(CACHE, "meta.pkl")
    have = pd.read_pickle(path) if os.path.exists(path) else pd.DataFrame(columns=["game_id"])
    if set(ids) <= set(have.game_id):
        return have
    rows, s = [], dt.date(2023, 3, 25)
    end = dt.date.today() + dt.timedelta(days=1)
    while s < end:
        e = min(s + dt.timedelta(days=30), end)
        j = requests.get(f"{API}/schedule", params=dict(sportId=1, startDate=s, endDate=e), timeout=60).json()
        for dd in j.get("dates", []):
            for g in dd["games"]:
                if g["gamePk"] in ids:
                    rows.append(dict(game_id=g["gamePk"], date=g["officialDate"], gtype=g["gameType"], venue=g["venue"]["id"],
                                     hs=g["teams"]["home"].get("score"), as_=g["teams"]["away"].get("score"),
                                     dh=g["doubleHeader"], gn=g["gameNumber"], st=g["status"]["detailedState"]))
        s = e + dt.timedelta(days=1)
    meta = pd.DataFrame(rows).drop_duplicates("game_id")
    meta.to_pickle(path)
    return meta


def _box(pk):
    for _ in range(3):
        try:
            b = requests.get(f"{API}/game/{pk}/boxscore", timeout=30).json()
            break
        except Exception:
            b = None
    if not b:
        return None
    r = {"id": pk}
    for side in ("home", "away"):
        t = b["teams"][side]; pl = t["players"]
        bat = []
        for pid in t.get("batters", []):
            s = pl.get("ID%d" % pid, {}).get("stats", {}).get("batting", {})
            if s:
                bat.append([pid] + [s.get(k, 0) for k in ("atBats", "hits", "doubles", "triples", "homeRuns", "baseOnBalls", "hitByPitch", "sacFlies", "strikeOuts", "runs")])
        pit = []
        for pid in t.get("pitchers", []):
            s = pl.get("ID%d" % pid, {}).get("stats", {}).get("pitching", {})
            pit.append([pid, s.get("inningsPitched", "0"), s.get("earnedRuns", 0), s.get("hits", 0), s.get("baseOnBalls", 0), s.get("strikeOuts", 0), s.get("numberOfPitches", 0), s.get("battersFaced", 0)])
        r[side] = {"order": t.get("battingOrder", [])[:9], "bat": bat, "pit": pit}
    return r


def fetch_boxscores(ids):
    path = os.path.join(CACHE, "boxscores.jsonl")
    have = set()
    if os.path.exists(path):
        have = {json.loads(l)["id"] for l in open(path)}
    todo = [i for i in sorted(ids) if i not in have]
    if todo:
        with ThreadPoolExecutor(12) as ex, open(path, "a") as f:
            for r in ex.map(_box, todo):
                if r:
                    f.write(json.dumps(r) + "\n")
    return {json.loads(l)["id"]: json.loads(l) for l in open(path)}
