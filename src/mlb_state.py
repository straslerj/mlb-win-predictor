"""
Shared model logic: rating state, point-in-time features, and a numpy-only linear model.

Used by (keep the copies identical):
  - modeling/train_improved.py   (builds the state + model from history)
  - src/function.py              (nightly: advances the state with finished games)
  - mlb-win-predictor-front-end/app.py  (predicts today's games)

Only depends on numpy/requests, so the serving side does not need scikit-learn.
"""
import json
import math
from collections import defaultdict

import numpy as np

API = "https://statsapi.mlb.com/api/v1"
ELO_K, ELO_HFA, ELO_REG, PLAYER_DECAY = 16, 24, 0.75, 0.7
LG_OBP, LG_SLG, PLAYER_K, SHRINK_IP, HIST_GAMES = 0.315, 0.410, 150, 40, 30
FEATURES = ["elo_diff", "era_s", "whip_s", "kbb_s", "lineup_diff", "gap_diff"]


# --------------------------------------------------------------------------- state
class State:
    """Elo per team, cumulative hitting totals per player, recent batters per team."""

    def __init__(self):
        self.elo = {}  # team_id -> rating
        self.players = {}  # player_id -> [AB, H, 2B, 3B, HR, BB, HBP, SF]
        self.hist = {}  # team_id -> last N games of {player_id: PA}
        self.season = None
        self.processed = set()  # game_ids already applied

    # -- serialisation (JSON so nothing depends on pickle / library versions)
    def to_dict(self):
        return {
            "elo": self.elo, "players": self.players, "hist": self.hist,
            "season": self.season, "processed": sorted(self.processed),
        }

    @classmethod
    def from_dict(cls, d):
        s = cls()
        s.elo = {int(k): v for k, v in d["elo"].items()}
        s.players = {int(k): v for k, v in d["players"].items()}
        s.hist = {int(k): [{int(p): v for p, v in g.items()} for g in gs] for k, gs in d["hist"].items()}
        s.season = d["season"]
        s.processed = set(d["processed"])
        return s

    # -- internals
    def roll_season(self, year):
        """Regress ratings toward the mean when a new season starts."""
        if year == self.season:
            return
        if self.season is not None:
            for t in self.elo:
                self.elo[t] = 1500 + (self.elo[t] - 1500) * ELO_REG
            for p in self.players:
                self.players[p] = [x * PLAYER_DECAY for x in self.players[p]]
        self.season = year

    def player_score(self, pid):
        ab, h, d2, d3, hr, bb, hbp, sf = self.players.get(pid, [0] * 8)
        pa, tb = ab + bb + hbp + sf, h + d2 + 2 * d3 + 3 * hr
        obp = (h + bb + hbp + PLAYER_K * LG_OBP) / (pa + PLAYER_K)
        slg = (tb + PLAYER_K * LG_SLG) / (ab + PLAYER_K)
        return 1.8 * obp + slg

    def _lineup_and_gap(self, team, order):
        if not order:
            return np.nan, np.nan
        lineup = float(np.mean([self.player_score(p) for p in order]))
        cnt = defaultdict(float)
        for g in self.hist.get(team, []):
            for p, v in g.items():
                cnt[p] += v
        reg = sorted(cnt, key=cnt.get, reverse=True)[:9]
        gap = lineup - float(np.mean([self.player_score(p) for p in reg])) if len(reg) == 9 else np.nan
        return lineup, gap

    # -- public API
    def game_features(self, home_id, away_id, year, home_order, away_order, row):
        """Features for one game. `row` is the games-table row (dict-like) with pitcher stats.
        Orders are lists of player ids (empty/None if the lineup is not posted yet)."""
        self.roll_season(year)
        hl, hg = self._lineup_and_gap(home_id, home_order)
        al, ag = self._lineup_and_gap(away_id, away_order)
        f = {
            "elo_diff": self.elo.get(home_id, 1500) - self.elo.get(away_id, 1500),
            "lineup_diff": hl - al,
            "gap_diff": hg - ag,
        }
        for name, col, prior in [("era_s", "era", 4.2), ("whip_s", "whip", 1.3), ("kbb_s", "k_bb_diff", 0.12)]:
            f[name] = _shrunk(row, "away", col, prior) - _shrunk(row, "home", col, prior)
        return f

    def apply_result(self, game_id, home_id, away_id, year, home_won, box):
        """Advance the state with a finished game. `box` is the output of extract_box()."""
        if game_id in self.processed:
            return
        self.roll_season(year)
        eh, ea = self.elo.get(home_id, 1500), self.elo.get(away_id, 1500)
        p = 1 / (1 + 10 ** (-(eh - ea + ELO_HFA) / 400))
        m = ELO_K * (float(home_won) - p)
        self.elo[home_id], self.elo[away_id] = eh + m, ea - m
        if box:
            for side, t in (("home", home_id), ("away", away_id)):
                g = {}
                for row in box[side]["bat"]:
                    pid = row[0]
                    cur = self.players.get(pid, [0] * 8)
                    self.players[pid] = [a + b for a, b in zip(cur, row[1:9])]
                    g[pid] = row[1] + row[6] + row[7] + row[8]  # AB + BB + HBP + SF
                self.hist.setdefault(t, []).append(g)
                self.hist[t] = self.hist[t][-HIST_GAMES:]
        self.processed.add(game_id)


def _shrunk(row, side, col, prior):
    ip = row.get(f"{side}_pitcher_innings_pitched")
    val = row.get(f"{side}_pitcher_{col}")
    ip = 0.0 if ip is None or (isinstance(ip, float) and math.isnan(ip)) else float(ip)
    val = prior if val is None or (isinstance(val, float) and math.isnan(val)) else float(val)
    return (val * ip + prior * SHRINK_IP) / (ip + SHRINK_IP)


# --------------------------------------------------------------------------- MLB API
def extract_box(b):
    """Reduce a raw boxscore JSON to the fields the model uses."""
    r = {}
    for side in ("home", "away"):
        t = b["teams"][side]
        pl = t["players"]
        bat = []
        for pid in t.get("batters", []):
            s = pl.get("ID%d" % pid, {}).get("stats", {}).get("batting", {})
            if s:
                bat.append([pid] + [s.get(k, 0) for k in
                                    ("atBats", "hits", "doubles", "triples", "homeRuns", "baseOnBalls",
                                     "hitByPitch", "sacFlies", "strikeOuts", "runs")])
        r[side] = {"order": t.get("battingOrder", [])[:9], "bat": bat}
    return r


def fetch_box(session, game_id):
    """Boxscore for a game (works for upcoming games too: `order` is empty until the lineup posts)."""
    return extract_box(session.get(f"{API}/game/{game_id}/boxscore", timeout=30).json())


# --------------------------------------------------------------------------- model
class LinearModel:
    """Standardised logistic regression stored as plain numbers."""

    def __init__(self, d):
        self.features, self.impute, self.mean = d["features"], np.array(d["impute"]), np.array(d["mean"])
        self.scale, self.coef, self.intercept = np.array(d["scale"]), np.array(d["coef"]), d["intercept"]
        self.meta = d.get("meta", {})

    @classmethod
    def from_sklearn(cls, pipeline, features, meta):
        imp, sc, lr = pipeline.steps[0][1], pipeline.steps[1][1], pipeline.steps[2][1]
        return cls({"features": features, "impute": imp.statistics_.tolist(), "mean": sc.mean_.tolist(),
                    "scale": sc.scale_.tolist(), "coef": lr.coef_[0].tolist(),
                    "intercept": float(lr.intercept_[0]), "meta": meta})

    def to_dict(self):
        return {"features": self.features, "impute": self.impute.tolist(), "mean": self.mean.tolist(),
                "scale": self.scale.tolist(), "coef": self.coef.tolist(), "intercept": self.intercept,
                "meta": self.meta}

    def home_win_prob(self, f):
        x = np.array([f[k] for k in self.features], dtype=float)
        x = np.where(np.isnan(x), self.impute, x)  # missing lineup etc. -> training mean
        z = float(((x - self.mean) / self.scale) @ self.coef + self.intercept)
        return 1 / (1 + math.exp(-z))


def dumps(model, state):
    return json.dumps({"model": model.to_dict(), "state": state.to_dict()})


def loads(s):
    d = json.loads(s)
    return LinearModel(d["model"]), State.from_dict(d["state"])
