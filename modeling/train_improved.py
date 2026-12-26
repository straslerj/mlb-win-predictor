"""
Walk-forward evaluation + training of the team-strength / lineup model.

All feature logic lives in src/mlb_state.py (shared with the nightly job and the front end),
so training and serving cannot drift apart. Features are point-in-time: a game only sees
games played before it.

Reads the games table read-only. Writes model_objects/model_v2.json (model + rating state).
Does NOT touch current_models.pkl and does NOT upload to S3 (see export_models.py).
Usage: PSQL_CONNECTION_STRING=... MLB_DB_TABLE_NAME=games python train_improved.py
"""
import os, sys, datetime, warnings
import numpy as np, pandas as pd, psycopg2
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, log_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
import mlb_state as ms
from fetch_external import fetch_meta, fetch_boxscores

warnings.filterwarnings("ignore")


def load():
    conn = psycopg2.connect(os.environ["PSQL_CONNECTION_STRING"]); conn.set_session(readonly=True)
    df = pd.read_sql(f"select * from {os.environ['MLB_DB_TABLE_NAME']}", conn); conn.close()
    df = df.merge(fetch_meta(set(df.game_id)), on="game_id")
    df["date"] = pd.to_datetime(df.date)
    df["y"] = np.where(df.winning_team.isna(), np.nan, (df.winning_team == df.home_team_id).astype(float))
    return df.sort_values(["date", "game_id"]).reset_index(drop=True)


def build(df, box):
    """Sequentially builds features for every labeled game, returns (feature frame, final State)."""
    state, rows = ms.State(), []
    for r in df[df.y.notna()].to_dict("records"):
        b = box.get(r["game_id"])
        f = state.game_features(r["home_team_id"], r["away_team_id"], r["date"].year,
                                b["home"]["order"] if b else [], b["away"]["order"] if b else [], r)
        f["y"] = r["y"]
        rows.append(f)
        state.apply_result(r["game_id"], r["home_team_id"], r["away_team_id"], r["date"].year, r["y"], b)
    return pd.DataFrame(rows), state


def make_model():
    return make_pipeline(SimpleImputer(), StandardScaler(), LogisticRegression(C=0.1))


if __name__ == "__main__":
    raw = load()
    box = fetch_boxscores(set(raw.game_id))
    lab, state = build(raw, box)
    FEATURES = ms.FEATURES
    n = len(lab)
    folds = [(int(n * a), int(n * b)) for a, b in [(.4, .55), (.55, .7), (.7, .85), (.85, 1.)]]
    ys, ps = [], []
    for s, e in folds:
        m = make_model().fit(lab[FEATURES].iloc[:s], lab.y[:s])
        ps += list(m.predict_proba(lab[FEATURES].iloc[s:e])[:, 1]); ys += list(lab.y[s:e])
    ys, ps = np.array(ys), np.array(ps)
    acc, auc, ll = accuracy_score(ys, ps > .5), roc_auc_score(ys, ps), log_loss(ys, ps)
    print(f"Walk-forward over {len(ys)} games: acc {acc:.4f} auc {auc:.4f} logloss {ll:.4f} (always-home acc {ys.mean():.4f})")

    fitted = make_model().fit(lab[FEATURES], lab.y)
    meta = {"date_created": datetime.datetime.now().strftime("%Y-%m-%d"), "model_type": "Logistic regression",
            "features": FEATURES, "walk_forward_accuracy": acc, "walk_forward_auc": auc,
            "walk_forward_logloss": ll, "always_home_accuracy": float(ys.mean()),
            "training_set_size": n, "trained_through": str(raw[raw.y.notna()].date.max().date())}
    model = ms.LinearModel.from_sklearn(fitted, FEATURES, meta)
    # sanity: numpy model must agree with sklearn
    chk = np.array([model.home_win_prob(dict(zip(FEATURES, x))) for x in lab[FEATURES].iloc[-300:].values])
    assert np.allclose(chk, fitted.predict_proba(lab[FEATURES].iloc[-300:])[:, 1], atol=1e-9), "numpy/sklearn mismatch"
    os.makedirs("model_objects", exist_ok=True)
    with open("model_objects/model_v2.json", "w") as f:
        f.write(ms.dumps(model, state))
    print("wrote model_objects/model_v2.json  (", len(state.players), "players,", len(state.elo), "teams )")
