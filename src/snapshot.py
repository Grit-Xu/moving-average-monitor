"""快照持久化层：把每日"计算结果"（非底层行情）存到本地 SQLite。

这是本工具【唯一】落盘的数据——几十行/天，极小。它支撑两件事：
  1. 历史回看：结果页可按日期查询任意一天的两张表。
  2. 排序变化：写入当日前，先取"上一个有数据的日期"的名次，算出每个标的的名次变动。

排序变化定义：rank_change = 上一日名次 - 当日名次（正数=名次上升/更靠前）。
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager

_DB_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "snapshots.db"
)

_COLUMNS = [
    "run_date", "group_key", "group_title", "code", "name", "data_date",
    "close", "ma20", "chg_pct", "deviation", "vol_ratio",
    "cross_date", "interval_ret", "rank", "rank_change", "fresh", "cross_direction", "error",
]


def _connect() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(_DB_PATH), exist_ok=True)
    conn = sqlite3.connect(_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS snapshots (
            run_date     TEXT NOT NULL,
            group_key    TEXT NOT NULL,
            group_title  TEXT,
            code         TEXT NOT NULL,
            name         TEXT,
            data_date    TEXT,
            close        REAL,
            ma20         REAL,
            chg_pct      REAL,
            deviation    REAL,
            cross_date   TEXT,
            interval_ret REAL,
            vol_ratio   REAL,
            rank         INTEGER,
            rank_change  INTEGER,
            fresh        INTEGER,
            cross_direction TEXT,
            error        TEXT,
            PRIMARY KEY (run_date, group_key, code)
        )
        """
    )
    # 轻量迁移：旧库若无新列则补上
    cols = [r[1] for r in conn.execute("PRAGMA table_info(snapshots)").fetchall()]
    if "data_date" not in cols:
        conn.execute("ALTER TABLE snapshots ADD COLUMN data_date TEXT")
    if "cross_direction" not in cols:
        conn.execute("ALTER TABLE snapshots ADD COLUMN cross_direction TEXT")
    if "vol_ratio" not in cols:
        conn.execute("ALTER TABLE snapshots ADD COLUMN vol_ratio REAL")
    # 兼容旧数据库：如果已有 amount 列，将其删除（不再使用）
    if "amount" in cols:
        # SQLite 不支持 DROP COLUMN（除非编译时启用），故忽略此列即可
        pass

    # 创建 ai_analyses 表（AI 分析结果缓存）
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS ai_analyses (
            run_date    TEXT PRIMARY KEY,
            analysis    TEXT NOT NULL,
            created_at  TEXT NOT NULL
        )
        """
    )
    return conn


@contextmanager
def _db():
    """连接 + 提交 + 显式关闭。注意：sqlite3 的 `with conn` 只管事务不关连接，
    Windows 上不关会锁文件、长跑会泄漏连接，故统一用本管理器。"""
    conn = _connect()
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def latest_date() -> str | None:
    with _db() as conn:
        row = conn.execute("SELECT MAX(run_date) AS d FROM snapshots").fetchone()
        return row["d"] if row and row["d"] else None


def list_dates() -> list[str]:
    """所有有数据的日期，降序。"""
    with _db() as conn:
        rows = conn.execute(
            "SELECT DISTINCT run_date FROM snapshots ORDER BY run_date DESC"
        ).fetchall()
        return [r["run_date"] for r in rows]


def _prev_date(conn: sqlite3.Connection, run_date: str) -> str | None:
    row = conn.execute(
        "SELECT MAX(run_date) AS d FROM snapshots WHERE run_date < ?", (run_date,)
    ).fetchone()
    return row["d"] if row and row["d"] else None


def prev_date(run_date: str) -> str | None:
    """最近一个严格早于 run_date 的快照交易日（无则 None）。按交易日定位，不受周末/假日影响。"""
    with _db() as conn:
        return _prev_date(conn, run_date)


def save_snapshot(run_date: str, rows: list[dict]) -> None:
    """保存当日全部标的结果（覆盖式：同日重跑会先清空当日再写）。

    rows 每项需含：group_key, group_title, code, name, 以及 compute 的指标字段
    （close/ma20/chg_pct/deviation/cross_date/interval_ret/rank/fresh），失败项可带 error。
    rank_change 在此处根据上一快照日自动算出。
    """
    with _db() as conn:
        prev = _prev_date(conn, run_date)
        prev_rank: dict[tuple[str, str], int] = {}
        if prev:
            for r in conn.execute(
                "SELECT group_key, code, rank FROM snapshots WHERE run_date = ?", (prev,)
            ).fetchall():
                if r["rank"] is not None:
                    prev_rank[(r["group_key"], r["code"])] = r["rank"]

        conn.execute("DELETE FROM snapshots WHERE run_date = ?", (run_date,))
        for r in rows:
            cur_rank = r.get("rank")
            pr = prev_rank.get((r.get("group_key"), r.get("code")))
            rank_change = (pr - cur_rank) if (pr is not None and cur_rank is not None) else None
            cross = r.get("cross_date")
            # data_date 来源兼容：新算的行带 latest_date(date对象)；从库里合并回来的行已是 data_date(字符串)
            ddate = r.get("latest_date")
            if ddate is None:
                ddate = r.get("data_date")
            # fresh 同理：新算的行是 fresh_cross(bool)，从库合并回来的行是 fresh(0/1)
            fresh_val = r.get("fresh_cross", r.get("fresh"))
            record = {
                "run_date": run_date,
                "group_key": r.get("group_key"),
                "group_title": r.get("group_title"),
                "code": r.get("code"),
                "name": r.get("name"),
                "data_date": ddate.isoformat() if hasattr(ddate, "isoformat") else ddate,
                "close": r.get("close"),
                "ma20": r.get("ma20"),
                "chg_pct": r.get("chg_pct"),
                "deviation": r.get("deviation"),
                "vol_ratio": r.get("vol_ratio"),
                "cross_date": cross.isoformat() if hasattr(cross, "isoformat") else cross,
                "interval_ret": r.get("interval_ret"),
                "rank": cur_rank,
                "rank_change": rank_change,
                "fresh": 1 if fresh_val else 0,
                "cross_direction": r.get("cross_direction"),
                "error": r.get("error"),
            }
            conn.execute(
                f"INSERT INTO snapshots ({','.join(_COLUMNS)}) "
                f"VALUES ({','.join(':' + c for c in _COLUMNS)})",
                record,
            )


def load_snapshot(run_date: str) -> list[dict]:
    """读取某日全部行，按 group_key、名次（失败项 NULL 排末尾）排序。"""
    with _db() as conn:
        rows = conn.execute(
            "SELECT * FROM snapshots WHERE run_date = ? "
            "ORDER BY group_key, (rank IS NULL), rank",
            (run_date,),
        ).fetchall()
        return [dict(r) for r in rows]


# ── AI 分析结果缓存 ──────────────────────────────────────────────────────────

def save_ai_analysis(run_date: str, analysis: str) -> None:
    """保存某日的 AI 分析结果（覆盖式）。"""
    with _db() as conn:
        conn.execute(
            """
            INSERT INTO ai_analyses (run_date, analysis, created_at)
            VALUES (?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(run_date) DO UPDATE SET
                analysis = excluded.analysis,
                created_at = CURRENT_TIMESTAMP
            """,
            (run_date, analysis),
        )


def load_ai_analysis(run_date: str) -> str | None:
    """读取某日的 AI 分析结果，无则返回 None。"""
    with _db() as conn:
        row = conn.execute(
            "SELECT analysis FROM ai_analyses WHERE run_date = ?", (run_date,)
        ).fetchone()
        return row["analysis"] if row else None


def series_for_code(code: str, end_date: str, n: int = 60) -> list[dict]:
    """取某标的在 end_date（含）之前最近 n 个交易日的收盘价 / MA / 偏离率序列。

    返回升序列表，每项：{date, name, close, ma, deviation, cross?}
    cross 仅在有穿越时存在：'up'=当日上穿 MA，'down'=当日下穿 MA
    （穿越判定基于相邻两点 close 与 ma 的相对位置变化）。
    """
    with _db() as conn:
        rows = conn.execute(
            "SELECT run_date, name, close, ma20, deviation FROM snapshots "
            "WHERE code = ? AND run_date <= ? AND close IS NOT NULL "
            "ORDER BY run_date DESC LIMIT ?",
            (code, end_date, n),
        ).fetchall()
    pts = [
        {
            "date": r["run_date"],
            "name": r["name"],
            "close": r["close"],
            "ma": r["ma20"],
            "deviation": r["deviation"],
        }
        for r in reversed(rows)  # 转升序，旧→新
    ]
    for i in range(1, len(pts)):
        p, c = pts[i - 1], pts[i]
        if None in (p["close"], p["ma"], c["close"], c["ma"]):
            continue
        if p["close"] <= p["ma"] and c["close"] > c["ma"]:
            c["cross"] = "up"
        elif p["close"] >= p["ma"] and c["close"] < c["ma"]:
            c["cross"] = "down"
    return pts


def deviation_hist(run_date: str, bins: int = 15) -> dict:
    """取某日全部标的的偏离率（现价相对 MA）分布，等宽分箱统计。

    返回 {labels:[各箱中心百分比文本], counts:[各箱标的数], mean, count, lo, hi}。
    偏离率以小数存储（0.02 = 2%），labels 显示为 +2.0% 形式。
    """
    with _db() as conn:
        rows = conn.execute(
            "SELECT deviation FROM snapshots WHERE run_date = ? AND deviation IS NOT NULL",
            (run_date,),
        ).fetchall()
    vals = [r["deviation"] for r in rows]
    if not vals:
        return {"labels": [], "counts": [], "mean": None, "count": 0, "lo": None, "hi": None}
    lo, hi = min(vals), max(vals)
    # 退化保护：全相同值时给个最小区间，避免除零
    if hi - lo < 1e-9:
        lo, hi = lo - 0.01, hi + 0.01
    width = (hi - lo) / bins
    edges = [lo + i * width for i in range(bins + 1)]
    counts = [0] * bins
    for v in vals:
        idx = int((v - lo) / width)
        if idx >= bins:
            idx = bins - 1
        if idx < 0:
            idx = 0
        counts[idx] += 1
    labels = []
    for i in range(bins):
        mid = (edges[i] + edges[i + 1]) / 2
        labels.append(f"{mid * 100:+.1f}%")
    mean = sum(vals) / len(vals)
    return {
        "labels": labels,
        "counts": counts,
        "mean": round(mean, 6),
        "count": len(vals),
        "lo": lo,
        "hi": hi,
    }
