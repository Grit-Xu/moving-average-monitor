"""指标计算层：由单标的收盘价序列算出观测所需的全部指标。

输入：datasource.fetch_close_series 返回的 DataFrame（datetime 索引 + 'close' 列）。
输出：一个 dict，含现价/20日均线/涨跌幅/偏离率/状态转变时间/区间涨幅 等。

定义（与需求对齐）：
  涨跌幅      = 最新收盘 / 上一交易日收盘 - 1
  MA20        = 收盘价 20 日简单移动平均
  偏离率      = (最新收盘 - MA20) / MA20
  状态转变时间 = 最近一次 (收盘 > MA20) 状态翻转的日期（上穿或下穿）
  区间涨幅    = 最新收盘 / 穿越当日收盘 - 1
  量比        = 偏离率最近 5 日平均值（滚动窗口）
"""

from __future__ import annotations

import datetime as dt

import pandas as pd

MA_WINDOW = 20


def compute_metrics(df: pd.DataFrame, ma_window: int = MA_WINDOW) -> dict:
    """由收盘价序列计算指标。数据不足时返回 {'ok': False, 'reason': ...}。"""
    close = df["close"].dropna()
    if len(close) < ma_window + 2:
        return {"ok": False, "reason": f"数据不足（需≥{ma_window + 2}条，实得{len(close)}）"}

    ma = close.rolling(ma_window).mean()
    latest_close = float(close.iloc[-1])
    prev_close = float(close.iloc[-2])
    latest_date = close.index[-1]
    ma20 = float(ma.iloc[-1])

    chg_pct = latest_close / prev_close - 1.0 if prev_close else None
    deviation = latest_close / ma20 - 1.0 if ma20 else None

    # 量比 = 偏离率最近 5 日平均值（滚动窗口）
    dev_series = (close / ma - 1.0).dropna()
    vol_ratio = None
    if len(dev_series) >= 5:
        vol_ratio = float(dev_series.iloc[-5:].mean())

    # 仅在 MA 已成形的区段判断"在均线上方/下方"，找最近一次状态翻转
    valid = ma.dropna()
    above = (close.loc[valid.index] > valid)  # bool Series，按日期升序
    cross_date = None
    flips = above.ne(above.shift())          # 与前一日状态不同 = 翻转点
    flips.iloc[0] = False                    # 首个有效点不算翻转
    flip_dates = flips[flips].index
    if len(flip_dates) > 0:
        cross_date = flip_dates[-1]
        anchor_close = float(close.loc[cross_date])
    else:
        # 整个有效区间内从未翻转：以最早有效日为锚（区间涨幅受回看窗口下限约束）
        cross_date = valid.index[0]
        anchor_close = float(close.loc[cross_date])

    interval_ret = latest_close / anchor_close - 1.0 if anchor_close else None

    # 穿越方向：up=上穿(由下向上) → YES红，down=下穿(由上向下) → NO绿
    _cross_dir = None
    if len(flip_dates) > 0:
        cross_idx = valid.index.get_loc(cross_date)
        if cross_idx > 0:
            prev_above = above.loc[valid.index[cross_idx - 1]]
            curr_above = above.loc[cross_date]
            if not prev_above and curr_above:
                _cross_dir = 'up'
            elif prev_above and not curr_above:
                _cross_dir = 'down'
    # 整个区间从未翻转 → 无穿越动作，标为 '-'
    if _cross_dir is None:
        _cross_dir = '-'

    return {
        "ok": True,
        "close": latest_close,
        "ma20": ma20,
        "chg_pct": chg_pct,
        "deviation": deviation,
        "vol_ratio": vol_ratio,
        "cross_date": _to_date(cross_date),
        "interval_ret": interval_ret,
        "above": bool(above.iloc[-1]),
        "latest_date": _to_date(latest_date),
        # 当日刚发生穿越 → 结果页该行黄色高亮
        "fresh_cross": _to_date(cross_date) == _to_date(latest_date),
        # 穿越方向：up=上穿(由下向上) → YES红，down=下穿(由上向下) → NO绿
        "cross_direction": _cross_dir,
    }


def _to_date(ts) -> dt.date | None:
    if ts is None:
        return None
    if isinstance(ts, dt.date) and not isinstance(ts, dt.datetime):
        return ts
    return pd.Timestamp(ts).date()


def rank_by_deviation(rows: list[dict]) -> list[dict]:
    """组内按偏离率从高到低（带正负，非绝对值）排名，写入 1-based 'rank'。

    取数失败/数据不足的标的（deviation 为 None）排在最后，不参与名次跳号。
    """
    def key(r):
        d = r.get("deviation")
        return (0, -d) if d is not None else (1, 0)  # 有值的在前，按偏离率降序

    ordered = sorted(rows, key=key)
    rank = 0
    for r in ordered:
        if r.get("deviation") is not None:
            rank += 1
            r["rank"] = rank
        else:
            r["rank"] = None
    return ordered
