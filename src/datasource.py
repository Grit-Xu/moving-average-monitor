"""数据源路由层：按品类把"标的描述符"分发到对应的取数函数。

设计要点
--------
- 把"用户看到的代码/名称"与"机器取数用的标识"解耦：调用方只提供 (source, fetch_id)。
  source 是路由键，fetch_id 是该源真正认的标识（见 config/watchlist.json）。
- 所有 fetcher 统一返回标准化 DataFrame：datetime 索引 + ['close', 'volume'] 两列，按日期升序。
  无成交量的品类 volume 全为 NaN。
- 行情数据【只在内存中】，用完即弃，不落盘（符合"不保存底层数据"的要求）。
- 统一处理：绕过系统代理(no_proxy) + 重试退避；单个标的失败由上层(pipeline)隔离，不在此吞掉异常。

已实测可用的数据源（2026-06 在本机验证）：
  em_index      A股/中证指数(多源接力)  新浪→腾讯→中证官方→东财(仅兜底)  fetch_id 形如 sh000016/sz399300/bj899050/csi932000/csiH30590
  global        全球指数(新浪为主)  index_global_hist_sina→em  fetch_id 中文简名，如 韩国KOSPI/台湾加权/日经225/德国DAX30/英国富时100（须在 _GLOBAL_SINA_NAME 登记新浪名）
  hk            港股指数(新浪为主)  stock_hk_index_daily_sina→em  fetch_id 如 HSI/HSCEI/HSTECH
  us            新浪美股日线      stock_us_daily             fetch_id 如 QQQ/SPY
  ths_industry  同花顺行业指数    stock_board_industry_index_ths  fetch_id 为板块名，如 半导体/电网设备/光伏设备
  ths_concept   同花顺概念指数    stock_board_concept_index_ths   fetch_id 为板块名，如 商业航天
  ths_direct    同花顺板块(直连)  d.10jqka.com.cn/v4/line/bk_{code}  fetch_id 为板块代码，如 883418(微盘股)
  foreign_metal 外盘现货金银      futures_foreign_hist       fetch_id XAU(伦敦金)/XAG(伦敦银)，USD 计价
  yf            雅虎财经(经本地代理)  yfinance  fetch_id 为雅虎代码，如 ^GSPC/^DJI/^IXIC/^GDAXI/GC=F；境外指数现有免费源取不到时用
"""

from __future__ import annotations

import os
import time
import random
import ssl
import contextlib
import datetime as dt
from collections import deque

import pandas as pd

# ------------------------------------------------------------------ 数据源健康日志
# 全局内存日志，最近 200 条；重启丢失，够用。
_MAX_LOG = 200
_fetch_log: deque = deque(maxlen=_MAX_LOG)


def get_health_log() -> list[dict]:
    """返回最近 _MAX_LOG 条 fetch 日志（新→旧）。"""
    return list(reversed(_fetch_log))


def get_health_summary() -> dict:
    """按 (source, sub_source) 汇总成功率、平均耗时、最近状态。"""
    from collections import defaultdict
    stats = defaultdict(lambda: {
        "total": 0, "ok": 0, "err": 0,
        "total_ms": 0.0, "last_ok": None, "last_err": None, "last_err_msg": "",
    })
    for entry in _fetch_log:
        key = (entry["source"], entry["sub"])
        s = stats[key]
        s["total"] += 1
        s["total_ms"] += entry["ms"]
        if entry["ok"]:
            s["ok"] += 1
            s["last_ok"] = entry["ts"]
        else:
            s["err"] += 1
            s["last_err"] = entry["ts"]
            s["last_err_msg"] = entry.get("error", "")
    # 计算成功率 + 平均耗时
    result = {}
    for key, s in stats.items():
        result[key] = {
            "total": s["total"],
            "ok": s["ok"],
            "err": s["err"],
            "rate": round(s["ok"] / s["total"] * 100, 1) if s["total"] else 0,
            "avg_ms": round(s["total_ms"] / s["total"], 1) if s["total"] else 0,
            "last_ok": s["last_ok"],
            "last_err": s["last_err"],
            "last_err_msg": s["last_err_msg"],
        }
    return result

# 数据站点均为公网，默认绕过系统代理（很多 Windows 机器的系统代理连不通数据站点，会 ProxyError）。
os.environ.setdefault("no_proxy", "*")
os.environ.setdefault("NO_PROXY", "*")

# 默认回看天数：需覆盖 MA20 预热 + 找到最近一次穿越 + 区间涨幅起点，给足约 1.5 年自然日。
DEFAULT_LOOKBACK_DAYS = 480


# ----------------------------------------------------------------------------- 工具
def _today() -> dt.date:
    return dt.date.today()


def _start_compact(lookback: int) -> str:
    return (_today() - dt.timedelta(days=lookback)).strftime("%Y%m%d")


def _end_compact() -> str:
    return _today().strftime("%Y%m%d")


def _retry(call, retries: int = 3, base: float = 1.5):
    """带线性退避的重试。返回非空结果；全部失败则抛出最后一个异常。

    东方财富接口偶发 RemoteDisconnect（连接级瞬断/限流）：少量重试能盖过偶发抖动；
    若源持续不可用则尽快失败（3×约 9s），避免一个标的拖垮整轮（由上层逐标的隔离）。
    结果可能是 DataFrame（检查空）或 requests.Response（无 len，直接返回，由调用方校验状态）。
    """
    last: Exception | None = None
    for attempt in range(retries):
        try:
            result = call()
            if result is None:
                last = ValueError("返回 None")
            elif hasattr(result, "__len__") and len(result) == 0:
                last = ValueError("返回空数据")
            else:
                return result
        except Exception as e:  # noqa: BLE001 —— 网络/解析异常统一重试
            last = e
        if attempt < retries - 1:  # 最后一次失败不再 sleep，直接抛（省掉无谓等待）
            time.sleep(base * (attempt + 1) + random.uniform(0, base))  # 抖动：错开重试波峰
    raise ConnectionError(f"取数失败（重试 {retries} 次）：{type(last).__name__}: {last}")


def _normalize(df: pd.DataFrame, date_col: str, close_col: str,
               vol_col: str | None = None) -> pd.DataFrame:
    """统一为 datetime 索引 + ['close','volume'] 升序 DataFrame。"""
    out = pd.DataFrame()
    out["date"] = pd.to_datetime(df[date_col])
    out["close"] = pd.to_numeric(df[close_col], errors="coerce")
    if vol_col and vol_col in df.columns:
        out["volume"] = pd.to_numeric(df[vol_col], errors="coerce")
    else:
        out["volume"] = pd.NA
    out = (
        out.dropna(subset=["close"])
        .sort_values("date")
        .drop_duplicates(subset="date")
        .set_index("date")
    )
    return out


def _pick(df: pd.DataFrame, candidates: list[str]) -> str:
    """从 df 列中按候选优先级挑第一个存在的列名。"""
    lower = {str(c).lower(): c for c in df.columns}
    for c in candidates:
        if c in df.columns:
            return c
        if c.lower() in lower:
            return lower[c.lower()]
    raise KeyError(f"列未找到，候选 {candidates}，实际 {list(df.columns)}")


# ----------------------------------------------------------------------------- fetchers
FRESH_MAX_DAYS = 12  # 最新 bar 距今超过此自然日数 → 视为陈旧/错源，切换下一个源


def _guard_fresh(df: pd.DataFrame) -> pd.DataFrame:
    """拒绝陈旧数据（如新浪对个别中证码返回多年前旧序列），让调用方切到下一个源。"""
    if df is None or df.empty:
        raise ValueError("空数据")
    gap = (dt.date.today() - df.index[-1].date()).days
    if gap > FRESH_MAX_DAYS:
        raise ValueError(f"数据陈旧（末 {df.index[-1].date()}，距今 {gap} 天）")
    return df


def _chain(*fns) -> pd.DataFrame:
    """依次尝试多个取数源，返回第一个"新鲜"的结果；全部失败则汇总报错。"""
    import time as _t
    errs = []
    for fn in fns:
        _src = getattr(fn, '__name__', 'unknown')
        _t0 = _t.time()
        try:
            df = _guard_fresh(fn())
            _ms = round((_t.time() - _t0) * 1000, 1)
            _log_source(_src, True, _ms)
            return df
        except Exception as e:  # noqa: BLE001
            _ms = round((_t.time() - _t0) * 1000, 1)
            _log_source(_src, False, _ms, str(e)[:80])
            errs.append(f"{type(e).__name__}:{str(e)[:26]}")
    raise ConnectionError("全部源失败 → " + " | ".join(errs))


def _norm_idx(d: pd.DataFrame) -> pd.DataFrame:
    """指数日线通用列归一（date/日期 + close/收盘/latest + 可选 volume/成交量）。"""
    has_vol = any(c in d.columns for c in ["volume", "成交量"])
    return _normalize(d, _pick(d, ["date", "日期"]), _pick(d, ["close", "收盘", "latest"]),
                      _pick(d, ["volume", "成交量"]) if has_vol else None)


def _bare(fetch_id: str) -> str:
    """剥掉交易所/源前缀，得到中证官方(csindex)用的裸代码：sh000922->000922, csiH30590->H30590。"""
    if fetch_id.startswith("csi"):
        return fetch_id[3:]
    if fetch_id[:2] in ("sh", "sz", "bj"):
        return fetch_id[2:]
    return fetch_id


def _fetch_csindex(bare: str, lookback: int) -> pd.DataFrame:
    """中证指数公司官方日线：中证系列(000xxx/9xxxxx/Hxxxxx)的权威源，非东财、不按 IP 限流。
    逐月抓取偏慢(约10s)，故仅用于新浪/腾讯取不到的中证码（如中证2000/机器人/房地产）。"""
    import akshare as ak
    d = _retry(lambda: ak.stock_zh_index_hist_csindex(
        symbol=bare, start_date=_start_compact(lookback), end_date=_end_compact()), retries=2)
    return _normalize(d, _pick(d, ["日期", "date"]), _pick(d, ["收盘", "close"])).tail(lookback)


def _fetch_tencent(symbol: str, lookback: int) -> pd.DataFrame:
    """腾讯指数日线：不限流、快，覆盖多数沪深指数（含新浪返回陈旧序列的中证红利/新能源/细分化工）。"""
    import akshare as ak
    d = _retry(lambda: ak.stock_zh_index_daily_tx(symbol=symbol), retries=2)
    return _normalize(d, _pick(d, ["date", "日期"]), _pick(d, ["close", "收盘"])).tail(lookback)


def _fetch_em_index(fetch_id: str, lookback: int) -> pd.DataFrame:
    """A股/中证指数。多源接力，东财(em)退居【最后兜底】（其按 IP 限流、可能拉黑）：
      - csi 码（中证2000/机器人/房地产，新浪/腾讯无）：中证官方为主 → 东财兜底。
      - 其余沪深码：新浪为主(快) → 腾讯 → 中证官方 → 东财。其中中证红利/新能源/细分化工
        新浪会返回多年前旧序列，经新鲜度校验自动跳到腾讯。
    """
    import akshare as ak
    s, e = _start_compact(lookback), _end_compact()
    bare = _bare(fetch_id)

    def em():
        return _norm_idx(_retry(lambda: ak.stock_zh_index_daily_em(symbol=fetch_id, start_date=s, end_date=e),
                                retries=3 if fetch_id.startswith("csi") else 1)).tail(lookback)

    def csi():
        return _fetch_csindex(bare, lookback)

    if fetch_id.startswith("csi"):
        return _chain(csi, em)

    def sina():
        return _norm_idx(_retry(lambda: ak.stock_zh_index_daily(symbol=fetch_id), retries=2)).tail(lookback)

    def tx():
        return _fetch_tencent(fetch_id, lookback)

    return _chain(sina, tx, csi, em)


# 海外指数：东财 fetch_id（中文简名）→ 新浪全球指数键（中文全名）。东财全球口已限流/拉黑，
# 新浪成为实际主源，故凡需经 global 源观测的海外指数都应在此登记其新浪名（仅这些可用）。
_GLOBAL_SINA_NAME = {
    "韩国KOSPI": "首尔综合指数",
    "台湾加权": "中国台湾加权指数",
    "日经225": "日经225指数",
    "德国DAX30": "德国DAX 30种股价指数",
    "英国富时100": "英国富时100指数",
}


def _fetch_global(fetch_id: str, lookback: int) -> pd.DataFrame:
    """海外指数：新浪全球指数为主，东财全球指数兜底（KS11/TWII/N225 已实测两源可用）。"""
    import akshare as ak

    def sina():
        nm = _GLOBAL_SINA_NAME.get(fetch_id)
        if not nm:
            raise ValueError(f"无新浪映射: {fetch_id}")
        return _norm_idx(_retry(lambda: ak.index_global_hist_sina(symbol=nm), retries=2)).tail(lookback)

    def em():
        d = _retry(lambda: ak.index_global_hist_em(symbol=fetch_id), retries=1)
        # 列：日期/代码/名称/今开/最新价/最高/最低/振幅；收盘取"最新价"，无成交量
        return _normalize(d, _pick(d, ["日期", "date"]), _pick(d, ["最新价", "收盘价", "close"])).tail(lookback)

    return _chain(sina, em)


def _fetch_hk_rt_today(fetch_id: str) -> pd.DataFrame | None:
    """新浪港股指数【实时口】，仅用于补当日一根 bar。

    日线历史口(klc2_kl.js)常延迟到次日早晨才追加当日收盘 bar，盘后当天取不到；
    实时口 hq.sinajs.cn 盘后即给出当日收盘价，用它补齐当天这一根。
    rt_hk{symbol} 字段：[6]现价(盘后=收盘) [12]成交量 [17]日期YYYY/MM/DD [18]时间。
    返回单行(datetime 索引 + close/volume)；任何异常/字段缺失/价为 0 → None（不影响历史结果）。
    """
    import requests

    url = f"https://hq.sinajs.cn/list=rt_hk{fetch_id}"

    def _get():
        return requests.get(url, headers={"Referer": "https://finance.sina.com.cn"}, timeout=10)

    r = _retry(lambda: _get(), retries=2)
    if getattr(r, "status_code", None) != 200 or '"' not in r.text:
        return None
    parts = r.text.split('"')[1].split(",")
    if len(parts) < 18 or not parts[17].strip() or not parts[6].strip():
        return None
    close = float(parts[6])
    if close <= 0:  # 停牌/无报价时现价为 0，不能当收盘
        return None
    try:
        vol = float(parts[12])
    except (ValueError, IndexError):
        vol = None
    row = pd.DataFrame({"close": [close], "volume": [vol if vol else pd.NA]},
                       index=pd.to_datetime([parts[17].strip()]))  # 2026/06/15
    row.index.name = "date"
    return row


def _fetch_hk(fetch_id: str, lookback: int) -> pd.DataFrame:
    """港股指数：新浪为主，东财兜底（HSI/HSCEI/HSTECH 两源都实测可用）。

    历史日线取到后，若其最新 bar 早于实时口给出的当日，用实时收盘价补一根当日 bar
    （日线历史口盘后当天往往尚未追加，见 _fetch_hk_rt_today）。
    """
    import akshare as ak

    def sina():
        return _norm_idx(_retry(lambda: ak.stock_hk_index_daily_sina(symbol=fetch_id), retries=2)).tail(lookback)

    def em():
        return _norm_idx(_retry(lambda: ak.stock_hk_index_daily_em(symbol=fetch_id), retries=1)).tail(lookback)

    df = _chain(sina, em)
    try:
        rt = _fetch_hk_rt_today(fetch_id)
        # 仅针对"当日"这一根：历史日线口当天要么缺、要么落一根未结算的临时 bar，
        # 一律用实时口的当日收盘覆盖（去掉历史里的同日行再拼）。过往日不动。
        if rt is not None and rt.index[-1].date() == _today():
            df = pd.concat([df[df.index.date < _today()], rt])
    except Exception:  # noqa: BLE001 —— 实时补 bar 失败不影响历史结果
        pass
    return df


def _fetch_us(fetch_id: str, lookback: int) -> pd.DataFrame:
    import akshare as ak
    d = _retry(lambda: ak.stock_us_daily(symbol=fetch_id))
    df = _normalize(d, _pick(d, ["date", "日期"]), _pick(d, ["close", "收盘"]),
                    _pick(d, ["volume", "成交量"]) if any(c in d.columns for c in ["volume", "成交量"]) else None)
    return df.tail(lookback)


def _append_ths_today(df: pd.DataFrame, code: str | None) -> pd.DataFrame:
    """用同花顺 today.js 的当日收盘补/覆盖 df 的当日这一根（历史口盘后当天往往尚未追加）。

    code 为同花顺板块代码（如 881121）；为空或取不到当日则原样返回。仅动"当日"这一根：
    去掉历史里的同日行再拼实时口的当日 bar，过往日不动。任何异常不影响历史结果。
    """
    if not code:
        return df
    try:
        rt = _fetch_ths_direct_today(code)
        if rt is not None and rt.index[-1].date() == _today():
            df = pd.concat([df[df.index.date < _today()], rt])
    except Exception:  # noqa: BLE001 —— 当日补 bar 失败不影响历史结果
        pass
    return df


def _fetch_ths_industry(fetch_id: str, lookback: int, code: str | None = None) -> pd.DataFrame:
    import akshare as ak
    d = _retry(lambda: ak.stock_board_industry_index_ths(
        symbol=fetch_id, start_date=_start_compact(lookback), end_date=_end_compact()))
    df = _normalize(d, _pick(d, ["日期", "date"]), _pick(d, ["收盘价", "close"]),
                    _pick(d, ["成交量", "volume"]) if any(c in d.columns for c in ["成交量", "volume"]) else None)
    return _append_ths_today(df, code)


def _fetch_ths_concept(fetch_id: str, lookback: int, code: str | None = None) -> pd.DataFrame:
    import akshare as ak
    d = _retry(lambda: ak.stock_board_concept_index_ths(
        symbol=fetch_id, start_date=_start_compact(lookback), end_date=_end_compact()))
    df = _normalize(d, _pick(d, ["日期", "date"]), _pick(d, ["收盘价", "close"]),
                    _pick(d, ["成交量", "volume"]) if any(c in d.columns for c in ["成交量", "volume"]) else None)
    return _append_ths_today(df, code)


def _fetch_foreign_metal(fetch_id: str, lookback: int) -> pd.DataFrame:
    import akshare as ak
    d = _retry(lambda: ak.futures_foreign_hist(symbol=fetch_id))
    df = _normalize(d, _pick(d, ["date", "日期"]), _pick(d, ["close", "收盘"]),
                    _pick(d, ["volume", "成交量"]) if any(c in d.columns for c in ["volume", "成交量"]) else None)
    return df.tail(lookback)


# --- 雅虎财经（境外指数兜底；雅虎在国内需经本地代理访问）---
# 与其余源相反：其余源直连(no_proxy=*)，雅虎须走代理。故由 yf_proxy_env() 临时切到"走代理"环境，
# 且 pipeline 把 yf 源单独排到一个阶段（与直连源不并发取数），避免全局环境互相污染。
# 用 yfinance 自管会话（它会正确处理 Yahoo 的 cookie/crumb；自带会话反而拿不到 crumb 会被限流 429）。
_YF_PROXY = os.environ.get("MA_YF_PROXY", "http://127.0.0.1:27890")  # 本地代理（可用环境变量覆盖）
_YF_ENV_KEYS = ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "no_proxy", "NO_PROXY")


@contextlib.contextmanager
def yf_proxy_env():
    """临时把进程环境切到"走本地代理"，供 yfinance 取数；退出后原样还原。
    设 HTTP(S)_PROXY、清除 no_proxy（=* 会让代理失效）、放宽本地 TLS 校验。
    注意：改的是全局环境，必须在【没有其他(直连)源并发取数】时使用（pipeline 已把 yf 单独成阶段）。"""
    saved = {k: os.environ.get(k) for k in _YF_ENV_KEYS}
    try:
        for k in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            os.environ[k] = _YF_PROXY
        os.environ.pop("no_proxy", None)
        os.environ.pop("NO_PROXY", None)
        ssl._create_default_https_context = ssl._create_unverified_context
        yield
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _fetch_yfinance(ticker: str, lookback: int) -> pd.DataFrame:
    """雅虎财经日线（经本地代理，yfinance 自管会话）。须在 yf_proxy_env() 环境内调用（pipeline 已保证）。
    ticker 为雅虎代码：^GSPC 标普500 / ^DJI 道指 / ^IXIC 纳指 / ^GDAXI 德国DAX / GC=F 黄金期货 等。"""
    import yfinance as yf
    start = (_today() - dt.timedelta(days=lookback)).strftime("%Y-%m-%d")
    end = (_today() + dt.timedelta(days=1)).strftime("%Y-%m-%d")

    def call():
        return yf.download(ticker, start=start, end=end, interval="1d",
                           auto_adjust=True, progress=False, multi_level_index=False)

    d = _retry(call, retries=2, base=2.0)  # 雅虎偶发限流，少量退避重试
    d = d.reset_index()
    dcol = _pick(d, ["Date", "Datetime", "date", "日期"])
    dts = pd.to_datetime(d[dcol])
    if getattr(dts.dt, "tz", None) is not None:
        dts = dts.dt.tz_localize(None)  # 去掉时区，统一为 naive 日期，便于与其余源对齐
    d[dcol] = dts
    vcol = _pick(d, ["Volume", "volume"]) if any(c in d.columns for c in ["Volume", "volume"]) else None
    return _normalize(d, dcol, _pick(d, ["Close", "close", "收盘"]), vcol).tail(lookback)


# --- 同花顺直连（akshare 未收录的板块代码，如 微盘股 883418）---
_THS_V_TOKEN: str | None = None


def _ths_v_token() -> str:
    """复用 akshare 的 ths.js 计算反爬 cookie v；进程内缓存一次。"""
    global _THS_V_TOKEN
    if _THS_V_TOKEN is None:
        import py_mini_racer
        from akshare.stock_feature.stock_board_industry_ths import _get_file_content_ths
        js = py_mini_racer.MiniRacer()
        js.eval(_get_file_content_ths("ths.js"))
        _THS_V_TOKEN = js.call("v")
    return _THS_V_TOKEN


def prewarm_ths() -> None:
    """并行取数前预热同花顺反爬 token，避免多线程同时初始化 JS 引擎。"""
    try:
        _ths_v_token()
    except Exception:  # noqa: BLE001
        pass


_THS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/89.0.4389.90 Safari/537.36",
    "Referer": "http://q.10jqka.com.cn",
    "Host": "d.10jqka.com.cn",
}


def _fetch_ths_direct_today(fetch_id: str) -> pd.DataFrame | None:
    """同花顺板块【当日口】today.js，仅用于补当日一根 bar。

    历史日线口(/01/{year}.js)盘后当天常尚未追加当日 bar，today.js 盘后即给出当日 OHLC。
    字段："1"日期(YYYYMMDD) "7"开 "8"高 "9"低 "11"收 "13"量。
    返回单行(datetime 索引 + close/volume)；任何异常/字段缺失/价<=0 → None（不影响历史结果）。
    """
    import requests
    from akshare.utils import demjson

    headers = {**_THS_HEADERS, "Cookie": f"v={_ths_v_token()}"}
    url = f"https://d.10jqka.com.cn/v4/line/bk_{fetch_id}/01/today.js"

    def _get():
        return requests.get(url, headers=headers, timeout=20)

    r = _retry(lambda: _get(), retries=2)
    if getattr(r, "status_code", None) != 200:
        return None
    text = r.text
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end < 0:
        return None
    try:
        payload = demjson.decode(text[start:end + 1])
    except Exception:  # noqa: BLE001 —— 解析失败按无当日数据处理
        return None
    rec = payload.get(f"bk_{fetch_id}") or next(iter(payload.values()), None)
    if not isinstance(rec, dict) or not rec.get("1") or not rec.get("11"):
        return None
    close = float(rec["11"])
    if close <= 0:  # 停牌/无报价
        return None
    try:
        vol = float(rec.get("13"))
    except (TypeError, ValueError):
        vol = None
    row = pd.DataFrame({"close": [close], "volume": [vol if vol else pd.NA]},
                       index=pd.to_datetime([str(rec["1"])], format="%Y%m%d"))
    row.index.name = "date"
    return row


def _fetch_ths_direct(fetch_id: str, lookback: int) -> pd.DataFrame:
    """直连同花顺板块 K 线：d.10jqka.com.cn/v4/line/bk_{code}/01/{year}.js
    返回字段顺序：日期,开,高,低,收,量,额,...（取 0=date / 4=close / 5=volume）。

    历史口盘后当天往往尚未追加当日 bar；若其最新 bar 早于当日口给出的日期，
    用 today.js 的当日收盘补一根（见 _fetch_ths_direct_today）。
    """
    import requests
    from akshare.utils import demjson

    headers = {**_THS_HEADERS, "Cookie": f"v={_ths_v_token()}"}
    begin_year = (_today() - dt.timedelta(days=lookback)).year
    rows: list[list] = []
    for year in range(begin_year, _today().year + 1):
        url = f"https://d.10jqka.com.cn/v4/line/bk_{fetch_id}/01/{year}.js"

        def _get():
            return requests.get(url, headers=headers, timeout=20)

        r = _retry(lambda: _get())
        if getattr(r, "status_code", None) != 200:
            continue
        text = r.text
        start, end = text.find("{"), text.rfind("}")
        if start < 0 or end < 0:
            continue
        try:
            payload = demjson.decode(text[start:end + 1])
        except Exception:  # noqa: BLE001 —— 个别年份无数据
            continue
        for item in str(payload.get("data", "")).split(";"):
            parts = item.split(",")
            if len(parts) >= 5:
                rows.append([parts[0], parts[4], parts[5] if len(parts) > 5 else None])
    if not rows:
        raise ConnectionError(f"同花顺直连无数据：bk_{fetch_id}")
    raw = pd.DataFrame(rows, columns=["date", "close", "volume"])
    df = _normalize(raw, "date", "close", "volume")
    # ths_direct 的 fetch_id 即板块代码，直接复用 today.js 当日补 bar。
    return _append_ths_today(df, fetch_id)


_DISPATCH = {
    "em_index": _fetch_em_index,
    "global": _fetch_global,
    "hk": _fetch_hk,
    "us": _fetch_us,
    "ths_industry": _fetch_ths_industry,
    "ths_concept": _fetch_ths_concept,
    "ths_direct": _fetch_ths_direct,
    "foreign_metal": _fetch_foreign_metal,
    "yf": _fetch_yfinance,
}


def fetch_close_series(source: str, fetch_id: str,
                       lookback: int = DEFAULT_LOOKBACK_DAYS,
                       code: str | None = None) -> pd.DataFrame:
    """统一取数入口。返回 datetime 索引 + ['close','volume'] 的升序 DataFrame（内存，不落盘）。

    code 为该标的的同花顺板块代码（watchlist 的 code 字段，如 881121）；仅 ths_industry/
    ths_concept 用它走 today.js 补当日 bar（其 fetch_id 是板块名，today.js 认代码）。
    失败时抛异常，由上层 pipeline 逐标的隔离处理。
    """
    fn = _DISPATCH.get(source)
    if fn is None:
        raise ValueError(f"未知数据源类型: {source}（可选: {list(_DISPATCH)}）")
    if source in ("ths_industry", "ths_concept"):
        df = fn(fetch_id, lookback, code)
    else:
        df = fn(fetch_id, lookback)
    if df is None or df.empty:
        raise ConnectionError(f"{source}:{fetch_id} 取数为空")
    return df


if __name__ == "__main__":
    # 简易自测：每类源各取一个
    for src, fid in [("em_index", "sh000016"), ("global", "日经225"), ("hk", "HSI"),
                     ("us", "QQQ"), ("ths_industry", "半导体"), ("ths_concept", "商业航天"),
                     ("ths_direct", "883418"), ("foreign_metal", "XAU")]:
        try:
            d = fetch_close_series(src, fid)
            print(f"{src:14} {fid:10} OK {len(d):4d}行 末 {d.index[-1].date()} 收 {d['close'].iloc[-1]:.3f}")
        except Exception as e:  # noqa: BLE001
            print(f"{src:14} {fid:10} ERR {type(e).__name__}: {str(e)[:50]}")


# ------------------------------------------------------------------- 数据源健康统计
_source_stats: dict = {}  # {source: {"total":0,"ok":0,"err":0,"total_ms":0,"last_ok":None,"last_err":None}}

def _log_source(source, success, ms, err_msg=""):
    if source not in _source_stats:
        _source_stats[source] = {"total":0,"ok":0,"err":0,"total_ms":0,"last_ok":None,"last_err":None,"last_err_msg":""}
    s = _source_stats[source]
    s["total"] += 1
    s["total_ms"] += ms
    from datetime import datetime
    now = datetime.now().isoformat(timespec="seconds")
    if success:
        s["ok"] += 1
        s["last_ok"] = now
    else:
        s["err"] += 1
        s["last_err"] = now
        s["last_err_msg"] = err_msg

def get_source_health():
    """返回各数据源健康统计字典。"""
    result = {}
    for k, v in _source_stats.items():
        total = v["total"]
        result[k] = {
            "total": total,
            "ok": v["ok"],
            "err": v["err"],
            "rate": round(v["ok"]/total*100, 1) if total else 0,
            "avg_ms": round(v["total_ms"]/total, 1) if total else 0,
            "last_ok": v["last_ok"],
            "last_err": v["last_err"],
            "last_err_msg": v["last_err_msg"],
        }
    return result
