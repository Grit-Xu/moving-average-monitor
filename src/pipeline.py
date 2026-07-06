"""编排层：读配置 → 并行取数 → 算指标 → 组内排序 → 存快照。

设计：
  - 逐标的 try/except 隔离：单个失败只标记该行 error，不影响整体。
  - 并行取数提速：主源走新浪/同花顺/外盘（不像东财那样按 IP 限流），可放心并发。
  - 行情数据全程在内存，只把"计算结果"写入快照库。
"""

from __future__ import annotations

import os
import json
import datetime as dt
from concurrent.futures import ThreadPoolExecutor, as_completed

import pandas as pd

import datasource
import compute
import snapshot

_CONFIG_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config", "watchlist.json"
)

# 并行取数线程数：主源走新浪/同花顺/外盘（不像东财那样限流），可并发提速。
MAX_WORKERS = 8

_METRIC_KEYS = ("close", "ma20", "chg_pct", "deviation", "vol_ratio",
               "cross_date", "interval_ret", "fresh_cross", "latest_date", "cross_direction")
# 判定为"网络型"可重试错误的关键词（数据不足类不重试）
_TRANSIENT = ("ConnectionError", "Connection aborted", "RemoteDisconnect", "timeout", "Timeout", "取数失败")

# 单标的取数硬超时（秒）：防止某数据源（雅虎代理 / akshare 等）连接无限挂起，
# 拖垮整轮取数（as_completed 永远等不到该 future → running 永远 True → 前端卡死）。
_FETCH_TIMEOUT = 30


def load_watchlist() -> dict:
    with open(_CONFIG_PATH, encoding="utf-8") as f:
        return json.load(f)


def save_watchlist(data: dict) -> None:
    with open(_CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def _fetch_one(row: dict, sym: dict) -> bool:
    """仅取数：成功把原始收盘序列存入 row['_df'] 并清 error；失败填 error。
    计算延后到"确定参考日"之后统一做（保证全表日期口径一致）。线程安全，可并发调用。

    取数外层包硬超时：雅虎代理 / akshare 等源连接无限挂起时，超时即标记失败，
    避免单标的拖垮整轮（as_completed 一直等该 future → running 永远 True → 前端卡死）。
    注意：超时的取数线程不会 join 等待（shutdown(wait=False)），成为后台孤儿线程，
    由系统 TCP 超时或进程退出终结，不阻塞主流程。"""
    _ex = ThreadPoolExecutor(max_workers=1)
    _fut = _ex.submit(
        datasource.fetch_close_series,
        sym["source"], sym["fetch_id"], code=sym.get("code"),
    )
    try:
        row["_df"] = _fut.result(timeout=_FETCH_TIMEOUT)
    except TimeoutError:
        row["_df"] = None
        row["error"] = f"取数超时(>{_FETCH_TIMEOUT}s) 源={sym.get('source')}"
        return False
    except Exception as e:  # noqa: BLE001 —— 单标的失败隔离
        row["_df"] = None
        row["error"] = f"{type(e).__name__}: {str(e)[:60]}"
        return False
    else:
        row.pop("error", None)
        return True
    finally:
        _ex.shutdown(wait=False)  # 不等待超时任务，避免 with 退出时 join 卡死


def _is_transient(err: str | None) -> bool:
    return bool(err) and any(t in err for t in _TRANSIENT)


# 美东 16:00 收盘 + 5 分钟数据发布缓冲。美东时间早于此点则"今天"不计入参考日。
US_CLOSE = dt.time(16, 5)


def cutoff_date(today_mode: bool = False) -> dt.date:
    """美东时区下的"最迟可能交易日"：美股今日已收盘(≥16:05)取今天，否则取昨天。
    today_mode=True 时，以北京时间为准：今天取今天，不管美股是否收盘。不取数。"""
    if today_mode:
        return pd.Timestamp.now(tz="Asia/Shanghai").date()
    now_et = pd.Timestamp.now(tz="America/New_York")
    return now_et.date() if now_et.time() >= US_CLOSE else now_et.date() - dt.timedelta(days=1)


def _reference_date(tasks: list[tuple[dict, dict]], today_mode: bool = False) -> dt.date:
    """参考交易日 =「最近一个已收盘的美股交易日」（统一以美股为准）。

    美股是全球最晚收盘，故"最近一个已收盘美股交易日"就是所有市场都已收盘的统一基准。
    用美东时区判断（不依赖本机时区设置）：美股今日未收盘（美东 < 16:05）则不把今天计入。
    其余市场（A股/港股/日/韩/欧）在 run() 里统一截到"≤参考日"，自然都落在该日。

    today_mode=True 时直接用北京时间的今天，不依赖美股收盘状态。

    美股假日启发式：若 cutoff 为工作日、但美股最新数据 < cutoff，
    则判断为美股休市——此时仍以 cutoff 为参考日，使其他已开市市场的当日数据不被截掉。
    美股标的因无当日数据，自然沿用上一交易日收盘，data_date 字段和页面橙色标注
    会反映实际取到的日期（如"7月3日"），与休市标注机制无缝衔接。
    """
    if today_mode:
        return cutoff_date(today_mode=True)
    cutoff = cutoff_date()
    us = [row["_df"].index[-1].date() for sym, row in tasks
          if sym.get("source") == "us" and row.get("_df") is not None and len(row["_df"])]
    cands = [d for d in us if d <= cutoff]
    if cands:
        us_latest = max(cands)
        # 美股假日启发式：cutoff 为工作日，但美股最新数据早于 cutoff → 大概率美股休市。
        # 仍以 cutoff 为参考日，让 A股/港股等当日数据进入快照；美股标的 data_date 自然标注实际日期。
        if cutoff.weekday() < 5 and us_latest < cutoff:
            return cutoff
        return us_latest
    # 无美股数据兜底：用所有标的里 ≤cutoff 的最新交易日
    alld = [row["_df"].index[-1].date() for _, row in tasks
            if row.get("_df") is not None and len(row["_df"]) and row["_df"].index[-1].date() <= cutoff]
    return max(alld) if alld else cutoff


def current_ref_date(today_mode: bool = False) -> dt.date:
    """精确确定当前参考交易日：只轻量取美股锚点(QQQ via 新浪, ~1s, 不碰东财)再复用 _reference_date。
    取数失败则回退到 cutoff_date()。供"读库优先"判断今天是哪个交易日用。
    today_mode=True 时直接用 cutoff_date(today_mode=True)，避免联网取美股锚点。"""
    if today_mode:
        return cutoff_date(today_mode=True)
    try:
        q = datasource.fetch_close_series("us", "QQQ")
        return _reference_date([({"source": "us"}, {"_df": q})])
    except Exception:  # noqa: BLE001
        return cutoff_date()


def today_snapshot_date(today_mode: bool = False) -> str:
    """当前应落到的快照日期（ISO）。库里最新快照 ≥ cutoff 就直接用它（不联网）；
    否则联网轻量求"最近一个已收盘的美股交易日"。供"读库优先"与"补缺"判断目标日用。"""
    cutoff = cutoff_date(today_mode=today_mode).isoformat()
    latest = snapshot.latest_date()
    if latest and latest >= cutoff:
        return latest
    return current_ref_date(today_mode=today_mode).isoformat()


def run(run_date: str | None = None, log=print, watchlist: dict | None = None,
        retry_failed_only: bool = False, today_mode: bool = False, force_all: bool = False) -> dict:
    """跑一次观测并写入快照。

    日期口径：全表统一对齐到「最近一个已收盘的美股交易日」（参考日，以美股为准——美股全球最晚收盘）。
    每个标的取"≤参考日"的最后一根收盘——盘中/更晚时区的数据会被截到参考日。
    快照以【参考交易日】为键：同一日多次运行互相覆盖，排序变化按相邻交易日对比。

    retry_failed_only=True（补缺模式）：只联网重抓当日快照里"未取到(error) 或 配置里新加入"的标的，
      已成功的行直接沿用库中数据、不再联网（避免重复请求/再次冲击限流源）；抓完与库中已有行合并、
      整组重新排名后落库。若当日尚无任何快照，则自动退化为全量抓取。

    today_mode=True（实时模式）：参考日期使用北京时间（不依赖美股收盘状态），A 股/港股收盘后可立即显示当日数据。
      美股标的直接从本地快照库读取昨日数据（不调用 API），节省请求。

    force_all=True（全部重新抓取）：忽略 retry_failed_only，强制全量抓取所有标的。适用于盘中运行后盘后更新到收盘价。
      与 today_mode 可组合使用：today_mode=True 时，美股仍用本地缓存，其他市场全部重新抓取。

    并行取数提速；watchlist 默认读 config/watchlist.json，测试时可传入子集。
    """
    wl = watchlist or load_watchlist()

    tasks: list[tuple[dict, dict]] = []
    for group in wl.get("groups", []):
        for sym in group.get("symbols", []):
            row = {"group_key": group.get("key"), "group_title": group.get("title"),
                   "code": sym.get("code"), "name": sym.get("name")}
            tasks.append((sym, row))

    # ---- 实时模式：美股直接读取本地快照库（不调用 API）----
    # 上一交易日按"快照库里最近一个 < 今天的日期"定位（非日历日 -1，避免周末/假日取空）。
    if today_mode:
        today_iso = cutoff_date(today_mode=True).isoformat()
        prev_day = snapshot.prev_date(today_iso) or snapshot.latest_date()
        prev_snapshot = snapshot.load_snapshot(prev_day) if prev_day else None
        prev_by_code = {(r["group_key"], r["code"]): r for r in prev_snapshot if not r.get("error")} if prev_snapshot else {}
        log(f"实时模式：美股使用本地快照（{prev_day or '无'}），不调用 API")
    else:
        prev_by_code = {}

    # ---- 补缺模式：定位目标快照日，挑出"失败 + 新加入 + 数据过期"的标的，仅抓这些 ----
    existing_by_code: dict[tuple, dict] = {}
    fetch_tasks = tasks
    ref_date: dt.date | None = None
    key = run_date
    if retry_failed_only:
        target = run_date or today_snapshot_date(today_mode=today_mode)
        existing = snapshot.load_snapshot(target)
        if existing:
            key = target
            ref_date = dt.date.fromisoformat(target)
            existing_by_code = {(r["group_key"], r["code"]): r for r in existing}
            failed = {gc for gc, r in existing_by_code.items() if r.get("error")}
            missing = {(row["group_key"], row["code"]) for _, row in tasks} - set(existing_by_code)

            # 构建反查表：从 (group_key, code) 查 source
            code_to_source = {(row["group_key"], row["code"]): sym.get("source") for sym, row in tasks}

            # 数据过期：data_date < 参考日期（说明该标的的数据是旧的，需要更新）
            # 或者：实时模式下，非美股标的一律视为过期（盘中数据实时变化，需要重新抓取）
            outdated = {gc for gc, r in existing_by_code.items()
                       if not r.get("error") and r.get("data_date")
                       and (dt.date.fromisoformat(r["data_date"]) < ref_date
                            or (today_mode and code_to_source.get(gc) != "us"))}
            need = failed | missing | outdated  # 失败的 + 新加入的 + 数据过期的
            fetch_tasks = [(sym, row) for sym, row in tasks
                           if (row["group_key"], row["code"]) in need]
            log(f"补缺模式（{target}）：当日 {len(existing)} 个标的，需联网补抓 {len(fetch_tasks)} 个"
                f"（失败 {len(failed)}、新加入 {len(missing)}、数据过期 {len(outdated)}）。")
            if not fetch_tasks:
                ok = sum(1 for r in existing if not r.get("error"))
                log("没有缺失项，全部已就绪，无需联网。")
                return {"run_date": key, "ref_date": target, "ok": ok,
                        "fail": len(existing) - ok, "total": len(existing), "nothing": True}
        else:
            log("库中暂无当日数据，转为全量抓取。")
            retry_failed_only = False

    # ---- force_all：忽略 retry_failed_only，强制全量抓取 ----
    if force_all:
        retry_failed_only = False
        fetch_tasks = tasks
        existing_by_code = {}  # 清空已有数据缓存，强制重新计算
        log("全部重新抓取模式：所有标的都重新联网获取")

    # ---- 实时模式：从待抓清单里剔除美股（不调用 API，稍后用本地快照填充）----
    # 放在 retry/force_all 处理之后，确保排除结果不被上面的 fetch_tasks 重置覆盖。
    if today_mode:
        us_count = sum(1 for sym, _ in fetch_tasks if sym.get("source") == "us")
        fetch_tasks = [(sym, row) for sym, row in fetch_tasks if sym.get("source") != "us"]
        log(f"实时模式：跳过 {us_count} 个美股标的，不联网")

    # ---- 取数：直连源并行；雅虎(yf)源单独成阶段、走代理（两阶段不并发，避免全局环境互相污染）----
    datasource.prewarm_ths()  # 预热同花顺 token，避免多线程同时初始化 JS 引擎
    yf_tasks = [(sym, row) for sym, row in fetch_tasks if sym.get("source") == "yf"]
    net_tasks = [(sym, row) for sym, row in fetch_tasks if sym.get("source") != "yf"]
    done = 0

    def _fetch_batch(subset, workers):
        nonlocal done
        if not subset:
            return
        with ThreadPoolExecutor(max_workers=max(1, min(workers, len(subset)))) as ex:
            futs = {ex.submit(_fetch_one, row, sym): row for sym, row in subset}
            for fut in as_completed(futs):
                fut.result()
                done += 1
                r = futs[fut]
                log(f"  取数 {done}/{len(fetch_tasks)} {r['code']} {r['name']}" + ("  [失败]" if r.get("error") else ""))

    _fetch_batch(net_tasks, MAX_WORKERS)      # 直连源：并行提速
    if yf_tasks:
        with datasource.yf_proxy_env():       # 雅虎：走代理、串行（温和，避免触发限流）
            _fetch_batch(yf_tasks, 1)

    # ---- 确定参考交易日（补缺模式锚定到既有快照日；否则以美股为准）----
    if ref_date is None:
        ref_date = _reference_date(tasks, today_mode=today_mode)
        key = run_date or ref_date.isoformat()
    log(f"参考交易日（{'北京时间' if today_mode else '以美股为准'}）：{ref_date}")

    # ---- 计算：仅对本次抓取的标的算指标（截到"≤参考日"）----
    # 读取自定义 MA 窗口大小
    ma_window = wl.get("config", {}).get("ma_window", 20)
    
    for _, row in fetch_tasks:
        df = row.pop("_df", None)
        if row.get("error"):
            continue
        sub = df[df.index.date <= ref_date] if df is not None else None
        m = (compute.compute_metrics(sub, ma_window=ma_window) if sub is not None and len(sub)
             else {"ok": False, "reason": "≤参考日无数据"})
        if not m.get("ok"):
            row["error"] = m.get("reason", "数据不足")
            log(f"  [warn] {row['code']} {row['name']}: {row['error']}")
        else:
            row.update({k: m[k] for k in _METRIC_KEYS})
            log(f"  [ok]   {row['code']} {row['name']} 偏离率={m['deviation'] * 100:.2f}%")

    # ---- 实时模式：填充美股+港股的昨日数据（美股不调用 API，港股失败时回退）----
    # 只挑指标与展示字段；rank/rank_change/run_date 等不带入，交由后续重排与落库重算。
    _CARRY_KEYS = ("data_date", "close", "ma20", "chg_pct", "deviation",
                   "cross_date", "interval_ret", "fresh", "error")
    if today_mode:
        for sym, row in tasks:
            src = sym.get("source")
            # 美股：直接用缓存（未联网）
            # 港股：联网失败时回退到缓存（已在上面尝试联网）
            if src == "us" or (src == "hk" and row.get("error")):
                gc = (row["group_key"], row["code"])
                prev = prev_by_code.get(gc)
                if prev:
                    row.update({k: prev[k] for k in _CARRY_KEYS if k in prev})
                    if src == "hk":
                        log(f"  [fallback] 港股 {row['code']} {row['name']}: 联网失败，使用昨日缓存")
                else:
                    row["error"] = "无昨日数据缓存"
                    log(f"  [warn] {src.upper()} {row['code']} {row['name']}: 无昨日数据缓存")

    # ---- 合并：补缺模式下保留库中已成功的行（原样不动），只替换本次抓取的 ----
    if retry_failed_only:
        fetched = {(row["group_key"], row["code"]) for _, row in fetch_tasks}
        rows = []
        for _, row in tasks:
            gc = (row["group_key"], row["code"])
            rows.append(row if gc in fetched else existing_by_code.get(gc, row))
    else:
        rows = [row for _, row in tasks]

    # ---- 组内排序（就地写入 rank）+ 落库（按参考交易日为键）----
    order, by_key = [], {}
    for row in rows:
        if row["group_key"] not in by_key:
            by_key[row["group_key"]] = []
            order.append(row["group_key"])
        by_key[row["group_key"]].append(row)
    for k2 in order:
        compute.rank_by_deviation(by_key[k2])

    snapshot.save_snapshot(key, rows)
    ok = sum(1 for r in rows if not r.get("error"))
    fail = len(rows) - ok
    log(f"完成（参考日 {key}）：成功 {ok}，失败 {fail}，共 {len(rows)} 个标的。")
    return {"run_date": key, "ref_date": str(ref_date), "ok": ok, "fail": fail, "total": len(rows)}


if __name__ == "__main__":
    run()
