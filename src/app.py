"""本地图形界面（Flask）：配置页 + 结果页。

  GET  /             结果页：默认最新交易日，可用日期下拉查历史；两张表 + 配色还原。
  GET  /config       配置页：增删监控标的、分组管理、新增时自动猜测数据源。
  POST /api/watchlist 保存监控清单（整体覆盖）。
  GET  /api/guess     对输入做最佳猜测，返回 source/fetch_id。
  POST /run           触发"更新今日"（后台线程跑，避免阻塞 UI）。
  GET  /run/status    轮询运行状态/日志。

报告不另存 HTML——结果页按需从快照库实时渲染（历史也一样）。
"""

from __future__ import annotations

import os
import sys
import threading
import datetime as dt
from datetime import datetime
import webbrowser

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # 保证 src 在 import 路径

from flask import Flask, request, jsonify, render_template, Response
from urllib.parse import quote as _urlquote
import json

import pipeline
import snapshot
import resolver
import datasource
from custom_model import CustomModelClient

app = Flask(__name__)

# 数据源类型（配置页下拉用）
SOURCES = [
    ("em_index", "A股/中证指数(东财)"),
    ("global", "海外指数"),
    ("hk", "港股指数"),
    ("us", "美股"),
    ("ths_industry", "同花顺行业"),
    ("ths_concept", "同花顺概念"),
    ("ths_direct", "同花顺板块(直连)"),
    ("foreign_metal", "现货金银"),
    ("yf", "雅虎财经"),
]

# ----------------------------------------------------------------- 后台运行任务
_job = {"running": False, "log": [], "result": None}
_job_lock = threading.Lock()


def _run_job(run_date=None, retry=False, today_mode=False, force_all=False):
    _job.update(running=True, log=[], result=None)

    def log(msg):
        _job["log"].append(str(msg))

    try:
        _job["result"] = pipeline.run(run_date=run_date, log=log, retry_failed_only=retry, today_mode=today_mode, force_all=force_all)
    except Exception as e:  # noqa: BLE001
        log(f"[FATAL] {type(e).__name__}: {e}")
        _job["result"] = {"error": str(e)}
    finally:
        _job["running"] = False


# ----------------------------------------------------------------- 模板过滤器
@app.template_filter("pct")
def _pct(v):
    return "-" if v is None else f"{v * 100:.2f}%"


@app.template_filter("price")
def _price(v):
    if v is None:
        return "-"
    a = abs(v)
    if a >= 100:
        return f"{v:.0f}"
    if a >= 10:
        return f"{v:.2f}"
    return f"{v:.3f}"


@app.template_filter("shortdate")
def _shortdate(v):
    if not v:
        return "-"
    s = str(v)
    return s[2:].replace("-", ".") if len(s) >= 10 else s


@app.template_filter("dotdate")
def _dotdate(v):
    return str(v).replace("-", ".") if v else "-"


@app.template_filter("devcolor")
def _devcolor(v):
    """偏离率 → 背景色：正=红、负=绿，越极端越深；0 附近近白。"""
    if v is None:
        return "background:#f5f5f5;color:#999"
    t = max(-1.0, min(1.0, v / 0.12))  # ±12% 映射到满色
    if t >= 0:
        r, g, b = 255, int(255 - 131 * t), int(255 - 131 * t)
    else:
        t = -t
        r, g, b = int(255 - 115 * t), int(255 - 55 * t), int(255 - 135 * t)
    return f"background:rgb({r},{g},{b})"


# ----------------------------------------------------------------- 路由
@app.route("/")
def index():
    date = request.args.get("date") or snapshot.latest_date()
    dates = snapshot.list_dates()
    groups = []
    has_holiday = False
    watchlist = pipeline.load_watchlist()
    ma_window = watchlist.get("config", {}).get("ma_window", 20)
    if date:
        rows = snapshot.load_snapshot(date)
        order, by_key = [], {}
        for r in rows:
            if not r.get("error") and r.get("data_date") and r["data_date"] != date:
                has_holiday = True
            k = r["group_key"]
            if k not in by_key:
                by_key[k] = {"title": r.get("group_title") or k, "rows": []}
                order.append(k)
            by_key[k]["rows"].append(r)
        groups = [by_key[k] for k in order]
    return render_template("result.html", date=date, dates=dates, groups=groups, has_holiday=has_holiday, ma_window=ma_window)


@app.route("/config")
def config_page():
    watchlist = pipeline.load_watchlist()
    ma_window = watchlist.get("config", {}).get("ma_window", 20)
    return render_template("config.html", watchlist=watchlist, sources=SOURCES, ma_window=ma_window)


@app.route("/api/watchlist", methods=["POST"])
def api_save_watchlist():
    data = request.get_json(force=True)
    if not isinstance(data, dict) or "groups" not in data:
        return jsonify(ok=False, error="格式错误：缺少 groups"), 400
    pipeline.save_watchlist(data)
    return jsonify(ok=True)


@app.route("/api/guess")
def api_guess():
    return jsonify(resolver.guess(request.args.get("q", "")))


@app.route("/run", methods=["POST"])
def run_now():
    mode = request.args.get("mode", "")  # ""=智能补缺，"force_all"=全部重新抓取
    today_mode = request.args.get("today_mode") == "true"
    with _job_lock:
        if _job["running"]:
            return jsonify(started=False, reason="任务正在运行")
        if mode == "force_all":
            # 全部重新抓取：不管数据现状，全部重新联网获取
            threading.Thread(target=_run_job, kwargs={"force_all": True, "today_mode": today_mode}, daemon=True).start()
            return jsonify(started=True)
        # 智能补缺：自动识别失败、新加入、数据过期的标的，仅抓取这些
        # 如果所有数据都是最新的，pipeline.run 内部会检测到并直接返回
        threading.Thread(target=_run_job, kwargs={"retry": True, "today_mode": today_mode}, daemon=True).start()
    return jsonify(started=True)


@app.route("/run/status")
def run_status():
    return jsonify(running=_job["running"], log=_job["log"][-25:], result=_job["result"])


# ----------------------------------------------------------------- AI 分析
@app.route("/api/ai_analyze", methods=["POST"])
def ai_analyze():
    """对当前日期的快照做 AI 解读，返回分析文本（带缓存）。"""
    date = request.args.get("date") or snapshot.latest_date()
    if not date:
        return jsonify(ok=False, error="暂无数据，请先获取数据"), 400

    # ---- 先读缓存 ----
    cached = snapshot.load_ai_analysis(date)
    if cached:
        return jsonify(ok=True, date=date, analysis=cached, cached=True)

    rows = snapshot.load_snapshot(date)
    if not rows:
        return jsonify(ok=False, error="快照为空"), 400

    # ---- 组装 Prompt ----
    lines = [f"以下是 {date} 的 20 日均线趋势观测快照数据，请做市场解读。"]
    lines.append("表格字段说明：排序、代码、名称、涨幅%、现价、MA20、偏离率、")
    lines.append("趋势(⬆️=在MA20上方/⬇️=在MA20下方)、状态转变时间、区间涨幅%、排序变化。")
    lines.append("")

    order, by_key = [], {}
    for r in rows:
        k = r["group_key"]
        if k not in by_key:
            by_key[k] = {"title": r.get("group_title") or k, "rows": []}
            order.append(k)
        by_key[k]["rows"].append(r)

    for k in order:
        g = by_key[k]
        lines.append(f"### {g['title']}")
        for r in g["rows"]:
            if r.get("error"):
                lines.append(f"  [失败] {r['name']}({r['code']}): {r['error']}")
                continue
            trend = "⬆️在MA20上" if r.get("close") and r.get("ma20") and r["close"] > r["ma20"] else "⬇️在MA20下"
            rc = r.get("rank_change")
            rc_str = f"↑{rc}" if rc and rc > 0 else (f"↓{-rc}" if rc and rc < 0 else "—")
            dev = r.get("deviation") or 0
            chg = r.get("chg_pct") or 0
            iret = r.get("interval_ret") or 0
            lines.append(
                f"  #{r['rank']} {r['name']}({r['code']}) "
                f"涨幅{chg*100:.2f}% 偏离率{dev*100:.2f}% "
                f"{trend} 转变于{r.get('cross_date','—')} 区间涨幅{iret*100:.2f}% 排序变化{rc_str}"
            )
        lines.append("")

    lines.append("请从以下角度解读（用中文，简洁专业，不超过 500 字）：")
    lines.append("1. 整体市场情绪（偏离率分布、偏强/偏弱方向）")
    lines.append("2. 趋势切换信号（当日新穿越 MA20 的标的）")
    lines.append("3. 板块轮动特征（哪类板块偏强/偏弱）")
    lines.append("4. 值得关注的机会或风险点")

    prompt = "\n".join(lines)

    try:
        client = CustomModelClient()
        reply = client.chat(prompt, stream=False)
        # ---- 写入缓存 ----
        snapshot.save_ai_analysis(date, reply)
        return jsonify(ok=True, date=date, analysis=reply, cached=False)
    except Exception as e:
        return jsonify(ok=False, error=str(e)), 500


@app.route("/api/ai_analyze_stream", methods=["POST"])
def ai_analyze_stream():
    """流式 AI 分析（SSE）。"""
    date = request.args.get("date") or snapshot.latest_date()
    if not date:
        return jsonify(ok=False, error="暂无数据，请先获取数据"), 400

    # ---- 先读缓存 ----
    cached = snapshot.load_ai_analysis(date)
    if cached:
        # 缓存命中，模拟流式返回（一次性发送）
        def _cached_stream():
            yield f"data: {json.dumps({'chunk': cached, 'done': True, 'cached': True})}\n\n"
        return Response(_cached_stream(), mimetype="text/event-stream")

    rows = snapshot.load_snapshot(date)
    if not rows:
        return jsonify(ok=False, error="快照为空"), 400

    # ---- 组装 Prompt（同上）----
    lines = [f"以下是 {date} 的 20 日均线趋势观测快照数据，请做市场解读。"]
    lines.append("表格字段说明：排序、代码、名称、涨幅%、现价、MA20、偏离率、")
    lines.append("趋势(⬆️=在MA20上方/⬇️=在MA20下方)、状态转变时间、区间涨幅%、排序变化。")
    lines.append("")

    order, by_key = [], {}
    for r in rows:
        k = r["group_key"]
        if k not in by_key:
            by_key[k] = {"title": r.get("group_title") or k, "rows": []}
            order.append(k)
        by_key[k]["rows"].append(r)

    for k in order:
        g = by_key[k]
        lines.append(f"### {g['title']}")
        for r in g["rows"]:
            if r.get("error"):
                lines.append(f"  [失败] {r['name']}({r['code']}): {r['error']}")
                continue
            trend = "⬆️在MA20上" if r.get("close") and r.get("ma20") and r["close"] > r["ma20"] else "⬇️在MA20下"
            rc = r.get("rank_change")
            rc_str = f"↑{rc}" if rc and rc > 0 else (f"↓{-rc}" if rc and rc < 0 else "—")
            dev = r.get("deviation") or 0
            chg = r.get("chg_pct") or 0
            iret = r.get("interval_ret") or 0
            lines.append(
                f"  #{r['rank']} {r['name']}({r['code']}) "
                f"涨幅{chg*100:.2f}% 偏离率{dev*100:.2f}% "
                f"{trend} 转变于{r.get('cross_date','—')} 区间涨幅{iret*100:.2f}% 排序变化{rc_str}"
            )
        lines.append("")

    lines.append("请从以下角度解读（用中文，简洁专业，不超过 500 字）：")
    lines.append("1. 整体市场情绪（偏离率分布、偏强/偏弱方向）")
    lines.append("2. 趋势切换信号（当日新穿越 MA20 的标的）")
    lines.append("3. 板块轮动特征（哪类板块偏强/偏弱）")
    lines.append("4. 值得关注的机会或风险点")

    prompt = "\n".join(lines)

    # ---- 流式返回 ----
    def _stream():
        full_text = []
        try:
            client = CustomModelClient()
            for chunk in client.chat(prompt, stream=True):
                full_text.append(chunk)
                # SSE 格式：data: {json}\n\n
                yield f"data: {json.dumps({'chunk': chunk, 'done': False})}\n\n"
            # 流结束，保存缓存
            reply = "".join(full_text)
            snapshot.save_ai_analysis(date, reply)
            yield f"data: {json.dumps({'chunk': '', 'done': True, 'cached': False})}\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"

    return Response(_stream(), mimetype="text/event-stream")


# ----------------------------------------------------------------- 数据导出
@app.route("/api/export")
def api_export():
    """导出当前（或指定）日期的快照为 CSV / XLSX。

    ?date=YYYYMMDD（默认最新）  ?fmt=csv|xlsx（默认 csv）
    列与结果页一致：分组/排序/代码/名称/数据日期/涨幅%/现价/MAx/偏离率%/量比/趋势/模型标志/状态转变/区间涨幅%/排序变化/备注。
    """
    date = request.args.get("date") or snapshot.latest_date()
    fmt = (request.args.get("fmt") or "csv").lower()
    if not date:
        return jsonify(ok=False, error="暂无数据，请先获取数据"), 400
    rows = snapshot.load_snapshot(date)
    if not rows:
        return jsonify(ok=False, error="该日期无快照数据"), 400

    watchlist = pipeline.load_watchlist()
    ma_window = watchlist.get("config", {}).get("ma_window", 20)

    headers = ["分组", "排序", "代码", "名称", "数据日期", "涨幅(%)", "现价",
               f"MA{ma_window}", "偏离率(%)", "量比", "趋势", "模型标志", "状态转变",
               "区间涨幅(%)", "排序变化", "备注"]

    def trend_of(r):
        if r.get("close") is None or r.get("ma20") is None:
            return "—"
        return "上方" if r["close"] > r["ma20"] else "下方"

    def pct100(v):
        return "" if v is None else round(v * 100, 4)

    flat = []
    for r in rows:
        flat.append({
            "分组": r.get("group_title") or r.get("group_key"),
            "排序": r.get("rank") if r.get("rank") is not None else "",
            "代码": r.get("code"),
            "名称": r.get("name"),
            "数据日期": r.get("data_date") or "",
            "涨幅(%)": pct100(r.get("chg_pct")),
            "现价": r.get("close") if r.get("close") is not None else "",
            f"MA{ma_window}": r.get("ma20") if r.get("ma20") is not None else "",
            "偏离率(%)": pct100(r.get("deviation")),
            "量比": r.get("vol_ratio") if r.get("vol_ratio") is not None else "",
            "趋势": trend_of(r),
            "模型标志": {"up": "YES", "down": "NO"}.get(r.get("cross_direction"), "—"),
            "状态转变": r.get("cross_date") or "",
            "区间涨幅(%)": pct100(r.get("interval_ret")),
            "排序变化": r.get("rank_change") if r.get("rank_change") is not None else "",
            "备注": r.get("error") or "",
        })

    if fmt == "xlsx":
        try:
            import io as _io
            from openpyxl import Workbook
            from openpyxl.styles import Font, Alignment
        except ImportError:
            return jsonify(ok=False, error="未安装 openpyxl，无法导出 Excel"), 500
        wb = Workbook()
        ws = wb.active
        ws.title = f"均线观测_{date}"
        ws.append(headers)
        for c in ws[1]:
            c.font = Font(bold=True)
            c.alignment = Alignment(horizontal="center")
        for row in flat:
            ws.append([row[h] for h in headers])
        for col in ws.columns:
            width = max((len(str(c.value)) for c in col if c.value is not None), default=8)
            ws.column_dimensions[col[0].column_letter].width = min(max(width + 2, 8), 24)
        buf = _io.BytesIO()
        wb.save(buf)
        # RFC 5987：HTTP 头只能含 latin-1，中文文件名必须用 filename* 编码，
        # 同时给一个 ASCII 兜底名（filename=），兼容旧浏览器。
        ascii_name = f"ma_observation_{date}.xlsx"
        utf8_name = _urlquote(f"均线观测_{date}.xlsx", safe="")
        return Response(
            buf.getvalue(),
            mimetype="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={"Content-Disposition": f"attachment; filename={ascii_name}; filename*=UTF-8''{utf8_name}"},
        )

    # 默认 CSV（带 UTF-8 BOM，Excel 直接打开中文不乱码）
    import csv as _csv
    import io as _io
    buf = _io.StringIO()
    w = _csv.DictWriter(buf, fieldnames=headers)
    w.writeheader()
    for row in flat:
        w.writerow(row)
    ascii_name = f"ma_observation_{date}.csv"
    utf8_name = _urlquote(f"均线观测_{date}.csv", safe="")
    return Response(
        "\ufeff" + buf.getvalue(),
        mimetype="text/csv; charset=utf-8",
        headers={"Content-Disposition": f"attachment; filename={ascii_name}; filename*=UTF-8''{utf8_name}"},
    )


# ----------------------------------------------------------------- 可视化图表数据
@app.route("/api/series")
def api_series():
    """单标的近 60 日 现价/MA/偏离率 序列 + 穿越点，供结果页趋势图使用。

    ?code=CODE（必填）  ?date=YYYY-MM-DD（默认最新）  ?n=60
    """
    code = request.args.get("code")
    date = request.args.get("date") or snapshot.latest_date()
    try:
        n = max(10, min(120, int(request.args.get("n", 60))))
    except (TypeError, ValueError):
        n = 60
    if not code or not date:
        return jsonify(ok=False, error="缺少 code 或 date"), 400
    pts = snapshot.series_for_code(code, date, n=n)
    if not pts:
        return jsonify(ok=False, error="该标的无历史数据"), 404
    watchlist = pipeline.load_watchlist()
    ma_window = watchlist.get("config", {}).get("ma_window", 20)
    return jsonify(ok=True, code=code, date=date, ma_window=ma_window, points=pts)


@app.route("/api/deviation_hist")
def api_dev_hist():
    """当日全市场偏离率分布（直方图数据），供结果页顶部分布图使用。

    ?date=YYYY-MM-DD（默认最新）
    """
    date = request.args.get("date") or snapshot.latest_date()
    if not date:
        return jsonify(ok=False, error="暂无数据，请先获取数据"), 400
    hist = snapshot.deviation_hist(date)
    return jsonify(ok=True, date=date, **hist)


# ----------------------------------------------------------------- 启动
def _open_browser():
    webbrowser.open("http://127.0.0.1:5000")




# ----------------------------------------------------------------- 数据源健康检查
@app.route("/health")
def health():
    stats = datasource.get_source_health()
    items = sorted(stats.items(), key=lambda x: x[1]["rate"])
    return render_template("health.html", stats=items, now=datetime.now().isoformat(timespec="seconds"))
if __name__ == "__main__":
    if not os.environ.get("WERKZEUG_RUN_MAIN"):
        threading.Timer(1.0, _open_browser).start()
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
