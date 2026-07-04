#!/usr/bin/env python3
"""给 moving-average-monitor 添加数据源健康检查功能。"""
import re

# 1. 修改 datasource.py：给 fetch_close_series 加统计
with open("src/datasource.py", "r", encoding="utf-8") as f:
    content = f.read()

# 在 fetch_close_series 函数里加统计
old = '''    try:
        return _ROUTER[source](fetch_id, **kwargs)
    except Exception as e:
        if allow_empty and "数据不足" in str(e):
            return pd.DataFrame()
        raise'''

new = '''    t0 = __import__("time").time()
    try:
        result = _ROUTER[source](fetch_id, **kwargs)
        ms = (__import__("time").time() - t0) * 1000
        _log_source(source, True, ms)
        return result
    except Exception as e:
        ms = (__import__("time").time() - t0) * 1000
        _log_source(source, False, ms, str(e)[:80])
        if allow_empty and "数据不足" in str(e):
            return pd.DataFrame()
        raise'''

if old in content:
    content = content.replace(old, new)
    print("[OK] datasource.py: fetch_close_series 已加统计")
else:
    print("[WARN] datasource.py: 未找到目标字符串，跳过")

# 在 datasource.py 末尾加统计函数和全局变量
if "_source_stats" not in content:
    content += '''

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
'''
    print("[OK] datasource.py: 已加 _source_stats 和统计函数")
else:
    print("[OK] datasource.py: 统计函数已存在")

with open("src/datasource.py", "w", encoding="utf-8") as f:
    f.write(content)

# 2. 修改 app.py：加 /health 路由
with open("src/app.py", "r", encoding="utf-8") as f:
    content = f.read()

# 加 /health 路由
health_route = '''

# ----------------------------------------------------------------- 数据源健康检查
@app.route("/health")
def health():
    stats = datasource.get_source_health()
    items = sorted(stats.items(), key=lambda x: x[1]["rate"])
    return render_template("health.html", stats=items, now=datetime.now().isoformat(timespec="seconds"))
'''

if "/health" not in content:
    # 在 if __name__ == "__main__": 之前插入
    content = content.replace(
        'if __name__ == "__main__":',
        health_route + 'if __name__ == "__main__":'
    )
    # 加 datetime import
    if "from datetime import datetime" not in content:
        content = content.replace(
            "import datetime as dt",
            "import datetime as dt\nfrom datetime import datetime"
        )
    print("[OK] app.py: 已加 /health 路由")
else:
    print("[OK] app.py: /health 路由已存在")

with open("src/app.py", "w", encoding="utf-8") as f:
    f.write(content)

# 3. 创建 health.html 模板
html = '''{% extends "base.html" %}
{% block title %}数据源健康检查 · 均线趋势观测{% endblock %}
{% block nav_health %}active{% endblock %}

{% block style %}
  .health-table { width:100%; border-collapse:collapse; margin:18px 0; }
  .health-table th { background:#f5f5f5; padding:8px 12px; text-align:left; font-size:13px; }
  .health-table td { padding:8px 12px; border-bottom:1px solid #eee; font-size:13px; }
  .health-table tr:hover { background:#fafafa; }
  .rate-bar { display:inline-block; height:8px; border-radius:4px; }
  .rate-good { background:#16a34a; }
  .rate-warn { background:#f59e0b; }
  .rate-bad  { background:#dc2626; }
  .badge-ok { background:#dcfce7; color:#16a34a; padding:2px 8px; border-radius:10px; font-size:12px; }
  .badge-err { background:#fee2e2; color:#dc2626; padding:2px 8px; border-radius:10px; font-size:12px; }
  .ts { font-size:11px; color:#888; }
{% endblock %}

{% block content %}
  <div class="card">
    <h2>数据源健康检查</h2>
    <p class="ts">更新时间：{{ now }}　<a href="/health">刷新</a></p>
    {% if not stats %}
      <p style="color:#888;">暂无数据。请先 <a href="/">获取数据</a>，运行后会自动记录各数据源状态。</p>
    {% else %}
      <table class="health-table">
        <thead>
          <tr>
            <th>数据源</th>
            <th>总调用</th>
            <th>成功</th>
            <th>失败</th>
            <th>成功率</th>
            <th>平均耗时(ms)</th>
            <th>最近成功</th>
            <th>最近失败</th>
            <th>最近错误</th>
          </tr>
        </thead>
        <tbody>
          {% for source, s in stats %}
          <tr>
            <td><b>{{ source }}</b></td>
            <td>{{ s.total }}</td>
            <td><span class="badge-ok">{{ s.ok }}</span></td>
            <td><span class="badge-err">{{ s.err }}</span></td>
            <td>
              <div class="rate-bar rate-{{ 'good' if s.rate>=80 else ('warn' if s.rate>=50 else 'bad') }}"
                   style="width:{{ s.rate }}%;min-width:4px;"></div>
              {{ s.rate }}%
            </td>
            <td>{{ s.avg_ms }}</td>
            <td class="ts">{{ s.last_ok or '—' }}</td>
            <td class="ts">{{ s.last_err or '—' }}</td>
            <td style="max-width:200px;overflow:hidden;text-overflow:ellipsis;color:#b00;">{{ s.last_err_msg or '—' }}</td>
          </tr>
          {% endfor %}
        </tbody>
      </table>
    {% endif %}
    <p style="color:#888;font-size:12px;">提示：成功率低于 50% 的数据源（红色条）需要检查网络或数据源可用性。</p>
  </div>
{% endblock %}
'''

with open("src/templates/health.html", "w", encoding="utf-8") as f:
    f.write(html)
print("[OK] 已创建 health.html 模板")

# 4. 修改 base.html 加导航链接
with open("src/templates/base.html", "r", encoding="utf-8") as f:
    content = f.read()

if "nav_health" not in content:
    content = content.replace(
        '''        <a href="/config" {% if nav_config %}class="active"{% endif %}>配置页</a>''',
        '''        <a href="/config" {% if nav_config %}class="active"{% endif %}>配置页</a>
        <a href="/health" {% if nav_health %}class="active"{% endif %}>数据源健康</a>'''
    )
    print("[OK] base.html: 已加导航链接")
else:
    print("[OK] base.html: 导航链接已存在")

with open("src/templates/base.html", "w", encoding="utf-8") as f:
    f.write(content)

print("\n[ALL DONE] 所有修改完成！")
print("   请运行 python src/app.py 然后访问 http://127.0.0.1:5000/health")
