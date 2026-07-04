#!/usr/bin/env python3
"""给 result.html 加 Chart.js 偏离率分布图（从表格读数据，不依赖后端改）。"""
with open("src/templates/result.html", "r", encoding="utf-8") as f:
    content = f.read()

# 1. 在 </body> 前加 Chart.js CDN + 渲染脚本
chart_block = """
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.7/dist/chart.umd.min.js"></script>
<script>
document.addEventListener('DOMContentLoaded', function() {
  // 遍历每个 .card 里的表格，提取偏离率数据画直方图
  var cards = document.querySelectorAll('.card');
  cards.forEach(function(card, idx) {
    var table = card.querySelector('table');
    if (!table) return;
    // 提取偏离率数据
    var deviations = [];
    var rows = table.querySelectorAll('tbody tr');
    rows.forEach(function(tr) {
      var devTd = tr.querySelector('td.dev');
      if (!devTd) return;
      var text = devTd.textContent || devTd.innerText || '';
      var val = parseFloat(text.replace('%',''));
      if (!isNaN(val)) deviations.push(val);
    });
    if (deviations.length === 0) return;

    // 创建 canvas
    var wrap = document.createElement('div');
    wrap.style.cssText = 'max-width:480px;margin:12px auto 18px;padding:12px 16px;background:#f0f4fc;border-radius:10px;';
    var title = document.createElement('h4');
    title.style.cssText = 'margin:0 0 8px;font-size:13px;color:#555;text-align:center;';
    title.textContent = '偏离率分布（共 ' + deviations.length + ' 只）';
    wrap.appendChild(title);
    var canvas = document.createElement('canvas');
    canvas.id = 'chart-' + idx;
    canvas.height = 200;
    wrap.appendChild(canvas);
    // 插入到表格前面
    table.parentNode.insertBefore(wrap, table);

    // 分箱统计
    var bins = [-Infinity, -10, -5, -2, 0, 2, 5, 10, Infinity];
    var labels = ['< -10%', '-10~-5%', '-5~-2%', '-2~0%', '0~2%', '2~5%', '5~10%', '> 10%'];
    var counts = new Array(bins.length - 1).fill(0);
    deviations.forEach(function(d) {
      for (var i = 0; i < bins.length - 1; i++) {
        if (d < bins[i+1]) { counts[i]++; break; }
      }
    });
    var colors = counts.map(function(c, i) {
      return c === 0 ? '#e5e7eb' : (i < 4 ? '#ef4444' : (i < 6 ? '#f59e0b' : '#22c55e'));
    });
    new Chart(canvas, {
      type: 'bar',
      data: { labels: labels, datasets: [{ data: counts, backgroundColor: colors, maxBarThickness: 48 }] },
      options: {
        responsive: true, maintainAspectRatio: false,
        plugins: { legend: { display: false }, tooltip: { callbacks: { label: function(c) { return c.parsed.y + ' 只'; } } },
        scales: { y: { beginAtZero: true, ticks: { stepSize: 1 }, grid: { display: false } }, x: { grid: { display: false }, ticks: { font: { size: 11 } } }
      }
    });
  });
});
</script>
"""

if "</body>" in content:
    content = content.replace("</body>", chart_block + "</body>")
    print("[OK] 已加 Chart.js 图表脚本")
else:
    print("[WARN] 未找到 </body>")

with open("src/templates/result.html", "w", encoding="utf-8") as f:
    f.write(content)

print("[DONE] 可视化图表完成！启动 Flask 后刷新结果页即可看到每个分组的偏离率分布直方图。")
