r"""每日定时跑数脚本（可挂到 Windows 任务计划程序，每个交易日收盘后执行）。

用法：
    ..\backtest\.venv\Scripts\python.exe run_daily.py
执行后会拉取最新行情、计算、并把当日快照写入 data/snapshots.db；
之后在网页结果页即可看到当天数据。无需常驻进程。
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))

import pipeline  # noqa: E402

if __name__ == "__main__":
    # 使用"全部重新抓取"模式，确保数据是最新收盘价
    pipeline.run(force_all=True)
