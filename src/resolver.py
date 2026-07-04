"""标的解析/匹配（最小启发式版）。

【现状】配置清单 watchlist.json 已存好每个标的的 source/fetch_id，日常运行不需要解析。
本模块只为"配置页新增标的"提供一个**最佳猜测**：根据代码形态推断数据源与取数标识，
用户可在页面上再确认/修改。

【未来】真正稳健的匹配（多源名称↔代码目录缓存 + 模糊匹配 + 实拉验证 + 人工确认）留待后续，
设计已在讨论中确定，届时在此扩展 resolve() 即可，上层无需改动。
"""

from __future__ import annotations

# 海外指数：常见代码 → 东财全球指数中文名（fetch_id）。仅保留新浪全球指数实际支持的，
# 美股指数（道指/标普/纳指）新浪全球无、改走雅虎（见 _YF_ALIASES）。
_GLOBAL_ALIASES = {
    "KS11": "韩国KOSPI", "KOSPI": "韩国KOSPI", "TWII": "台湾加权",
    "N225": "日经225", "GDAXI": "德国DAX30", "FTSE": "英国富时100",
}
# 雅虎财经：境外指数现有免费源取不到时用（经本地代理）。常见美股指数别名 → 雅虎代码
_YF_ALIASES = {
    "DJIA": "^DJI", "DJI": "^DJI", "INX": "^GSPC", "SPX": "^GSPC", "GSPC": "^GSPC",
    "IXIC": "^IXIC", "NDX": "^NDX",
}
# 港股指数：常见代码/别名 → stock_hk_index_daily_em 符号（fetch_id）
_HK_ALIASES = {
    "HSI": "HSI", "HSCEI": "HSCEI", "HSTECH": "HSTECH", "HS2083": "HSTECH",
}
# 现货金银
_METAL_ALIASES = {
    "XAU": "XAU", "AUUSDO": "XAU", "AGUSDO": "XAG", "XAG": "XAG",
}


def em_prefix(code: str) -> str:
    """A股/中证指数代码 → 东财 stock_zh_index_daily_em 所需带前缀的 fetch_id。

    规则（实测）：399/395→sz；899→bj；H+数字（中证H码）→csi；纯数字 9 开头(931/932…)→csi；
    其余纯数字（000/…）→sh。已带前缀(sh/sz/bj/csi)则原样返回。
    """
    c = code.strip()
    low = c.lower()
    if low.startswith(("sh", "sz", "bj", "csi")):
        return c
    up = c.upper()
    if up.startswith(("399", "395")):
        return "sz" + c
    if up.startswith("899"):
        return "bj" + c
    if up[0] == "H" and up[1:].isdigit():
        return "csi" + c
    if c.isdigit():
        return ("csi" + c) if c[0] == "9" else ("sh" + c)
    return c


def guess(raw: str) -> dict:
    """对用户输入做最佳猜测，返回 {code, source, fetch_id, note}；无法判断时 source=None。"""
    code = (raw or "").strip()
    up = code.upper()
    if not code:
        return {"code": code, "source": None, "fetch_id": None, "note": "空输入"}

    if up in _GLOBAL_ALIASES:
        return _r(code, "global", _GLOBAL_ALIASES[up], "识别为海外指数")
    if up in _HK_ALIASES:
        return _r(code, "hk", _HK_ALIASES[up], "识别为港股指数")
    if up in _METAL_ALIASES:
        return _r(code, "foreign_metal", _METAL_ALIASES[up], "识别为现货金银")

    # 雅虎财经代码：^开头(指数,如 ^GSPC/^GDAXI)、含=(期货,如 GC=F)、或常见美股指数别名 → 走代理取雅虎
    if up in _YF_ALIASES:
        return _r(code, "yf", _YF_ALIASES[up], "识别为雅虎财经指数(经本地代理)")
    if code.startswith("^") or "=" in code:
        return _r(code, "yf", code, "识别为雅虎财经代码(经本地代理)")

    # 6 位数字 88 开头 → 同花顺板块，直连 bk_ 接口（代码即 fetch_id）
    if code.isdigit() and len(code) == 6 and code.startswith("88"):
        return _r(code, "ths_direct", code, "识别为同花顺板块(直连)；若 akshare 收录该板块名，也可改用 ths_industry/ths_concept")

    # 其余数字 / H 码 → A股/中证指数（东财）
    if code.isdigit() or (up[0] == "H" and up[1:].isdigit()) or low_prefixed(code):
        return _r(code, "em_index", em_prefix(code), "识别为A股/中证指数(东财)")

    # 纯字母（≤5）→ 多半是美股代码
    if up.isalpha() and len(up) <= 5:
        return _r(code, "us", up, "猜测为美股代码，请确认")

    return {"code": code, "source": None, "fetch_id": None,
            "note": "无法自动识别，请手动指定数据源与取数标识"}


def low_prefixed(code: str) -> bool:
    return code.strip().lower().startswith(("sh", "sz", "bj", "csi"))


def _r(code, source, fetch_id, note):
    return {"code": code, "source": source, "fetch_id": fetch_id, "note": note}
