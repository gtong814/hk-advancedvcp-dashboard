#!/usr/bin/env python3
"""
港股（HK）VCP × RS 每日盤後 GitHub Pages 靜態儀表板生成器
- 數據來源：透過 MCP stdio 呼叫 `uvx stockscreen-mcp`
- 輸出產物：dist/index.html（互動儀表板）與 dist/data.json
- 可選通知：若設定 TELEGRAM_BOT_TOKEN 與 TELEGRAM_CHAT_ID，自動推送精簡摘要與網頁連結
"""

import argparse
import asyncio
import html
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

# ==============================================================================
# 1. 策略與風控參數（可依個人需求調整）
# ==============================================================================
CONFIG = {
    "MARKET": "HK",
    "MIN_PRICE_HKD": 2.0,              # 剔除 2 港元以下細價股
    "MIN_TURNOVER_HKD": 20_000_000,    # 最低日成交額 2,000 萬港元（若快照提供此欄位）
    "MAX_DIST_52W_HIGH_PCT": 25.0,     # 距離 52 週高點不超過 25%
    "RS_GREEN": 80.0,                  # 綠燈 RS 門檻
    "RS_YELLOW": 85.0,                 # 黃燈收緊 RS 門檻
    "TOP_GROUP_GREEN": 20,             # 綠燈強勢行業前 20 名
    "TOP_GROUP_YELLOW": 15,            # 黃燈收緊至行業前 15 名
    "BREAKOUT_VOL_RATIO": 1.5,         # B 類放量突破：量比門檻
    "BREAKOUT_MIN_CHG_PCT": 2.0,       # B 類單日最小升幅
    "BREAKOUT_MAX_CHG_PCT": 12.0,      # B 類單日最大升幅（避免過度乖離追高）
    "TIGHT_MAX_ABS_CHG_PCT": 3.0,      # A 類蓄勢期單日溫和波動上限
    "TELEGRAM_TOP_N": 5,               # Telegram 每類只推送前 5 隻（網頁版會顯示完整清單）
}

TOOL_CANDIDATES = {
    "breadth": ["market_breadth", "breadth_snapshot", "market_overview", "market_health", "breadth"],
    "groups": ["group_rankings", "industry_groups", "groups"],
    "screen": ["run_screen", "screen_stocks", "screen", "find_candidates"],
}


# ==============================================================================
# 2. 工具函式與資料清洗
# ==============================================================================
def to_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return float(val)
    if isinstance(val, str):
        cleaned = val.strip().replace("%", "").replace(",", "").replace("HK$", "")
        try:
            return float(cleaned)
        except ValueError:
            return None
    return None


def pick(data: Dict[str, Any], keys: List[str], default: Any = None) -> Any:
    for k in keys:
        if k in data and data[k] is not None:
            return data[k]
    return default


def to_tv_symbol(symbol: str) -> str:
    """將 0700.HK / 09880.HK 轉為 TradingView 格式 HKEX:700 / HKEX:9880"""
    s = symbol.strip().upper()
    m = re.match(r"^0*(\d+)\.HK$", s)
    if m:
        return f"HKEX:{m.group(1)}"
    return s


def parse_mcp_result(result: Any) -> Any:
    texts = [getattr(item, "text", "") for item in getattr(result, "content", []) if getattr(item, "text", "")]
    raw = "\n".join(texts).strip()
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {"raw_text": raw}


def extract_list(payload: Any, list_keys: List[str]) -> List[Dict[str, Any]]:
    if isinstance(payload, list):
        return [x for x in payload if isinstance(x, dict)]
    if isinstance(payload, dict):
        for k in list_keys:
            val = payload.get(k)
            if isinstance(val, list):
                return [x for x in val if isinstance(x, dict)]
        for wrapper in ("facts", "data", "result"):
            sub = payload.get(wrapper)
            if isinstance(sub, dict):
                for k in list_keys:
                    val = sub.get(k)
                    if isinstance(val, list):
                        return [x for x in val if isinstance(x, dict)]
            elif isinstance(sub, list):
                return [x for x in sub if isinstance(x, dict)]
    return []


def match_tool_name(available_tools: Dict[str, Any], candidates: List[str]) -> Optional[str]:
    for name in candidates:
        if name in available_tools:
            return name
    for name in available_tools:
        low = name.lower()
        for c in candidates:
            if c.split("_")[0] in low:
                return name
    return None


def build_args(schema: Dict[str, Any], desired: Dict[str, Any]) -> Dict[str, Any]:
    props = schema.get("properties", {}) if isinstance(schema, dict) else {}
    return {k: v for k, v in desired.items() if k in props}


# ==============================================================================
# 3. 呼叫 stockscreen-mcp 拉取港股快照
# ==============================================================================
async def inspect_mcp_tools() -> None:
    params = StdioServerParameters(command="uvx", args=["stockscreen-mcp"])
    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools_resp = await session.list_tools()
            print(f"偵測到 {len(tools_resp.tools)} 個 MCP 工具：\n")
            for t in tools_resp.tools:
                print(f"- {t.name}: {t.description}")
                print(f"  Schema: {json.dumps(t.inputSchema, ensure_ascii=False)}\n")


async def fetch_hk_snapshot() -> Dict[str, Any]:
    params = StdioServerParameters(command="uvx", args=["stockscreen-mcp"])
    data: Dict[str, Any] = {"breadth": {}, "groups": {}, "screens": {}}

    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools_resp = await session.list_tools()
            tool_map = {t.name: t.inputSchema for t in tools_resp.tools}

            breadth_tool = match_tool_name(tool_map, TOOL_CANDIDATES["breadth"])
            if breadth_tool:
                args = build_args(tool_map[breadth_tool], {"market": CONFIG["MARKET"], "days": 5})
                data["breadth"] = parse_mcp_result(await session.call_tool(breadth_tool, arguments=args))

            groups_tool = match_tool_name(tool_map, TOOL_CANDIDATES["groups"])
            if groups_tool:
                args = build_args(tool_map[groups_tool], {"market": CONFIG["MARKET"], "limit": 30})
                data["groups"] = parse_mcp_result(await session.call_tool(groups_tool, arguments=args))

            screen_tool = match_tool_name(tool_map, TOOL_CANDIDATES["screen"])
            if screen_tool:
                for strategy in ("minervini", "canslim", "volume_breakthrough"):
                    desired = {
                        "market": CONFIG["MARKET"],
                        "screen": strategy,
                        "preset": strategy,
                        "strategy": strategy,
                        "limit": 100,
                    }
                    args = build_args(tool_map[screen_tool], desired)
                    try:
                        parsed = parse_mcp_result(await session.call_tool(screen_tool, arguments=args))
                        if parsed:
                            data["screens"][strategy] = parsed
                    except Exception:
                        continue

    return data


# ==============================================================================
# 4. 核心運算：市場寬度紅綠燈 + 港股排雷與 VCP/RS 分層
# ==============================================================================
def evaluate_breadth_gate(breadth_payload: Any) -> Dict[str, Any]:
    records = extract_list(breadth_payload, ["snapshots", "history", "rows", "items"])
    latest = records[0] if records else (
        breadth_payload.get("facts", breadth_payload) if isinstance(breadth_payload, dict) else {}
    )
    if not isinstance(latest, dict):
        latest = {}

    as_of_date = str(pick(latest, ["date", "as_of_date", "trading_date", "updated_at"], "未知日期"))[:10]
    t2108 = to_float(pick(latest, ["t2108", "pct_above_40ma", "above_40ma_pct", "pct_above_50ma"]))
    new_highs = to_float(pick(latest, ["new_highs", "nh", "highs_52w"]))
    new_lows = to_float(pick(latest, ["new_lows", "nl", "lows_52w"]))
    advances = to_float(pick(latest, ["advances", "adv", "up_4pct", "up_stocks"]))
    declines = to_float(pick(latest, ["declines", "dec", "down_4pct", "down_stocks"]))
    regime = str(pick(latest, ["regime", "market_regime", "health", "stance", "exposure_label"], "")).lower()

    score = 0
    reasons: List[str] = []

    if new_highs is not None and new_lows is not None:
        if new_highs > new_lows * 1.5:
            score += 2
            reasons.append(f"新高 ({int(new_highs)}) 顯著壓制新低 ({int(new_lows)})")
        elif new_lows > new_highs * 1.5:
            score -= 2
            reasons.append(f"新低 ({int(new_lows)}) 明顯多於新高 ({int(new_highs)})")
        else:
            reasons.append(f"新高／新低拉鋸 ({int(new_highs)} / {int(new_lows)})")

    if advances is not None and declines is not None and (advances + declines) > 0:
        adv_ratio = advances / (advances + declines)
        if adv_ratio >= 0.58:
            score += 1
            reasons.append(f"上升家數佔優 ({adv_ratio * 100:.0f}%)")
        elif adv_ratio <= 0.42:
            score -= 1
            reasons.append(f"下跌家數主導 ({(1 - adv_ratio) * 100:.0f}%)")

    if t2108 is not None:
        if 40 <= t2108 <= 75:
            score += 1
            reasons.append(f"均線上方佔比健康 ({t2108:.1f}%)")
        elif t2108 < 30:
            score -= 1
            reasons.append(f"均線上方佔比偏弱 ({t2108:.1f}%)")

    if any(k in regime for k in ("bull", "risk_on", "healthy", "confirmed")):
        score += 1
    elif any(k in regime for k in ("bear", "risk_off", "correction", "defensive")):
        score -= 2

    if score >= 2:
        status, label, action = "GREEN", "綠燈｜寬度擴張・積極進攻", "正常執行 VCP 突破與 RS 強勢股篩選"
    elif score <= -2:
        status, label, action = "RED", "紅燈｜寬度惡化・嚴格風控", "暫停追高突破，切換為逆勢 RS 抗跌觀察池"
    else:
        status, label, action = "YELLOW", "黃燈｜寬度分化・精選防禦", "收緊門檻至行業前 15 名且 RS ≥ 85"

    return {
        "status": status,
        "label": label,
        "action": action,
        "date": as_of_date,
        "t2108": t2108,
        "new_highs": int(new_highs) if new_highs is not None else None,
        "new_lows": int(new_lows) if new_lows is not None else None,
        "advances": int(advances) if advances is not None else None,
        "declines": int(declines) if declines is not None else None,
        "reasons": reasons or ["部分寬度細項快照未提供，採預設審慎姿態"],
    }


def extract_top_groups(groups_payload: Any) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    rows = extract_list(groups_payload, ["groups", "rankings", "items", "rows"])
    group_rank_map: Dict[str, int] = {}
    parsed_groups: List[Dict[str, Any]] = []

    for idx, row in enumerate(rows, start=1):
        name = str(pick(row, ["industry_group", "group", "name", "sector"], "")).strip()
        rank = to_float(pick(row, ["rank", "current_rank", "group_rank"]))
        rank_int = int(rank) if rank is not None else idx
        chg_1w = to_float(pick(row, ["rank_change_1w", "change_1w", "delta_1w", "rs_1w"]))
        rs_score = to_float(pick(row, ["rs_score", "rs", "score"]))
        if name:
            group_rank_map[name.lower()] = rank_int
            parsed_groups.append({
                "name": name,
                "rank": rank_int,
                "chg_1w": chg_1w,
                "rs_score": rs_score,
            })

    parsed_groups.sort(key=lambda x: x["rank"])
    return parsed_groups[:15], group_rank_map


def filter_and_classify_stocks(
    screens_payload: Dict[str, Any],
    group_rank_map: Dict[str, int],
    gate_status: str,
) -> Dict[str, List[Dict[str, Any]]]:
    merged: Dict[str, Dict[str, Any]] = {}

    for strategy_name, payload in screens_payload.items():
        rows = extract_list(payload, ["stocks", "candidates", "results", "matches", "items", "rows"])
        for row in rows:
            symbol = str(pick(row, ["symbol", "ticker", "code"], "")).strip().upper()
            if not symbol:
                continue
            if symbol not in merged:
                merged[symbol] = dict(row)
                merged[symbol]["_matched_screens"] = [strategy_name]
            elif strategy_name not in merged[symbol]["_matched_screens"]:
                merged[symbol]["_matched_screens"].append(strategy_name)

    rs_min = CONFIG["RS_GREEN"] if gate_status == "GREEN" else CONFIG["RS_YELLOW"]
    top_group_max = CONFIG["TOP_GROUP_GREEN"] if gate_status == "GREEN" else CONFIG["TOP_GROUP_YELLOW"]

    bucket_a: List[Dict[str, Any]] = []
    bucket_b: List[Dict[str, Any]] = []
    defensive: List[Dict[str, Any]] = []
    all_qualified: List[Dict[str, Any]] = []

    for symbol, row in merged.items():
        price = to_float(pick(row, ["price", "close", "last_price"]))
        turnover = to_float(pick(row, ["turnover", "dollar_volume", "avg_dollar_volume", "amount"]))
        rs = to_float(pick(row, ["rs_rating", "rs", "rs_score", "relative_strength"]))
        score = to_float(pick(row, ["composite_score", "score", "minervini_score", "rating"])) or 0.0
        chg_1d = to_float(pick(row, ["change_1d", "pct_change", "change_pct", "return_1d"]))
        vol_ratio = to_float(pick(row, ["volume_ratio", "rel_volume", "rvol"]))
        dist_high = to_float(pick(row, ["pct_from_52w_high", "dist_from_high", "off_high_pct"]))
        stage = to_float(pick(row, ["stage", "weinstein_stage"]))

        group_name = str(pick(row, ["industry_group", "industry", "group", "sector"], "未知行業")).strip()
        group_rank = to_float(pick(row, ["group_rank", "industry_rank"]))
        if group_rank is None and group_name.lower() in group_rank_map:
            group_rank = float(group_rank_map[group_name.lower()])

        # 港股流動性與結構排雷
        if price is not None and price < CONFIG["MIN_PRICE_HKD"]:
            continue
        if turnover is not None and turnover < CONFIG["MIN_TURNOVER_HKD"]:
            continue
        if stage is not None and int(stage) != 2:
            continue
        if dist_high is not None and abs(dist_high) > CONFIG["MAX_DIST_52W_HIGH_PCT"]:
            continue
        if rs is not None and rs < rs_min:
            continue
        if group_rank is not None and group_rank > top_group_max and gate_status != "RED":
            continue

        item = {
            "symbol": symbol,
            "tv_symbol": to_tv_symbol(symbol),
            "name": str(pick(row, ["name", "company_name"], ""))[:24],
            "price": round(price, 3) if price is not None else None,
            "rs": round(rs, 1) if rs is not None else None,
            "score": round(score, 1),
            "chg_1d": round(chg_1d, 2) if chg_1d is not None else None,
            "vol_ratio": round(vol_ratio, 2) if vol_ratio is not None else None,
            "dist_high": round(abs(dist_high), 1) if dist_high is not None else None,
            "group": group_name,
            "group_rank": int(group_rank) if group_rank is not None else None,
            "screens": row["_matched_screens"],
            "bucket": "ALL",
        }

        all_qualified.append(item)

        if (rs is None or rs >= 85) and (chg_1d is None or chg_1d >= -2.0):
            defensive.append({**item, "bucket": "DEFENSIVE"})

        is_breakout = (
            (vol_ratio is not None and vol_ratio >= CONFIG["BREAKOUT_VOL_RATIO"])
            and (chg_1d is not None and CONFIG["BREAKOUT_MIN_CHG_PCT"] <= chg_1d <= CONFIG["BREAKOUT_MAX_CHG_PCT"])
        ) or ("volume_breakthrough" in item["screens"])

        is_tight_vcp = (
            (chg_1d is None or abs(chg_1d) <= CONFIG["TIGHT_MAX_ABS_CHG_PCT"])
            and (vol_ratio is None or vol_ratio < CONFIG["BREAKOUT_VOL_RATIO"])
        )

        if is_breakout:
            bucket_b.append({**item, "bucket": "B"})
        elif is_tight_vcp:
            bucket_a.append({**item, "bucket": "A"})

    sort_key = lambda x: (len(x["screens"]), x["rs"] or 0.0, x["score"])
    for lst in (bucket_a, bucket_b, defensive, all_qualified):
        lst.sort(key=sort_key, reverse=True)

    return {
        "bucket_a": bucket_a,
        "bucket_b": bucket_b,
        "defensive": defensive,
        "all_qualified": all_qualified,
    }


# ==============================================================================
# 5. 靜態互動儀表板 HTML 模板（綠升紅跌配色、零外部依賴）
# ==============================================================================
HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-HK">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>港股 VCP × RS 盤後篩選儀表板</title>
  <style>
    :root {
      --bg: #0b1120;
      --panel: #111827;
      --panel-2: #1e293b;
      --border: #263248;
      --text: #f1f5f9;
      --muted: #94a3b8;
      /* 綠升紅跌配色 */
      --up: #10b981;
      --up-bg: rgba(16, 185, 129, 0.14);
      --down: #ef4444;
      --down-bg: rgba(239, 68, 68, 0.14);
      --warn: #f59e0b;
      --warn-bg: rgba(245, 158, 11, 0.15);
      --accent: #38bdf8;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang HK", "Microsoft JhengHei", sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    .container { max-width: 1380px; margin: 0 auto; padding: 20px 18px 48px; }
    header {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 14px; padding-bottom: 18px; border-bottom: 1px solid var(--border);
    }
    .title-block h1 { margin: 0; font-size: 1.45rem; letter-spacing: 0.3px; }
    .meta { color: var(--muted); font-size: 0.85rem; margin-top: 4px; }
    .gate-pill {
      padding: 8px 14px; border-radius: 999px; font-weight: 700; font-size: 0.92rem;
      border: 1px solid transparent; display: inline-flex; align-items: center; gap: 8px;
    }
    .gate-GREEN { background: var(--up-bg); color: var(--up); border-color: rgba(16,185,129,0.4); }
    .gate-YELLOW { background: var(--warn-bg); color: var(--warn); border-color: rgba(245,158,11,0.4); }
    .gate-RED { background: var(--down-bg); color: var(--down); border-color: rgba(239,68,68,0.4); }

    .kpi-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 14px; margin: 18px 0 22px;
    }
    .card {
      background: var(--panel); border: 1px solid var(--border);
      border-radius: 12px; padding: 15px 16px;
    }
    .kpi-label { color: var(--muted); font-size: 0.8rem; }
    .kpi-value { font-size: 1.45rem; font-weight: 700; margin-top: 4px; }
    .kpi-sub { color: var(--muted); font-size: 0.8rem; margin-top: 4px; }

    .main-grid {
      display: grid; grid-template-columns: 1fr 330px; gap: 18px; align-items: start;
    }
    @media (max-width: 1024px) { .main-grid { grid-template-columns: 1fr; } }

    .toolbar {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 10px; margin-bottom: 14px;
    }
    .tabs { display: flex; flex-wrap: wrap; gap: 8px; }
    .tab-btn {
      background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
      border-radius: 8px; padding: 7px 12px; font-size: 0.86rem; cursor: pointer; font-weight: 600;
    }
    .tab-btn.active { background: var(--accent); color: #082f49; border-color: var(--accent); }
    .actions { display: flex; gap: 8px; align-items: center; }
    .search-input {
      background: var(--panel-2); border: 1px solid var(--border); color: var(--text);
      padding: 7px 11px; border-radius: 8px; font-size: 0.86rem; width: 180px;
    }
    .copy-btn {
      background: var(--panel-2); color: var(--text); border: 1px solid var(--border);
      padding: 7px 12px; border-radius: 8px; font-size: 0.84rem; cursor: pointer; font-weight: 600;
    }
    .copy-btn:hover { border-color: var(--accent); color: var(--accent); }

    .table-wrap { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 0.88rem; }
    th, td { padding: 10px 10px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; }
    th {
      color: var(--muted); font-weight: 600; font-size: 0.78rem;
      cursor: pointer; user-select: none;
    }
    th:hover { color: var(--text); }
    tr:hover td { background: rgba(148, 163, 184, 0.05); }

    .ticker-link {
      color: var(--accent); text-decoration: none; font-weight: 700;
    }
    .ticker-link:hover { text-decoration: underline; }
    .stock-name { color: var(--muted); font-size: 0.8rem; display: block; max-width: 140px; overflow: hidden; text-overflow: ellipsis; }
    .up { color: var(--up); font-weight: 600; }
    .down { color: var(--down); font-weight: 600; }
    .badge {
      display: inline-block; padding: 2px 7px; border-radius: 6px; font-size: 0.75rem;
      background: var(--panel-2); border: 1px solid var(--border); color: var(--text); margin-right: 4px;
    }
    .group-row {
      display: flex; justify-content: space-between; align-items: center;
      padding: 9px 0; border-bottom: 1px solid var(--border); font-size: 0.86rem;
    }
    .group-row:last-child { border-bottom: none; }
    .rank-num {
      display: inline-block; width: 28px; color: var(--muted); font-weight: 700;
    }
    .empty-state {
      text-align: center; padding: 36px 12px; color: var(--muted); font-size: 0.92rem;
    }
    footer {
      margin-top: 28px; color: var(--muted); font-size: 0.8rem;
      display: flex; flex-wrap: wrap; justify-content: space-between; gap: 8px;
    }
  </style>
</head>
<body>
  <div class="container">
    <header>
      <div class="title-block">
        <h1>港股 (HK) VCP × RS 盤後篩選儀表板</h1>
        <div class="meta" id="metaLine">載入中...</div>
      </div>
      <div id="gatePill" class="gate-pill"></div>
    </header>

    <section class="kpi-grid" id="kpiGrid"></section>

    <div class="main-grid">
      <section class="card">
        <div class="toolbar">
          <div class="tabs" id="tabs"></div>
          <div class="actions">
            <input id="searchBox" class="search-input" type="text" placeholder="搜尋代碼／名稱／板塊..." />
            <button id="copyTvBtn" class="copy-btn" type="button">複製 TradingView 清單</button>
          </div>
        </div>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th data-key="symbol">標的</th>
                <th data-key="price">現價 (HK$)</th>
                <th data-key="chg_1d">單日升跌</th>
                <th data-key="rs">RS 評級</th>
                <th data-key="score">綜合評分</th>
                <th data-key="vol_ratio">量比</th>
                <th data-key="dist_high">距 52W 高點</th>
                <th data-key="group_rank">所屬行業板塊</th>
                <th>命中策略</th>
              </tr>
            </thead>
            <tbody id="stockTbody"></tbody>
          </table>
        </div>
      </section>

      <aside class="card">
        <h3 style="margin:0 0 10px;font-size:1rem;">強勢行業板塊 Top 15</h3>
        <div id="groupsList"></div>
      </aside>
    </div>

    <footer>
      <div id="filterNote"></div>
      <div>數據來源：xang1234/stock-screener (stockscreen-mcp) ｜ 配色：綠升紅跌 ｜ 點擊代碼直達 TradingView</div>
    </footer>
  </div>

  <script>
    const DATA = /*__DASHBOARD_DATA__*/;

    function esc(s) {
      return String(s ?? "").replace(/[&<>"']/g, m => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
    }

    const gate = DATA.gate;
    const defaultTab = gate.status === "RED" ? "defensive" : "bucket_a";
    let activeTab = defaultTab;
    let sortKey = "rs";
    let sortAsc = false;

    const TAB_META = [
      { id: "bucket_a", label: "A 類：VCP 縮量蓄勢" },
      { id: "bucket_b", label: "B 類：RS 放量突破" },
      { id: "defensive", label: "逆勢 RS 抗跌池" },
      { id: "all_qualified", label: "全部合資格標的" }
    ];

    function renderHeaderAndKpis() {
      document.getElementById("metaLine").textContent =
        `數據交易日：${gate.date} ｜ 系統更新：${DATA.generated_at_hkt}`;

      const pill = document.getElementById("gatePill");
      pill.className = `gate-pill gate-${gate.status}`;
      pill.textContent = gate.label;

      const nhnl = (gate.new_highs !== null && gate.new_lows !== null)
        ? `<span class="up">${gate.new_highs}</span> / <span class="down">${gate.new_lows}</span>`
        : "快照未提供";

      const advDec = (gate.advances !== null && gate.declines !== null)
        ? `<span class="up">${gate.advances}</span> / <span class="down">${gate.declines}</span>`
        : "快照未提供";

      const t2108Str = gate.t2108 !== null ? `${gate.t2108.toFixed(1)}%` : "快照未提供";

      document.getElementById("kpiGrid").innerHTML = `
        <div class="card">
          <div class="kpi-label">操作姿態與依據</div>
          <div class="kpi-value" style="font-size:1.02rem;line-height:1.4;">${esc(gate.action)}</div>
          <div class="kpi-sub">${esc(gate.reasons.join("；"))}</div>
        </div>
        <div class="card">
          <div class="kpi-label">均線上方佔比 (T2108)</div>
          <div class="kpi-value">${t2108Str}</div>
          <div class="kpi-sub">健康參考區間：40% – 75%</div>
        </div>
        <div class="card">
          <div class="kpi-label">52 週新高 / 新低</div>
          <div class="kpi-value">${nhnl}</div>
          <div class="kpi-sub">綠：創新高 ｜ 紅：創新低</div>
        </div>
        <div class="card">
          <div class="kpi-label">上升 / 下跌家數</div>
          <div class="kpi-value">${advDec}</div>
          <div class="kpi-sub">篩選通過總數：${DATA.buckets.all_qualified.length} 隻</div>
        </div>
      `;

      const cfg = DATA.config;
      document.getElementById("filterNote").textContent =
        `過濾門檻：股價 ≥ HK$${cfg.MIN_PRICE_HKD} ｜ 成交額 ≥ ${(cfg.MIN_TURNOVER_HKD / 1e6).toFixed(0)}M ｜ 距 52W 高點 ≤ ${cfg.MAX_DIST_52W_HIGH_PCT}%`;
    }

    function renderGroups() {
      const container = document.getElementById("groupsList");
      if (!DATA.top_groups.length) {
        container.innerHTML = `<div class="empty-state">快照未提供行業排名數據</div>`;
        return;
      }
      container.innerHTML = DATA.top_groups.map(g => {
        let chgHtml = `<span style="color:var(--muted)">-</span>`;
        if (g.chg_1w !== null && g.chg_1w !== undefined) {
          const cls = g.chg_1w > 0 ? "up" : (g.chg_1w < 0 ? "down" : "");
          const sign = g.chg_1w > 0 ? "+" : "";
          chgHtml = `<span class="${cls}">1W ${sign}${g.chg_1w}</span>`;
        }
        return `
          <div class="group-row">
            <div><span class="rank-num">#${g.rank}</span>${esc(g.name)}</div>
            <div>${chgHtml}</div>
          </div>
        `;
      }).join("");
    }

    function renderTabs() {
      const tabsEl = document.getElementById("tabs");
      tabsEl.innerHTML = TAB_META.map(t => {
        const count = (DATA.buckets[t.id] || []).length;
        const active = t.id === activeTab ? "active" : "";
        return `<button class="tab-btn ${active}" data-tab="${t.id}">${t.label} (${count})</button>`;
      }).join("");

      tabsEl.querySelectorAll(".tab-btn").forEach(btn => {
        btn.addEventListener("click", () => {
          activeTab = btn.dataset.tab;
          renderTabs();
          renderTable();
        });
      });
    }

    function getFilteredRows() {
      const q = document.getElementById("searchBox").value.trim().toLowerCase();
      const rows = [...(DATA.buckets[activeTab] || [])];
      const filtered = q ? rows.filter(r =>
        r.symbol.toLowerCase().includes(q) ||
        (r.name || "").toLowerCase().includes(q) ||
        (r.group || "").toLowerCase().includes(q)
      ) : rows;

      filtered.sort((a, b) => {
        const va = a[sortKey];
        const vb = b[sortKey];
        if (va === null || va === undefined) return 1;
        if (vb === null || vb === undefined) return -1;
        if (typeof va === "string") return sortAsc ? va.localeCompare(vb) : vb.localeCompare(va);
        return sortAsc ? va - vb : vb - va;
      });
      return filtered;
    }

    function renderTable() {
      const tbody = document.getElementById("stockTbody");
      const rows = getFilteredRows();

      if (!rows.length) {
        tbody.innerHTML = `<tr><td colspan="9" class="empty-state">目前分頁無符合條件的港股標的</td></tr>`;
        return;
      }

      tbody.innerHTML = rows.map(r => {
        const chgCls = r.chg_1d > 0 ? "up" : (r.chg_1d < 0 ? "down" : "");
        const chgTxt = r.chg_1d !== null ? `${r.chg_1d > 0 ? "+" : ""}${r.chg_1d.toFixed(2)}%` : "-";
        const tvUrl = `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(r.tv_symbol)}`;
        const grpRank = r.group_rank !== null ? ` (#${r.group_rank})` : "";
        const screensHtml = (r.screens || []).map(s => `<span class="badge">${esc(s)}</span>`).join("");

        return `
          <tr>
            <td>
              <a class="ticker-link" href="${tvUrl}" target="_blank" rel="noopener">${esc(r.symbol)}</a>
              <span class="stock-name">${esc(r.name)}</span>
            </td>
            <td>${r.price !== null ? r.price.toFixed(2) : "-"}</td>
            <td class="${chgCls}">${chgTxt}</td>
            <td><strong>${r.rs !== null ? r.rs.toFixed(0) : "-"}</strong></td>
            <td>${r.score !== null ? r.score.toFixed(1) : "-"}</td>
            <td>${r.vol_ratio !== null ? r.vol_ratio.toFixed(2) + "x" : "-"}</td>
            <td>${r.dist_high !== null ? "-" + r.dist_high.toFixed(1) + "%" : "-"}</td>
            <td>${esc(r.group)}${grpRank}</td>
            <td>${screensHtml}</td>
          </tr>
        `;
      }).join("");
    }

    document.querySelectorAll("th[data-key]").forEach(th => {
      th.addEventListener("click", () => {
        const key = th.dataset.key;
        if (sortKey === key) {
          sortAsc = !sortAsc;
        } else {
          sortKey = key;
          sortAsc = key === "group_rank" || key === "dist_high" || key === "symbol";
        }
        renderTable();
      });
    });

    document.getElementById("searchBox").addEventListener("input", renderTable);

    document.getElementById("copyTvBtn").addEventListener("click", async () => {
      const list = getFilteredRows().map(r => r.tv_symbol).join(",");
      const btn = document.getElementById("copyTvBtn");
      if (!list) return;
      try {
        await navigator.clipboard.writeText(list);
        const orig = btn.textContent;
        btn.textContent = `已複製 ${getFilteredRows().length} 隻！`;
        setTimeout(() => (btn.textContent = orig), 1800);
      } catch {
        prompt("請手動複製以下 TradingView 清單：", list);
      }
    });

    renderHeaderAndKpis();
    renderGroups();
    renderTabs();
    renderTable();
  </script>
</body>
</html>
"""


def write_dashboard_files(payload: Dict[str, Any], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    # 避免資料中出現 </script> 破壞 HTML 結構
    safe_json = json.dumps(payload, ensure_ascii=False).replace("</", "<\\/")
    rendered_html = HTML_TEMPLATE.replace("/*__DASHBOARD_DATA__*/", safe_json)
    (out_dir / "index.html").write_text(rendered_html, encoding="utf-8")


# ==============================================================================
# 6. 可選 Telegram 摘要推送（附帶 GitHub Pages 儀表板連結）
# ==============================================================================
def build_telegram_summary(payload: Dict[str, Any], dashboard_url: str) -> str:
    gate = payload["gate"]
    buckets = payload["buckets"]
    top_n = CONFIG["TELEGRAM_TOP_N"]
    icon = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}.get(gate["status"], "🟡")

    lines = [
        f"📊 <b>港股 (HK) VCP × RS 盤後更新</b>",
        f"日期: <code>{html.escape(gate['date'])}</code>",
        f"門控: <b>{icon} {html.escape(gate['label'])}</b>",
        f"策略: {html.escape(gate['action'])}",
    ]

    if gate["status"] == "RED":
        picks = buckets["defensive"][:top_n]
        lines.append(f"\n<b>【逆勢 RS 抗跌觀察池（前 {len(picks)} 隻）】</b>")
    else:
        picks_a = buckets["bucket_a"][:top_n]
        picks_b = buckets["bucket_b"][:top_n]
        lines.append(f"\n<b>【A 類：VCP 蓄勢 ({len(buckets['bucket_a'])} 隻)】</b>")
        lines.extend(
            f"• <b>{html.escape(s['symbol'])}</b> {html.escape(s['name'])} (RS {s['rs'] or '-'})"
            for s in picks_a
        ) or lines.append("• 無符合標的")

        lines.append(f"\n<b>【B 類：RS 放量突破 ({len(buckets['bucket_b'])} 隻)】</b>")
        lines.extend(
            f"• <b>{html.escape(s['symbol'])}</b> {html.escape(s['name'])} (RS {s['rs'] or '-'})"
            for s in picks_b
        ) or lines.append("• 無符合標的")
        picks = None

    if picks is not None:
        if picks:
            lines.extend(
                f"• <b>{html.escape(s['symbol'])}</b> {html.escape(s['name'])} (RS {s['rs'] or '-'})"
                for s in picks
            )
        else:
            lines.append("• 無符合標的")

    if dashboard_url:
        lines.append(f"\n🔗 <a href=\"{html.escape(dashboard_url)}\">開啟完整互動儀表板</a>")

    return "\n".join(lines)


def send_telegram_if_configured(payload: Dict[str, Any], dashboard_url: str) -> None:
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not bot_token or not chat_id:
        print("未設定 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID，跳過 Telegram 推送。")
        return

    text = build_telegram_summary(payload, dashboard_url)
    resp = requests.post(
        f"https://api.telegram.org/bot{bot_token}/sendMessage",
        json={
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
        timeout=20,
    )
    resp.raise_for_status()
    print("Telegram 盤後摘要推送成功。")


# ==============================================================================
# 7. 主入口
# ==============================================================================
async def run_build(out_dir: Path, send_tg: bool) -> None:
    snapshot = await fetch_hk_snapshot()
    gate = evaluate_breadth_gate(snapshot["breadth"])
    top_groups, group_rank_map = extract_top_groups(snapshot["groups"])
    buckets = filter_and_classify_stocks(snapshot["screens"], group_rank_map, gate["status"])

    hkt_now = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M HKT")
    payload = {
        "generated_at_hkt": hkt_now,
        "config": CONFIG,
        "gate": gate,
        "top_groups": top_groups,
        "buckets": buckets,
    }

    write_dashboard_files(payload, out_dir)
    print(f"儀表板已建置完成：{out_dir / 'index.html'}（合資格共 {len(buckets['all_qualified'])} 隻）")

    if send_tg:
        dashboard_url = os.environ.get("DASHBOARD_URL", "").strip()
        send_telegram_if_configured(payload, dashboard_url)


def main() -> None:
    parser = argparse.ArgumentParser(description="建置港股 VCP × RS 靜態儀表板")
    parser.add_argument("--inspect", action="store_true", help="查看 stockscreen-mcp 工具結構")
    parser.add_argument("--out-dir", default="dist", help="輸出目錄（預設 dist）")
    parser.add_argument("--no-telegram", action="store_true", help="只建置網頁，不發送 Telegram")
    args = parser.parse_args()

    if args.inspect:
        asyncio.run(inspect_mcp_tools())
    else:
        asyncio.run(run_build(Path(args.out_dir), send_tg=not args.no_telegram))


if __name__ == "__main__":
    main()
