#!/usr/bin/env python3
"""
港股（HK）VCP × RS 每日盤後 GitHub Pages 靜態儀表板生成器
- 數據來源：透過 MCP stdio 呼叫 `uvx stockscreen-mcp`，再以 `yfinance` 補抓近 60 日 OHLCV
- 相容性：同時支援新版 mcp SDK (input_schema) 與舊版 (inputSchema)
- 輸出產物：dist/index.html（互動儀表板）與 dist/data.json
- 可選通知：若設定 TELEGRAM_BOT_TOKEN 與 TELEGRAM_CHAT_ID，自動推送精簡摘要與網頁連結
"""

import argparse
import asyncio
import html
import json
import math
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests
import yfinance as yf
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

# ==============================================================================
# 1. 策略與風控參數（可依個人需求調整）
# ==============================================================================
CONFIG = {
    "MARKET": "HK",
    "MIN_PRICE_HKD": 2.0,              # 剔除 2 港元以下細價股
    "MIN_TURNOVER_HKD": 20_000_000,    # 最低日均成交額 2,000 萬港元（會由 yfinance 10 日均額補驗）
    "MAX_DIST_52W_HIGH_PCT": 25.0,     # 距離 52 週高點不超過 25%
    "RS_GREEN": 80.0,                  # 綠燈 RS 門檻
    "RS_YELLOW": 85.0,                 # 黃燈收緊 RS 門檻
    "TOP_GROUP_GREEN": 20,             # 綠燈強勢行業前 20 名
    "TOP_GROUP_YELLOW": 15,            # 黃燈收緊至行業前 15 名
    # VCP 與突破分層閾值
    "VCP_TIGHT_ATR_RATIO": 0.85,       # ATR10% / ATR50% <= 0.85 視為波動收縮
    "VCP_ULTRA_TIGHT_ATR_RATIO": 0.70, # <= 0.70 標記為「極緊」
    "BREAKOUT_VOL_RATIO": 1.5,         # B 類放量突破：量比門檻
    "BREAKOUT_MIN_CHG_PCT": 2.0,       # B 類單日最小升幅
    "BREAKOUT_MAX_CHG_PCT": 12.0,      # B 類單日最大升幅（避免過度乖離追高）
    "TIGHT_MAX_ABS_CHG_PCT": 3.5,      # A 類蓄勢期單日溫和波動上限
    "YF_MAX_TICKERS": 100,             # 單次最多以 yfinance 補抓的標的上限
    "SPARKLINE_DAYS": 60,              # 迷你走勢圖與量價視窗天數
    "TELEGRAM_TOP_N": 5,               # Telegram 每類只推送前 5 隻
}

TOOL_CANDIDATES = {
    "breadth": ["market_breadth", "breadth_snapshot", "market_overview", "market_health", "breadth"],
    "groups": ["group_rankings", "industry_groups", "groups"],
    "screen": ["run_screen", "screen_stocks", "screen", "find_candidates"],
}


# ==============================================================================
# 2. 工具函式與代碼格式轉換
# ==============================================================================
def to_float(val: Any) -> Optional[float]:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        return None if (math.isnan(val) or math.isinf(val)) else float(val)
    if isinstance(val, str):
        cleaned = val.strip().replace("%", "").replace(",", "").replace("HK$", "")
        try:
            f = float(cleaned)
            return None if (math.isnan(f) or math.isinf(f)) else f
        except ValueError:
            return None
    return None


def safe_round(val: Any, digits: int = 2) -> Optional[float]:
    f = to_float(val)
    return round(f, digits) if f is not None else None


def pick(data: Dict[str, Any], keys: List[str], default: Any = None) -> Any:
    for k in keys:
        if k in data and data[k] is not None:
            return data[k]
    return default


def to_tv_symbol(symbol: str) -> str:
    """將 0700.HK / 09880.HK 轉為 TradingView 格式 HKEX:700 / HKEX:9880"""
    s = symbol.strip().upper()
    m = re.match(r"^0*([1-9]\d*)\.HK$", s)
    if m:
        return f"HKEX:{m.group(1)}"
    return s


def to_yf_symbol(symbol: str) -> str:
    """將港股代碼正規化為 Yahoo Finance 格式（至少 4 位補零，如 700.HK -> 0700.HK、09880.HK -> 9880.HK）"""
    s = symbol.strip().upper()
    m = re.match(r"^0*([1-9]\d*)(?:\.HK)?$", s)
    if m:
        return f"{m.group(1).zfill(4)}.HK"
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


def get_tool_schema(tool: Any) -> Dict[str, Any]:
    """相容新版 mcp SDK (input_schema) 與舊版 mcp SDK (inputSchema)"""
    schema = getattr(tool, "input_schema", None)
    if schema is None:
        schema = getattr(tool, "inputSchema", None)
    return schema if isinstance(schema, dict) else {}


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
                print(f"  Schema: {json.dumps(get_tool_schema(t), ensure_ascii=False)}\n")


async def fetch_hk_snapshot() -> Dict[str, Any]:
    params = StdioServerParameters(command="uvx", args=["stockscreen-mcp"])
    data: Dict[str, Any] = {"breadth": {}, "groups": {}, "screens": {}}

    async with stdio_client(params) as (read, write):
        async with ClientSession(read, write) as session:
            await session.initialize()
            tools_resp = await session.list_tools()
            tool_map = {t.name: get_tool_schema(t) for t in tools_resp.tools}
            print(f"已連接 stockscreen-mcp，可用工具：{list(tool_map.keys())}")

            breadth_tool = match_tool_name(tool_map, TOOL_CANDIDATES["breadth"])
            if breadth_tool:
                args = build_args(tool_map[breadth_tool], {"market": CONFIG["MARKET"], "days": 5})
                print(f"呼叫寬度工具: {breadth_tool}({args})")
                data["breadth"] = parse_mcp_result(await session.call_tool(breadth_tool, arguments=args))

            groups_tool = match_tool_name(tool_map, TOOL_CANDIDATES["groups"])
            if groups_tool:
                args = build_args(tool_map[groups_tool], {"market": CONFIG["MARKET"], "limit": 30})
                print(f"呼叫板塊工具: {groups_tool}({args})")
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
                        print(f"呼叫篩選工具: {screen_tool}({args})")
                        parsed = parse_mcp_result(await session.call_tool(screen_tool, arguments=args))
                        if parsed:
                            data["screens"][strategy] = parsed
                    except Exception as exc:
                        print(f"略過策略 {strategy}：{exc}")
                        continue

    return data


# ==============================================================================
# 4. 透過 yfinance 補抓近 60 日量價並計算 ATR 波動收縮率與走勢序列
# ==============================================================================
def extract_ticker_df(raw_df: pd.DataFrame, ticker: str, single_mode: bool) -> Optional[pd.DataFrame]:
    if raw_df is None or raw_df.empty:
        return None
    if isinstance(raw_df.columns, pd.MultiIndex):
        lvl0 = raw_df.columns.get_level_values(0)
        lvl1 = raw_df.columns.get_level_values(1)
        if ticker in lvl0:
            df = raw_df[ticker].copy()
        elif ticker in lvl1:
            df = raw_df.xs(ticker, axis=1, level=1).copy()
        elif single_mode:
            df = raw_df.droplevel(0, axis=1).copy() if len(set(lvl0)) == 1 else raw_df.droplevel(1, axis=1).copy()
        else:
            return None
    else:
        df = raw_df.copy()

    required = {"High", "Low", "Close", "Volume"}
    if not required.issubset(set(df.columns)):
        return None
    df = df[["High", "Low", "Close", "Volume"]].dropna(subset=["Close"])
    return df if len(df) >= 15 else None


def compute_vcp_metrics_from_df(df: pd.DataFrame, spark_days: int = 60) -> Dict[str, Any]:
    """計算 ATR 波動收縮率 (ATR10% / ATR50%)、縮量比、10 日均額與 60 日 SVG 走勢序列"""
    close = df["Close"].astype(float)
    high = df["High"].astype(float)
    low = df["Low"].astype(float)
    vol = df["Volume"].fillna(0).astype(float)

    prev_close = close.shift(1)
    tr = pd.concat(
        [
            high - low,
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)

    tr_pct = (tr / prev_close.replace(0, pd.NA)) * 100.0
    tr_pct_clean = tr_pct.dropna()

    atr10_pct = to_float(tr_pct_clean.tail(10).mean()) if len(tr_pct_clean) >= 10 else None
    atr50_pct = to_float(tr_pct_clean.tail(min(50, len(tr_pct_clean))).mean()) if len(tr_pct_clean) >= 15 else None
    atr_ratio = (atr10_pct / atr50_pct) if (atr10_pct is not None and atr50_pct and atr50_pct > 0) else None

    vol10 = to_float(vol.tail(10).mean())
    vol50 = to_float(vol.tail(min(50, len(vol))).mean())
    vol_dry_ratio = (vol10 / vol50) if (vol10 is not None and vol50 and vol50 > 0) else None

    last_close = to_float(close.iloc[-1])
    prev_day_close = to_float(close.iloc[-2]) if len(close) >= 2 else None
    chg_1d = ((last_close - prev_day_close) / prev_day_close * 100.0) if (last_close and prev_day_close) else None
    last_vol = to_float(vol.iloc[-1])
    vol_ratio_today = (last_vol / vol50) if (last_vol is not None and vol50 and vol50 > 0) else None

    avg_turnover_10d = to_float((close * vol).tail(10).mean())

    tail_close = close.tail(spark_days)
    tail_ma20 = close.rolling(20).mean().tail(spark_days)
    tail_vol = vol.tail(spark_days)
    max_v = to_float(tail_vol.max()) or 0.0

    closes_60 = [safe_round(x, 3) for x in tail_close.tolist()]
    ma20_60 = [safe_round(x, 3) for x in tail_ma20.tolist()]
    vols_60 = [int(round((to_float(v) or 0.0) / max_v * 100)) if max_v > 0 else 0 for v in tail_vol.tolist()]

    first_c = closes_60[0] if closes_60 else None
    ret_60d = ((last_close - first_c) / first_c * 100.0) if (last_close and first_c) else None

    return {
        "yf_price": safe_round(last_close, 3),
        "yf_chg_1d": safe_round(chg_1d, 2),
        "yf_vol_ratio": safe_round(vol_ratio_today, 2),
        "avg_turnover_10d": safe_round(avg_turnover_10d, 0),
        "atr10_pct": safe_round(atr10_pct, 2),
        "atr50_pct": safe_round(atr50_pct, 2),
        "atr_ratio": safe_round(atr_ratio, 2),
        "vol_dry_ratio": safe_round(vol_dry_ratio, 2),
        "ret_60d": safe_round(ret_60d, 1),
        "spark": {
            "c": closes_60,
            "ma20": ma20_60,
            "v": vols_60,
        },
    }


def enrich_with_yfinance(items: List[Dict[str, Any]]) -> None:
    """批量抓取 yfinance 60 日量價數據並原地補寫 ATR 收縮率與走勢圖數據"""
    if not items:
        return

    targets = items[: CONFIG["YF_MAX_TICKERS"]]
    yf_map = {item["symbol"]: to_yf_symbol(item["symbol"]) for item in targets}
    unique_tickers = sorted(set(yf_map.values()))
    print(f"正在使用 yfinance 批量補抓 {len(unique_tickers)} 隻港股近 60 日量價數據...")

    try:
        raw_df = yf.download(
            tickers=unique_tickers,
            period="6mo",
            interval="1d",
            group_by="ticker",
            auto_adjust=True,
            threads=True,
            progress=False,
        )
    except Exception as exc:
        print(f"警告：yfinance 批量下載失敗（將僅顯示快照數據）：{exc}")
        return

    single_mode = len(unique_tickers) == 1
    enriched_count = 0

    for item in targets:
        yf_sym = yf_map[item["symbol"]]
        df = extract_ticker_df(raw_df, yf_sym, single_mode=single_mode)
        if df is None:
            continue

        metrics = compute_vcp_metrics_from_df(df, spark_days=CONFIG["SPARKLINE_DAYS"])
        item["atr10_pct"] = metrics["atr10_pct"]
        item["atr50_pct"] = metrics["atr50_pct"]
        item["atr_ratio"] = metrics["atr_ratio"]
        item["vol_dry_ratio"] = metrics["vol_dry_ratio"]
        item["avg_turnover_10d"] = metrics["avg_turnover_10d"]
        item["ret_60d"] = metrics["ret_60d"]
        item["spark"] = metrics["spark"]

        if item["price"] is None and metrics["yf_price"] is not None:
            item["price"] = metrics["yf_price"]
        if item["chg_1d"] is None and metrics["yf_chg_1d"] is not None:
            item["chg_1d"] = metrics["yf_chg_1d"]
        if item["vol_ratio"] is None and metrics["yf_vol_ratio"] is not None:
            item["vol_ratio"] = metrics["yf_vol_ratio"]
        enriched_count += 1

    print(f"yfinance 補抓完成：成功寫入 {enriched_count} / {len(targets)} 隻標的。")


# ==============================================================================
# 5. 核心運算：市場寬度紅綠燈 + 港股排雷與 VCP/RS 分層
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
        "t2108": safe_round(t2108, 1),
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
                "chg_1w": safe_round(chg_1w, 1),
                "rs_score": safe_round(rs_score, 1),
            })

    parsed_groups.sort(key=lambda x: x["rank"])
    return parsed_groups[:15], group_rank_map


def prefilter_candidates(
    screens_payload: Dict[str, Any],
    group_rank_map: Dict[str, int],
    gate_status: str,
) -> List[Dict[str, Any]]:
    """第一階段：依 MCP 快照初篩港股候選名單（供 yfinance 補抓 60 日量價）"""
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

    candidates: List[Dict[str, Any]] = []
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

        candidates.append({
            "symbol": symbol,
            "tv_symbol": to_tv_symbol(symbol),
            "name": str(pick(row, ["name", "company_name"], ""))[:24],
            "price": safe_round(price, 3),
            "rs": safe_round(rs, 1),
            "score": safe_round(score, 1) or 0.0,
            "chg_1d": safe_round(chg_1d, 2),
            "vol_ratio": safe_round(vol_ratio, 2),
            "dist_high": safe_round(abs(dist_high), 1) if dist_high is not None else None,
            "group": group_name,
            "group_rank": int(group_rank) if group_rank is not None else None,
            "screens": row["_matched_screens"],
            "atr10_pct": None,
            "atr50_pct": None,
            "atr_ratio": None,
            "vol_dry_ratio": None,
            "avg_turnover_10d": safe_round(turnover, 0),
            "ret_60d": None,
            "spark": None,
        })

    candidates.sort(key=lambda x: (len(x["screens"]), x["rs"] or 0.0, x["score"]), reverse=True)
    return candidates


def classify_enriched_stocks(candidates: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    """第二階段：結合 yfinance 實測成交額與 ATR 波動收縮率進行二次排雷與分層"""
    bucket_a: List[Dict[str, Any]] = []
    bucket_b: List[Dict[str, Any]] = []
    defensive: List[Dict[str, Any]] = []
    all_qualified: List[Dict[str, Any]] = []

    for item in candidates:
        if item["price"] is not None and item["price"] < CONFIG["MIN_PRICE_HKD"]:
            continue
        if item["avg_turnover_10d"] is not None and item["avg_turnover_10d"] < CONFIG["MIN_TURNOVER_HKD"]:
            continue

        all_qualified.append(item)

        rs = item["rs"]
        chg_1d = item["chg_1d"]
        vol_ratio = item["vol_ratio"]
        atr_ratio = item["atr_ratio"]

        if (rs is None or rs >= 85) and (chg_1d is None or chg_1d >= -2.0):
            defensive.append(item)

        is_breakout = (
            (vol_ratio is not None and vol_ratio >= CONFIG["BREAKOUT_VOL_RATIO"])
            and (chg_1d is not None and CONFIG["BREAKOUT_MIN_CHG_PCT"] <= chg_1d <= CONFIG["BREAKOUT_MAX_CHG_PCT"])
        ) or ("volume_breakthrough" in item["screens"])

        atr_tight = (atr_ratio is not None and atr_ratio <= CONFIG["VCP_TIGHT_ATR_RATIO"])
        day_quiet = (chg_1d is None or abs(chg_1d) <= CONFIG["TIGHT_MAX_ABS_CHG_PCT"])
        vol_quiet = (vol_ratio is None or vol_ratio < CONFIG["BREAKOUT_VOL_RATIO"])

        if is_breakout:
            bucket_b.append(item)
        elif (atr_tight and day_quiet) or (atr_ratio is None and day_quiet and vol_quiet):
            bucket_a.append(item)

    bucket_a.sort(key=lambda x: (x["atr_ratio"] if x["atr_ratio"] is not None else 9.99, -(x["rs"] or 0.0)))
    strength_key = lambda x: (len(x["screens"]), x["rs"] or 0.0, x["score"])
    bucket_b.sort(key=strength_key, reverse=True)
    defensive.sort(key=strength_key, reverse=True)
    all_qualified.sort(key=strength_key, reverse=True)

    return {
        "bucket_a": bucket_a,
        "bucket_b": bucket_b,
        "defensive": defensive,
        "all_qualified": all_qualified,
    }


# ==============================================================================
# 6. 靜態互動儀表板 HTML 模板（綠升紅跌配色、內嵌 60 日 SVG 迷你走勢圖）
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
    .container { max-width: 1460px; margin: 0 auto; padding: 20px 18px 48px; }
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
    .kpi-value { font-size: 1.4rem; font-weight: 700; margin-top: 4px; }
    .kpi-sub { color: var(--muted); font-size: 0.8rem; margin-top: 4px; }

    .main-grid {
      display: grid; grid-template-columns: 1fr 310px; gap: 18px; align-items: start;
    }
    @media (max-width: 1120px) { .main-grid { grid-template-columns: 1fr; } }

    .toolbar {
      display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
      gap: 10px; margin-bottom: 14px;
    }
    .tabs { display: flex; flex-wrap: wrap; gap: 8px; }
    .tab-btn {
      background: var(--panel-2); color: var(--muted); border: 1px solid var(--border);
      border-radius: 8px; padding: 7px 12px; font-size: 0.85rem; cursor: pointer; font-weight: 600;
    }
    .tab-btn.active { background: var(--accent); color: #082f49; border-color: var(--accent); }
    .actions { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .search-input {
      background: var(--panel-2); border: 1px solid var(--border); color: var(--text);
      padding: 7px 11px; border-radius: 8px; font-size: 0.85rem; width: 175px;
    }
    .copy-btn {
      background: var(--panel-2); color: var(--text); border: 1px solid var(--border);
      padding: 7px 12px; border-radius: 8px; font-size: 0.84rem; cursor: pointer; font-weight: 600;
    }
    .copy-btn:hover { border-color: var(--accent); color: var(--accent); }

    .table-wrap { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; font-size: 0.86rem; }
    th, td { padding: 9px 9px; text-align: left; border-bottom: 1px solid var(--border); white-space: nowrap; vertical-align: middle; }
    th {
      color: var(--muted); font-weight: 600; font-size: 0.77rem;
      cursor: pointer; user-select: none;
    }
    th:hover { color: var(--text); }
    tr:hover td { background: rgba(148, 163, 184, 0.05); }

    .ticker-link { color: var(--accent); text-decoration: none; font-weight: 700; }
    .ticker-link:hover { text-decoration: underline; }
    .stock-name { color: var(--muted); font-size: 0.78rem; display: block; max-width: 130px; overflow: hidden; text-overflow: ellipsis; }
    .sub-metric { color: var(--muted); font-size: 0.74rem; display: block; }
    .up { color: var(--up); font-weight: 600; }
    .down { color: var(--down); font-weight: 600; }

    .atr-pill {
      display: inline-block; padding: 2px 7px; border-radius: 999px; font-weight: 700; font-size: 0.78rem;
    }
    .atr-ultra { background: var(--up-bg); color: var(--up); border: 1px solid rgba(16,185,129,0.45); }
    .atr-tight { background: rgba(56,189,248,0.14); color: var(--accent); border: 1px solid rgba(56,189,248,0.4); }
    .atr-mid { background: var(--panel-2); color: var(--text); border: 1px solid var(--border); }
    .atr-wide { background: var(--warn-bg); color: var(--warn); border: 1px solid rgba(245,158,11,0.4); }

    .badge {
      display: inline-block; padding: 2px 6px; border-radius: 6px; font-size: 0.73rem;
      background: var(--panel-2); border: 1px solid var(--border); color: var(--text); margin-right: 4px;
    }
    .spark-wrap { display: inline-flex; align-items: center; }
    .group-row {
      display: flex; justify-content: space-between; align-items: center;
      padding: 8px 0; border-bottom: 1px solid var(--border); font-size: 0.85rem;
    }
    .group-row:last-child { border-bottom: none; }
    .rank-num { display: inline-block; width: 28px; color: var(--muted); font-weight: 700; }
    .empty-state { text-align: center; padding: 36px 12px; color: var(--muted); font-size: 0.92rem; }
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
                <th>60 日走勢 (含 20MA / 量)</th>
                <th data-key="price">現價</th>
                <th data-key="chg_1d">單日升跌</th>
                <th data-key="atr_ratio">ATR 收縮率</th>
                <th data-key="vol_dry_ratio">縮量比</th>
                <th data-key="rs">RS</th>
                <th data-key="avg_turnover_10d">10日均額</th>
                <th data-key="group_rank">所屬行業</th>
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
      <div>走勢圖：實線 60 日收市價（綠升紅跌）、藍虛線 20MA、底柱成交量 ｜ ATR 收縮率 = ATR10% ÷ ATR50%（≤0.70 極緊湊）</div>
    </footer>
  </div>

  <script>
    const DATA = /*__DASHBOARD_DATA__*/;

    function esc(s) {
      return String(s ?? "").replace(/[&<>"']/g, m => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
    }

    const gate = DATA.gate;
    let activeTab = gate.status === "RED" ? "defensive" : "bucket_a";
    let sortKey = activeTab === "bucket_a" ? "atr_ratio" : "rs";
    let sortAsc = activeTab === "bucket_a";

    const TAB_META = [
      { id: "bucket_a", label: "A 類：VCP 縮量蓄勢" },
      { id: "bucket_b", label: "B 類：RS 放量突破" },
      { id: "defensive", label: "逆勢 RS 抗跌池" },
      { id: "all_qualified", label: "全部合資格標的" }
    ];

    function buildSparklineSvg(r) {
      const sp = r.spark;
      if (!sp || !Array.isArray(sp.c) || sp.c.length < 5) {
        return `<span style="color:var(--muted);font-size:0.78rem;">無走勢數據</span>`;
      }
      const closes = sp.c;
      const ma20 = sp.ma20 || [];
      const vols = sp.v || [];
      const n = closes.length;
      const W = 136, H = 40, padX = 2, padTop = 3, priceBottom = 31;

      const validVals = [...closes, ...ma20].filter(v => v !== null && v !== undefined);
      let minV = Math.min(...validVals);
      let maxV = Math.max(...validVals);
      if (maxV - minV < 1e-6) { minV -= 0.5; maxV += 0.5; }

      const xOf = i => padX + (i / Math.max(1, n - 1)) * (W - padX * 2);
      const yOf = v => padTop + (1 - (v - minV) / (maxV - minV)) * (priceBottom - padTop);

      const isUp = closes[n - 1] >= closes[0];
      const strokeColor = isUp ? "#10b981" : "#ef4444";

      const pricePts = closes.map((v, i) => `${xOf(i).toFixed(1)},${yOf(v).toFixed(1)}`).join(" ");
      const maPts = ma20
        .map((v, i) => (v !== null && v !== undefined ? `${xOf(i).toFixed(1)},${yOf(v).toFixed(1)}` : null))
        .filter(Boolean)
        .join(" ");

      const barW = Math.max(1.2, (W - padX * 2) / n - 0.6);
      const volBars = vols.map((v, i) => {
        const bh = Math.max(1, (v / 100) * 11);
        const bx = (xOf(i) - barW / 2).toFixed(1);
        const by = (H - bh).toFixed(1);
        const fill = i === n - 1 ? strokeColor : "rgba(148,163,184,0.28)";
        return `<rect x="${bx}" y="${by}" width="${barW.toFixed(1)}" height="${bh.toFixed(1)}" fill="${fill}" />`;
      }).join("");

      const retTxt = r.ret_60d !== null ? `60日漲跌: ${r.ret_60d > 0 ? "+" : ""}${r.ret_60d}%` : "";
      const atrTxt = r.atr10_pct !== null ? ` | ATR10: ${r.atr10_pct}% / ATR50: ${r.atr50_pct}%` : "";
      const tooltip = `${r.symbol} ${retTxt}${atrTxt}`;

      return `
        <span class="spark-wrap" title="${esc(tooltip)}">
          <svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" xmlns="http://www.w3.org/2000/svg">
            ${volBars}
            ${maPts ? `<polyline fill="none" stroke="#38bdf8" stroke-opacity="0.65" stroke-width="1" stroke-dasharray="2,2" points="${maPts}" />` : ""}
            <polyline fill="none" stroke="${strokeColor}" stroke-width="1.6" stroke-linejoin="round" stroke-linecap="round" points="${pricePts}" />
            <circle cx="${xOf(n - 1).toFixed(1)}" cy="${yOf(closes[n - 1]).toFixed(1)}" r="2.2" fill="${strokeColor}" />
          </svg>
        </span>
      `;
    }

    function fmtAtrBadge(r) {
      if (r.atr_ratio === null || r.atr_ratio === undefined) return `<span style="color:var(--muted)">-</span>`;
      const val = r.atr_ratio;
      let cls = "atr-mid", tag = "";
      if (val <= DATA.config.VCP_ULTRA_TIGHT_ATR_RATIO) { cls = "atr-ultra"; tag = "極緊"; }
      else if (val <= DATA.config.VCP_TIGHT_ATR_RATIO) { cls = "atr-tight"; tag = "收縮"; }
      else if (val > 1.05) { cls = "atr-wide"; tag = "擴張"; }
      const sub = r.atr10_pct !== null ? `<span class="sub-metric">10D ${r.atr10_pct.toFixed(1)}%</span>` : "";
      return `<span class="atr-pill ${cls}">${val.toFixed(2)} ${tag}</span>${sub}`;
    }

    function fmtTurnover(v) {
      if (v === null || v === undefined) return "-";
      if (v >= 1e8) return (v / 1e8).toFixed(2) + "億";
      return (v / 1e6).toFixed(0) + "M";
    }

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
      const ultraTightCount = (DATA.buckets.all_qualified || []).filter(
        x => x.atr_ratio !== null && x.atr_ratio <= DATA.config.VCP_ULTRA_TIGHT_ATR_RATIO
      ).length;

      document.getElementById("kpiGrid").innerHTML = `
        <div class="card">
          <div class="kpi-label">操作姿態與依據</div>
          <div class="kpi-value" style="font-size:1.0rem;line-height:1.4;">${esc(gate.action)}</div>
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
          <div class="kpi-sub">上升 / 下跌：${advDec}</div>
        </div>
        <div class="card">
          <div class="kpi-label">VCP 極緊湊蓄勢數</div>
          <div class="kpi-value"><span class="up">${ultraTightCount}</span> / ${DATA.buckets.all_qualified.length}</div>
          <div class="kpi-sub">ATR 收縮率 ≤ ${DATA.config.VCP_ULTRA_TIGHT_ATR_RATIO} 標的數</div>
        </div>
      `;

      const cfg = DATA.config;
      document.getElementById("filterNote").textContent =
        `過濾門檻：股價 ≥ HK$${cfg.MIN_PRICE_HKD} ｜ 10日均額 ≥ ${(cfg.MIN_TURNOVER_HKD / 1e6).toFixed(0)}M ｜ 距 52W 高點 ≤ ${cfg.MAX_DIST_52W_HIGH_PCT}%`;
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
          if (activeTab === "bucket_a") { sortKey = "atr_ratio"; sortAsc = true; }
          else { sortKey = "rs"; sortAsc = false; }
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
        tbody.innerHTML = `<tr><td colspan="10" class="empty-state">目前分頁無符合條件的港股標的</td></tr>`;
        return;
      }

      tbody.innerHTML = rows.map(r => {
        const chgCls = r.chg_1d > 0 ? "up" : (r.chg_1d < 0 ? "down" : "");
        const chgTxt = r.chg_1d !== null ? `${r.chg_1d > 0 ? "+" : ""}${r.chg_1d.toFixed(2)}%` : "-";
        const tvUrl = `https://www.tradingview.com/chart/?symbol=${encodeURIComponent(r.tv_symbol)}`;
        const grpRank = r.group_rank !== null ? ` (#${r.group_rank})` : "";
        const screensHtml = (r.screens || []).map(s => `<span class="badge">${esc(s)}</span>`).join("");
        const volDryCls = r.vol_dry_ratio !== null && r.vol_dry_ratio <= 0.75 ? "up" : "";
        const volDryTxt = r.vol_dry_ratio !== null ? `${r.vol_dry_ratio.toFixed(2)}x` : "-";
        const todayVr = r.vol_ratio !== null ? `<span class="sub-metric">今日 ${r.vol_ratio.toFixed(1)}x</span>` : "";

        return `
          <tr>
            <td>
              <a class="ticker-link" href="${tvUrl}" target="_blank" rel="noopener">${esc(r.symbol)}</a>
              <span class="stock-name">${esc(r.name)}</span>
            </td>
            <td>${buildSparklineSvg(r)}</td>
            <td>${r.price !== null ? r.price.toFixed(2) : "-"}</td>
            <td class="${chgCls}">${chgTxt}</td>
            <td>${fmtAtrBadge(r)}</td>
            <td><span class="${volDryCls}">${volDryTxt}</span>${todayVr}</td>
            <td><strong>${r.rs !== null ? r.rs.toFixed(0) : "-"}</strong></td>
            <td>${fmtTurnover(r.avg_turnover_10d)}</td>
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
          sortAsc = ["atr_ratio", "vol_dry_ratio", "group_rank", "symbol"].includes(key);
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
    json_str = json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False)
    (out_dir / "data.json").write_text(json_str, encoding="utf-8")

    safe_inline_json = json.dumps(payload, ensure_ascii=False, allow_nan=False).replace("</", "<\\/")
    rendered_html = HTML_TEMPLATE.replace("/*__DASHBOARD_DATA__*/", safe_inline_json)
    (out_dir / "index.html").write_text(rendered_html, encoding="utf-8")


# ==============================================================================
# 7. 可選 Telegram 摘要推送
# ==============================================================================
def fmt_tg_stock(s: Dict[str, Any]) -> str:
    atr_str = f" | ATR比 {s['atr_ratio']:.2f}" if s.get("atr_ratio") is not None else ""
    rs_str = f"RS {s['rs']:.0f}" if s.get("rs") is not None else "RS -"
    return f"• <b>{html.escape(s['symbol'])}</b> {html.escape(s['name'])} ({rs_str}{atr_str})"


def build_telegram_summary(payload: Dict[str, Any], dashboard_url: str) -> str:
    gate = payload["gate"]
    buckets = payload["buckets"]
    top_n = CONFIG["TELEGRAM_TOP_N"]
    icon = {"GREEN": "🟢", "YELLOW": "🟡", "RED": "🔴"}.get(gate["status"], "🟡")

    lines = [
        "📊 <b>港股 (HK) VCP × RS 盤後更新</b>",
        f"日期: <code>{html.escape(gate['date'])}</code>",
        f"門控: <b>{icon} {html.escape(gate['label'])}</b>",
        f"策略: {html.escape(gate['action'])}",
    ]

    if gate["status"] == "RED":
        picks = buckets["defensive"][:top_n]
        lines.append(f"\n<b>【逆勢 RS 抗跌觀察池（前 {len(picks)} 隻）】</b>")
        lines.extend(fmt_tg_stock(s) for s in picks) if picks else lines.append("• 無符合標的")
    else:
        picks_a = buckets["bucket_a"][:top_n]
        picks_b = buckets["bucket_b"][:top_n]
        lines.append(f"\n<b>【A 類：VCP 縮量蓄勢 ({len(buckets['bucket_a'])} 隻)】</b>")
        lines.extend(fmt_tg_stock(s) for s in picks_a) if picks_a else lines.append("• 無符合標的")

        lines.append(f"\n<b>【B 類：RS 放量突破 ({len(buckets['bucket_b'])} 隻)】</b>")
        lines.extend(fmt_tg_stock(s) for s in picks_b) if picks_b else lines.append("• 無符合標的")

    if dashboard_url:
        lines.append(f"\n🔗 <a href=\"{html.escape(dashboard_url)}\">開啟完整儀表板（含 60 日走勢圖）</a>")

    return "\n".join(lines)


def send_telegram_if_configured(payload: Dict[str, Any], dashboard_url: str) -> None:
    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not bot_token or not chat_id:
        print("未設定 TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID，跳過 Telegram 推送。")
        return

    resp = requests.post(
        f"https://api.telegram.org/bot{bot_token}/sendMessage",
        json={
            "chat_id": chat_id,
            "text": build_telegram_summary(payload, dashboard_url),
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        },
        timeout=20,
    )
    resp.raise_for_status()
    print("Telegram 盤後摘要推送成功。")


# ==============================================================================
# 8. 主入口
# ==============================================================================
async def run_build(out_dir: Path, send_tg: bool, skip_yf: bool) -> None:
    snapshot = await fetch_hk_snapshot()
    gate = evaluate_breadth_gate(snapshot["breadth"])
    top_groups, group_rank_map = extract_top_groups(snapshot["groups"])

    candidates = prefilter_candidates(snapshot["screens"], group_rank_map, gate["status"])
    print(f"MCP 初篩通過 {len(candidates)} 隻標的。")

    if not skip_yf:
        enrich_with_yfinance(candidates)

    buckets = classify_enriched_stocks(candidates)

    hkt_now = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M HKT")
    payload = {
        "generated_at_hkt": hkt_now,
        "config": CONFIG,
        "gate": gate,
        "top_groups": top_groups,
        "buckets": buckets,
    }

    write_dashboard_files(payload, out_dir)
    print(
        f"儀表板建置完成：{out_dir / 'index.html'} "
        f"(合資格 {len(buckets['all_qualified'])} 隻｜A類 {len(buckets['bucket_a'])}｜B類 {len(buckets['bucket_b'])})"
    )

    if send_tg:
        dashboard_url = os.environ.get("DASHBOARD_URL", "").strip()
        send_telegram_if_configured(payload, dashboard_url)


def main() -> None:
    parser = argparse.ArgumentParser(description="建置港股 VCP × RS 靜態儀表板（含 yfinance 60日走勢與 ATR 收縮率）")
    parser.add_argument("--inspect", action="store_true", help="查看 stockscreen-mcp 工具結構")
    parser.add_argument("--out-dir", default="dist", help="輸出目錄（預設 dist）")
    parser.add_argument("--no-telegram", action="store_true", help="只建置網頁，不發送 Telegram")
    parser.add_argument("--no-yf", action="store_true", help="跳過 yfinance 補抓（快速測試用）")
    args = parser.parse_args()

    if args.inspect:
        asyncio.run(inspect_mcp_tools())
    else:
        asyncio.run(run_build(Path(args.out_dir), send_tg=not args.no_telegram, skip_yf=args.no_yf))


if __name__ == "__main__":
    main()
