#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GitHub Actions 每小时更新 OKX 1h K 线快照 → cloud-data/data.json

- 加密货币池 + 美股衍生池（instCategory / groupId 动态识别）
- 每合约保持连续 25 根已收盘 1h K 线（history-candles，对齐 liveOpenBj）
- 检测缺口时整窗重拉，避免增量断层导致 App 命中 0
"""
from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

import httpx

OKX_BASE = "https://www.okx.com/api/v5"
BAR_COUNT = 25
CONCURRENCY = 16
REQUEST_DELAY = 0.04

UTC8 = timezone(timedelta(hours=8))

OKX_INST_CRYPTO = "1"
OKX_INST_STOCKS = "3"
OKX_INST_COMMODITIES = "4"
OKX_INST_FOREX = "5"
OKX_INST_BONDS = "6"
OKX_SWAP_GROUP_STOCK = "6"

ROOT = Path(__file__).resolve().parent
DATA_FILE = ROOT / "data.json"


def normalize_bj_hour(raw: str) -> str:
    s = raw.strip().replace("T", " ")
    parts = s.split()
    if len(parts) >= 2:
        date_part, time_part = parts[0], parts[1]
        h = time_part.split(":")[0]
        y, m, d = date_part.split("-")
        return f"{y}-{m}-{d} {h.zfill(2)}:00:00"
    date_part = parts[0]
    y, m, d = date_part.split("-")
    return f"{y}-{m}-{d} 00:00:00"


def utc_ms_to_bj_key(ms: int) -> str:
    dt = datetime.fromtimestamp(ms / 1000, tz=timezone.utc).astimezone(UTC8)
    return normalize_bj_hour(dt.strftime("%Y-%m-%d %H:%M:%S"))


def parse_candle(inst_id: str, row: list) -> dict[str, Any]:
    ts_ms = int(row[0])
    return {
        "t": utc_ms_to_bj_key(ts_ms),
        "o": float(row[1]),
        "h": float(row[2]),
        "l": float(row[3]),
        "c": float(row[4]),
        "v": float(row[5]) if row[5] else 0.0,
        "turn": float(row[7]) if len(row) > 7 and row[7] else 0.0,
    }


def bar_to_kline_row(inst_id: str, bar: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": inst_id,
        "timestamp_bj": bar["t"],
        "open": bar["o"],
        "high": bar["h"],
        "low": bar["l"],
        "close": bar["c"],
        "volume": bar["v"],
        "turnover": bar["turn"],
    }


def classify_instrument(row: dict) -> str | None:
    inst_id = row.get("instId", "")
    if not inst_id.endswith("-USDT-SWAP") or row.get("state") != "live":
        return None
    cat = str(row.get("instCategory") or "").strip()
    group = str(row.get("groupId") or "").strip()
    if cat == OKX_INST_STOCKS or group == OKX_SWAP_GROUP_STOCK:
        return "us_stock"
    if cat == OKX_INST_CRYPTO:
        return "crypto"
    if cat in (OKX_INST_COMMODITIES, OKX_INST_FOREX, OKX_INST_BONDS):
        return None
    if cat == "":
        return "us_stock" if group == OKX_SWAP_GROUP_STOCK else "crypto"
    return None


async def okx_get(client: httpx.AsyncClient, path: str, params: dict | None = None) -> dict:
    for attempt in range(4):
        try:
            resp = await client.get(f"{OKX_BASE}{path}", params=params, timeout=30.0)
            resp.raise_for_status()
            data = resp.json()
            if data.get("code") != "0":
                raise ValueError(data.get("msg", "OKX error"))
            return data
        except Exception:
            if attempt == 3:
                raise
            await asyncio.sleep(1.2 * (attempt + 1))
    raise RuntimeError("unreachable")


async def fetch_instruments(client: httpx.AsyncClient) -> tuple[list[str], list[str]]:
    data = await okx_get(client, "/public/instruments", {"instType": "SWAP"})
    crypto: list[str] = []
    us_stock: list[str] = []
    for row in data.get("data") or []:
        pool = classify_instrument(row)
        inst = row.get("instId", "")
        if pool == "crypto":
            crypto.append(inst)
        elif pool == "us_stock":
            us_stock.append(inst)
    crypto.sort()
    us_stock.sort()
    return crypto, us_stock


async def fetch_ticker_map(client: httpx.AsyncClient) -> dict[str, dict]:
    data = await okx_get(client, "/market/tickers", {"instType": "SWAP"})
    out: dict[str, dict] = {}
    for row in data.get("data") or []:
        inst = row.get("instId", "")
        if not inst.endswith("-USDT-SWAP"):
            continue
        last = float(row.get("last") or 0)
        open24h = float(row.get("open24h") or 0)
        sod8 = float(row.get("sodUtc8") or 0)
        sod0 = float(row.get("sodUtc0") or 0)
        today_open = sod8 if sod8 > 0 else sod0

        def pct(base: float) -> float | None:
            if base <= 0 or last <= 0:
                return None
            return round((last - base) / base * 100, 2)

        out[inst] = {
            "chg24hPct": pct(open24h),
            "chgTodayPct": pct(today_open),
        }
    return out


def add_hours_bj(hour_str: str, delta: int) -> str:
    from datetime import datetime as dt

    norm = normalize_bj_hour(hour_str)
    y, m, d, h = (int(norm[0:4]), int(norm[5:7]), int(norm[8:10]), int(norm[11:13]))
    base = dt(y, m, d, h, tzinfo=UTC8)
    out = base + timedelta(hours=delta)
    return normalize_bj_hour(out.strftime("%Y-%m-%d %H:%M:%S"))


def resolve_live_open_bj() -> str:
    now = datetime.now(UTC8)
    h = now.hour
    if h <= 0:
        prev = (now - timedelta(days=1)).replace(hour=23, minute=0, second=0, microsecond=0)
        return normalize_bj_hour(prev.strftime("%Y-%m-%d %H:%M:%S"))
    anchor = now.replace(hour=h - 1, minute=0, second=0, microsecond=0)
    return normalize_bj_hour(anchor.strftime("%Y-%m-%d %H:%M:%S"))


def bars_are_consecutive(bars: list[dict], end_bj: str, count: int = BAR_COUNT) -> bool:
    if len(bars) < count:
        return False
    by_ts = {b["t"]: b for b in bars}
    for i in range(count):
        key = add_hours_bj(end_bj, -(count - 1 - i))
        if key not in by_ts:
            return False
    return True


async def fetch_closed_window(
    client: httpx.AsyncClient,
    inst_id: str,
    end_bj: str,
    count: int = BAR_COUNT,
) -> list[dict]:
    """拉取以 end_bj 为最后一根的连续 count 根已收盘 1h K 线（history-candles）。"""
    start_bj = add_hours_bj(end_bj, -(count - 1))
    start_ms = int(
        datetime.strptime(start_bj, "%Y-%m-%d %H:%M:%S")
        .replace(tzinfo=UTC8)
        .astimezone(timezone.utc)
        .timestamp()
        * 1000
    )
    end_ms = int(
        datetime.strptime(end_bj, "%Y-%m-%d %H:%M:%S")
        .replace(tzinfo=UTC8)
        .astimezone(timezone.utc)
        .timestamp()
        * 1000
    ) + 3600_000

    by_ts: dict[str, dict] = {}
    cursor = end_ms
    while cursor > start_ms:
        data = await okx_get(
            client,
            "/market/history-candles",
            {
                "instId": inst_id,
                "bar": "1H",
                "after": str(cursor),
                "limit": "100",
            },
        )
        batch = data.get("data") or []
        if not batch:
            break
        oldest = None
        for row in batch:
            bar = parse_candle(inst_id, row)
            ts_ms = int(row[0])
            oldest = ts_ms if oldest is None else min(oldest, ts_ms)
            if start_ms <= ts_ms < end_ms:
                by_ts[bar["t"]] = bar
        if oldest is None or oldest <= start_ms:
            break
        cursor = oldest
        await asyncio.sleep(REQUEST_DELAY)

    merged = [by_ts[k] for k in sorted(by_ts.keys())]
    if len(merged) > count:
        merged = merged[-count:]
    return merged


def load_data() -> dict:
    if not DATA_FILE.exists():
        return {
            "version": 1,
            "barCount": BAR_COUNT,
            "updatedAt": None,
            "pools": {"crypto": [], "us_stock": []},
            "tickers": {},
            "klines": {},
        }
    with DATA_FILE.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_data(payload: dict) -> None:
    with DATA_FILE.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))


async def update_symbol(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    inst_id: str,
    store: dict,
    live_open_bj: str,
    stats: dict,
) -> None:
    async with sem:
        try:
            existing = store["klines"].get(inst_id, [])
            if bars_are_consecutive(existing, live_open_bj, BAR_COUNT):
                stats["incremental"] += 1
            else:
                stats["bootstrap"] += 1

            fetched = await fetch_closed_window(client, inst_id, live_open_bj, BAR_COUNT)
            if fetched and bars_are_consecutive(fetched, live_open_bj, BAR_COUNT):
                store["klines"][inst_id] = fetched
                stats["ok"] += 1
            elif fetched:
                stats["gap"] += 1
                print(f"[WARN] {inst_id}: non-consecutive window after fetch", file=sys.stderr)
            else:
                stats["empty"] += 1
        except Exception as exc:
            stats["fail"] += 1
            print(f"[WARN] {inst_id}: {exc}", file=sys.stderr)
        finally:
            await asyncio.sleep(REQUEST_DELAY)


def derive_snapshot_live_open_bj(store: dict, fallback: str) -> str:
    for sym in (store.get("pools", {}).get("crypto") or [])[:5]:
        bars = store.get("klines", {}).get(sym) or []
        if bars:
            return normalize_bj_hour(bars[-1]["t"])
    return normalize_bj_hour(fallback)


async def main() -> None:
    store = load_data()
    live_open_bj = resolve_live_open_bj()
    stats = {"ok": 0, "fail": 0, "empty": 0, "gap": 0, "bootstrap": 0, "incremental": 0}

    async with httpx.AsyncClient(http2=False) as client:
        crypto, us_stock = await fetch_instruments(client)
        store["pools"] = {"crypto": crypto, "us_stock": us_stock}

        tickers = await fetch_ticker_map(client)
        all_symbols = crypto + us_stock
        store["tickers"] = {k: v for k, v in tickers.items() if k in set(all_symbols)}

        sem = asyncio.Semaphore(CONCURRENCY)
        tasks = [
            update_symbol(client, sem, sym, store, live_open_bj, stats) for sym in all_symbols
        ]
        await asyncio.gather(*tasks)

    now_bj = datetime.now(UTC8).strftime("%Y-%m-%dT%H:%M:%S+08:00")
    store["version"] = 1
    store["barCount"] = BAR_COUNT
    store["updatedAt"] = now_bj
    store["liveOpenBj"] = derive_snapshot_live_open_bj(store, live_open_bj)

    save_data(store)

    print(
        f"Done: {stats['ok']} ok, {stats['fail']} fail, gap={stats['gap']}, "
        f"bootstrap={stats['bootstrap']}, incremental={stats['incremental']}, "
        f"crypto={len(crypto)}, us_stock={len(us_stock)}, liveOpenBj={store['liveOpenBj']}, "
        f"updatedAt={now_bj}"
    )


if __name__ == "__main__":
    asyncio.run(main())
