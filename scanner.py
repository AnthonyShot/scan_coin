#!/usr/bin/env python3
"""
Coinalyze Altcoin Open Interest Surge Scanner -> Telegram Channel Notifier (Fast Top-20 Edition).

Fast <2-Minute Pipeline:
1. Build valid crypto altcoin universe (Mkt Cap != n/a and >= $5.00m; excluding
   stablecoins, BTC/ETH, wrapped derivatives, and tokenized stocks/ETFs) via
   CoinPaprika (single fast request) + non-blocking CoinGecko supplement.
2. Fast 4H OI Change % pre-screening across all >=$5M perpetual altcoins:
   - Concurrent Keep-Alive pooled scan on Gate.io USDT perpetuals (~10-30s)
   - Coinalyze gap-fill for any >=$5M altcoins only listed on Binance/Bybit/OKX/Hyperliquid/Bitget
3. Select the Top 20 candidates sorted by OI CHG 4H descending, and query
   Coinalyze Official API (/v1) across major exchanges ONLY for those top candidates
   (~12-15 API calls total, zero 429 rate-limit waits) to compute exact aggregated:
   - Live OI (USD), OI CHG 4H %, OI CHG 24H %
   - Multiple 1D (Current OI / OI 24h ago) & Multiple 2D (Current OI / OI 48h ago)
   - 4H Price Change % & contract/spot price collision verification
4. Filter Top 20 for Multiple 1D >= 5.0x OR Multiple 2D >= 5.0x, apply 12h cooldown
   deduplication, and push formatted HTML alert to Telegram channel.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
import html
import json
import logging
import os
from pathlib import Path
import sys
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("scan_shanzhai")

COINALYZE_BASE_URL = "https://api.coinalyze.net/v1"
COINPAPRIKA_TICKERS_URL = "https://api.coinpaprika.com/v1/tickers"
COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"
GATE_CONTRACTS_URL = "https://api.gateio.ws/api/v4/futures/usdt/contracts"
GATE_STATS_URL = "https://api.gateio.ws/api/v4/futures/usdt/contract_stats"
GATE_CANDLES_URL = "https://api.gateio.ws/api/v4/futures/usdt/candlesticks"
DEFAULT_TG_CHAT_ID = "-1003878866306"

# Stablecoins, wrapped tokens, liquid staking derivatives, commodities, and BTC/ETH majors
EXCLUDED_SYMBOLS: set[str] = {
    "BTC", "ETH",
    "USDT", "USDC", "DAI", "FDUSD", "USDE", "USDD", "TUSD", "PYUSD", "FRAX",
    "BUSD", "USDS", "USD0", "USD1", "USDY", "GHO", "LUSD", "CRVUSD", "MIM",
    "USDP", "EURC", "EURS", "RLUSD", "USDX", "DEUSD", "USR", "AUSD", "SATUSD",
    "WBTC", "TBTC", "CBBTC", "LBTC", "SOLVBTC", "FBTC", "EBTC", "BTCB", "RENBTC",
    "WETH", "STETH", "WSTETH", "WEETH", "EETH", "CBETH", "RETH", "RSETH",
    "EZETH", "METH", "SWETH", "PUFETH", "CMETH", "FRXETH", "SFRXETH", "OSETH",
    "JITOSOL", "MSOL", "BSOL", "BNSOL", "JUPSOL", "INF",
    "XAUT", "PAXG", "KAU", "XAU", "XAG", "KAG", "SLVON", "GLDON",
}

# Substrings identifying tokenized equities/ETFs/RWAs (Mkt Cap = n/a on Coinalyze)
TOKENIZED_EQUITY_MARKERS: tuple[str, ...] = (
    "tokenized-stock",
    "tokenized-etf",
    "tokenized-share",
    "tokenized-treasury",
    "robinhood-token",
    "robinhood token",
    "xstock",
    "ondo-tokenized",
    "-dinari",
    "dinari-",
    "-dshares",
    "backed-",
    "spdr-s-p",
    "ishares-",
    "invesco-",
    "direxion-",
    "proshares-",
    "vanguard-",
)

MULTIPLIER_PREFIXES: tuple[tuple[str, float], ...] = (
    ("1000000", 1_000_000.0),
    ("100000", 100_000.0),
    ("10000", 10_000.0),
    ("1000", 1_000.0),
    ("100", 100.0),
    ("1M", 1_000_000.0),
    ("K", 1_000.0),
)

# Preferred exchange order (matched case-insensitively against Coinalyze /v1/exchanges names)
TIER1_EXCHANGE_KEYWORDS: tuple[str, ...] = (
    "binance",
    "bybit",
    "okx",
    "hyperliquid",
    "bitget",
    "gate",
    "mexc",
    "bingx",
    "kucoin",
    "coinex",
)


@dataclass
class CoinMeta:
    source_id: str
    symbol: str
    name: str
    price: float
    market_cap: float
    volume_24h: float
    price_chg_24h_pct: float | None


@dataclass
class ContractInfo:
    symbol: str
    exchange: str
    exchange_rank: int
    base_asset: str
    quote_asset: str
    canonical_symbol: str
    multiplier: float = 1.0
    current_oi_usd: float = 0.0
    last_update: int = 0
    history: list[tuple[int, float]] = field(default_factory=list)


@dataclass
class ScanResult:
    symbol: str
    name: str
    price: float
    market_cap: float
    volume_24h: float
    price_chg_24h_pct: float | None
    price_chg_4h_pct: float | None
    oi_now_usd: float
    oi_4h_ago_usd: float | None
    oi_24h_ago_usd: float | None
    oi_48h_ago_usd: float | None
    oi_chg_4h_pct: float | None
    oi_chg_24h_pct: float | None
    mult_1d: float | None
    mult_2d: float | None

    @property
    def max_multiple(self) -> float:
        vals = [v for v in (self.mult_1d, self.mult_2d) if v is not None]
        return max(vals) if vals else 0.0


def chunked(items: list[Any], size: int) -> list[list[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def is_excluded_asset(sym: str, asset_id: str, name: str, excluded: set[str]) -> bool:
    if not sym or sym in excluded:
        return True
    haystack = f"{asset_id} {name}".lower()
    return any(marker in haystack for marker in TOKENIZED_EQUITY_MARKERS)


def normalize_contract_base(
    raw_base: str, universe: dict[str, list[CoinMeta]]
) -> tuple[str, float] | None:
    if not raw_base:
        return None
    upper = raw_base.strip().upper()
    if upper in universe:
        return upper, 1.0
    for prefix, mult in MULTIPLIER_PREFIXES:
        if upper.startswith(prefix) and len(upper) > len(prefix):
            stripped = upper[len(prefix) :]
            if stripped in universe:
                return stripped, mult
    return None


def fetch_fast_universe(
    min_market_cap: float = 5_000_000.0,
    extra_excluded: set[str] | None = None,
) -> dict[str, list[CoinMeta]]:
    """
    Load >=$5M crypto universe in ~8-12 seconds without ever blocking on 60s 429 waits:
    1. CoinPaprika single bulk endpoint (/v1/tickers) -> ~2,000 coins in 1 call.
    2. CoinGecko pages 1..6 non-blocking supplement -> adds newer altcoins; aborts immediately on 429.
    """
    t0 = time.monotonic()
    excluded = set(EXCLUDED_SYMBOLS)
    if extra_excluded:
        excluded |= {s.strip().upper() for s in extra_excluded if s.strip()}

    session = requests.Session()
    session.headers.update({"Accept": "application/json", "User-Agent": "scan-shanzhai/2.0"})

    universe: dict[str, list[CoinMeta]] = {}
    seen_symbol_prices: list[tuple[str, float]] = []

    def add_candidate(meta: CoinMeta) -> None:
        existing = universe.setdefault(meta.symbol, [])
        # Deduplicate same underlying coin across CoinPaprika & CoinGecko (if price within 15%)
        for idx, ex in enumerate(existing):
            ratio = meta.price / ex.price if ex.price > 0 else 0.0
            if 0.85 <= ratio <= 1.18:
                if meta.volume_24h > ex.volume_24h and ex.volume_24h == 0:
                    existing[idx] = meta
                return
        existing.append(meta)
        seen_symbol_prices.append((meta.symbol, meta.price))

    # 1) CoinPaprika bulk fetch (1 request)
    try:
        resp = session.get(COINPAPRIKA_TICKERS_URL, timeout=15)
        if resp.status_code == 200:
            for item in resp.json():
                usd = (item.get("quotes") or {}).get("USD") or {}
                mcap = usd.get("market_cap")
                price = usd.get("price")
                if mcap is None or price is None or float(price) <= 0 or float(mcap) < min_market_cap:
                    continue
                sym = str(item.get("symbol") or "").strip().upper()
                cid = str(item.get("id") or "")
                name = str(item.get("name") or sym)
                if is_excluded_asset(sym, cid, name, excluded):
                    continue
                chg_24h = usd.get("percent_change_24h")
                add_candidate(
                    CoinMeta(
                        source_id=cid,
                        symbol=sym,
                        name=name,
                        price=float(price),
                        market_cap=float(mcap),
                        volume_24h=float(usd.get("volume_24h") or 0.0),
                        price_chg_24h_pct=float(chg_24h) if chg_24h is not None else None,
                    )
                )
    except Exception as exc:
        logger.warning("CoinPaprika fetch warning (will use CoinGecko): %s", exc)

    # 2) CoinGecko fast non-blocking supplement (max 6 pages, never sleeps on 429)
    cg_headers: dict[str, str] = {}
    cg_key = os.getenv("COINGECKO_API_KEY", "").strip()
    if cg_key:
        cg_headers["x-cg-demo-api-key"] = cg_key

    for page in range(1, 7):
        try:
            resp = session.get(
                COINGECKO_MARKETS_URL,
                headers=cg_headers,
                params={
                    "vs_currency": "usd",
                    "order": "market_cap_desc",
                    "per_page": 250,
                    "page": page,
                    "sparkline": "false",
                    "price_change_percentage": "24h",
                },
                timeout=10,
            )
            if resp.status_code == 429:
                logger.info(
                    "CoinGecko rate-limited at page %d; skipping wait (already have %d tickers).",
                    page,
                    len(universe),
                )
                break
            if resp.status_code != 200:
                break
            rows = resp.json()
            if not rows:
                break
            reached_floor = False
            for item in rows:
                mcap = item.get("market_cap")
                price = item.get("current_price")
                if mcap is None or price is None or float(price) <= 0:
                    continue
                if float(mcap) < min_market_cap:
                    reached_floor = True
                    continue
                sym = str(item.get("symbol") or "").strip().upper()
                cid = str(item.get("id") or "")
                name = str(item.get("name") or sym)
                if is_excluded_asset(sym, cid, name, excluded):
                    continue
                chg_24h = item.get("price_change_percentage_24h")
                add_candidate(
                    CoinMeta(
                        source_id=cid,
                        symbol=sym,
                        name=name,
                        price=float(price),
                        market_cap=float(mcap),
                        volume_24h=float(item.get("total_volume") or 0.0),
                        price_chg_24h_pct=float(chg_24h) if chg_24h is not None else None,
                    )
                )
            if reached_floor:
                break
            time.sleep(0.8)
        except Exception as exc:
            logger.warning("CoinGecko page %d skipped: %s", page, exc)
            break

    if not universe:
        raise RuntimeError("Failed to load market cap data from both CoinPaprika and CoinGecko.")

    for sym_list in universe.values():
        sym_list.sort(key=lambda c: c.market_cap, reverse=True)

    logger.info(
        "Universe loaded in %.1fs: %d unique altcoin tickers with Mkt Cap >= $%.2fm",
        time.monotonic() - t0,
        len(universe),
        min_market_cap / 1e6,
    )
    return universe


class CoinalyzeClient:
    """Rate-limited client for Coinalyze Official API v1."""

    def __init__(self, api_key: str, min_interval_sec: float = 1.72) -> None:
        self.api_key = api_key
        self.min_interval_sec = min_interval_sec
        self._last_call_ts = 0.0
        self.call_count = 0
        self.session = requests.Session()
        self.session.headers.update(
            {
                "api_key": api_key,
                "Accept": "application/json",
                "User-Agent": "scan-shanzhai/2.0",
            }
        )

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{COINALYZE_BASE_URL}{path}"
        for attempt in range(4):
            elapsed = time.monotonic() - self._last_call_ts
            if elapsed < self.min_interval_sec:
                time.sleep(self.min_interval_sec - elapsed)

            try:
                self._last_call_ts = time.monotonic()
                self.call_count += 1
                resp = self.session.get(url, params=params, timeout=20)
                if resp.status_code == 401:
                    raise RuntimeError(
                        "Coinalyze API returned 401 Unauthorized: check COINALYZE_API_KEY secret."
                    )
                if resp.status_code == 429:
                    retry_after = min(float(resp.headers.get("Retry-After", "15")), 35.0)
                    wait_s = max(retry_after, 5.0) + 0.5
                    logger.warning("Coinalyze 429; sleeping %.1fs...", wait_s)
                    time.sleep(wait_s)
                    continue
                if resp.status_code in (500, 502, 503, 504):
                    time.sleep(2.0 * (attempt + 1))
                    continue
                resp.raise_for_status()
                return resp.json()
            except RuntimeError:
                raise
            except Exception as exc:
                if attempt == 3:
                    raise RuntimeError(f"Coinalyze API {path} failed: {exc}") from exc
                time.sleep(2.0 * (attempt + 1))
        raise RuntimeError(f"Coinalyze API {path} exhausted retries")


def prescan_gate_4h_oi(
    universe: dict[str, list[CoinMeta]],
    min_current_oi_usd: float,
) -> dict[str, float]:
    """
    Concurrently pre-screen 4H OI change % across all active >=$5M altcoins on Gate.io
    using a Keep-Alive connection pool (~8-25s total).
    Returns mapping: canonical_symbol -> oi_chg_4h_pct.
    """
    t0 = time.monotonic()
    session = requests.Session()
    session.headers.update({"Accept": "application/json", "User-Agent": "scan-shanzhai/2.0"})
    session.mount("https://", HTTPAdapter(pool_connections=12, pool_maxsize=12, max_retries=2))

    try:
        resp = session.get(GATE_CONTRACTS_URL, timeout=15)
        resp.raise_for_status()
        raw_contracts = resp.json()
    except Exception as exc:
        logger.warning("Gate pre-scan unavailable (%s); falling back to Coinalyze pre-scan.", exc)
        return {}

    to_check: list[tuple[str, str]] = []  # (contract_name, canonical_symbol)
    seen_canon: set[str] = set()
    for item in raw_contracts:
        if item.get("in_delisting"):
            continue
        name = str(item.get("name") or "")
        if not name.endswith("_USDT"):
            continue
        norm = normalize_contract_base(name[:-5], universe)
        if not norm:
            continue
        canon_sym, mult = norm
        if canon_sym in seen_canon:
            continue

        mark_price = float(item.get("mark_price") or 0.0)
        quanto = float(item.get("quanto_multiplier") or 1.0)
        size = float(item.get("position_size") or 0.0)
        oi_usd = size * quanto * mark_price
        if mark_price <= 0 or oi_usd < max(min_current_oi_usd * 0.4, 30_000.0):
            continue

        implied_spot = mark_price / mult
        if not any(
            0.25 <= (implied_spot / m.price) <= 4.0 for m in universe[canon_sym] if m.price > 0
        ):
            continue

        seen_canon.add(canon_sym)
        to_check.append((name, canon_sym))

    def fetch_4h_chg(pair: tuple[str, str]) -> tuple[str, float | None]:
        cname, csym = pair
        try:
            r = session.get(
                GATE_STATS_URL,
                params={"contract": cname, "interval": "1h", "limit": 6},
                timeout=10,
            )
            if r.status_code != 200:
                return csym, None
            stats = r.json()
            pts = sorted(
                [
                    (int(s["time"]), float(s["open_interest_usd"]))
                    for s in stats
                    if s.get("time") and s.get("open_interest_usd") is not None
                ],
                key=lambda x: x[0],
            )
            if len(pts) < 5:
                return csym, None
            oi_now = pts[-1][1]
            oi_4h = pts[-5][1]
            if oi_now <= 0 or oi_4h <= 0:
                return csym, None
            return csym, (oi_now - oi_4h) / oi_4h * 100.0
        except Exception:
            return csym, None

    scores: dict[str, float] = {}
    with ThreadPoolExecutor(max_workers=12) as pool:
        for csym, chg in pool.map(fetch_4h_chg, to_check):
            if chg is not None:
                scores[csym] = chg

    logger.info(
        "Fast 4H OI pre-scan scored %d/%d altcoins in %.1fs.",
        len(scores),
        len(to_check),
        time.monotonic() - t0,
    )
    return scores


def aggregate_coin_metrics(
    coin_meta: CoinMeta,
    contracts: list[ContractInfo],
    now_ts: int,
    price_chg_4h_pct: float | None = None,
) -> ScanResult | None:
    active = [c for c in contracts if c.current_oi_usd > 0]
    if not active:
        return None

    oi_now = sum(c.current_oi_usd for c in active)
    if oi_now <= 0:
        return None

    now_hour = (now_ts // 3600) * 3600

    def oi_at_target(target_ts: int) -> float | None:
        total = 0.0
        has_any = False
        for c in active:
            if not c.history:
                continue
            first_t = c.history[0][0]
            if target_ts < first_t - 3600:
                continue
            chosen_val: float | None = None
            chosen_t = 0
            for t, val in c.history:
                if t <= target_ts + 1800:
                    chosen_t = t
                    chosen_val = val
                else:
                    break
            if chosen_val is not None and (target_ts - chosen_t) <= 8 * 3600:
                total += max(chosen_val, 0.0)
                has_any = True
        return total if (has_any and total > 0) else None

    oi_4h = oi_at_target(now_hour - 4 * 3600)
    oi_24h = oi_at_target(now_hour - 24 * 3600)
    oi_48h = oi_at_target(now_hour - 48 * 3600)

    oi_chg_4h = ((oi_now - oi_4h) / oi_4h * 100.0) if (oi_4h and oi_4h > 0) else None
    oi_chg_24h = ((oi_now - oi_24h) / oi_24h * 100.0) if (oi_24h and oi_24h > 0) else None
    mult_1d = (oi_now / oi_24h) if (oi_24h and oi_24h > 0) else None
    mult_2d = (oi_now / oi_48h) if (oi_48h and oi_48h > 0) else None

    return ScanResult(
        symbol=coin_meta.symbol,
        name=coin_meta.name,
        price=coin_meta.price,
        market_cap=coin_meta.market_cap,
        volume_24h=coin_meta.volume_24h,
        price_chg_24h_pct=coin_meta.price_chg_24h_pct,
        price_chg_4h_pct=price_chg_4h_pct,
        oi_now_usd=oi_now,
        oi_4h_ago_usd=oi_4h,
        oi_24h_ago_usd=oi_24h,
        oi_48h_ago_usd=oi_48h,
        oi_chg_4h_pct=oi_chg_4h,
        oi_chg_24h_pct=oi_chg_24h,
        mult_1d=mult_1d,
        mult_2d=mult_2d,
    )


def compute_exchange_ranks(exchanges_payload: list[dict[str, Any]]) -> dict[str, int]:
    ranks: dict[str, int] = {}
    for ex in exchanges_payload or []:
        code = str(ex.get("code") or "")
        name_low = str(ex.get("name") or "").lower()
        rank = 99
        for idx, kw in enumerate(TIER1_EXCHANGE_KEYWORDS):
            if kw in name_low:
                rank = idx
                break
        ranks[code] = rank
    return ranks


def quote_priority(quote: str) -> int:
    q = quote.upper()
    if q == "USDT":
        return 0
    if q == "USDC":
        return 1
    if q == "USD":
        return 2
    return 3


def scan_top20_via_coinalyze(
    api_key: str,
    universe: dict[str, list[CoinMeta]],
    top_n: int = 20,
    min_current_oi_usd: float = 100_000.0,
) -> list[ScanResult]:
    """
    1. Pre-screen 4H OI change % across all >=$5M altcoins (concurrent Gate + Coinalyze gap-fill).
    2. Take only the top candidates by 4H OI change % (top_n + small buffer of 5) and run
       exact Coinalyze multi-exchange aggregation & 1D/2D multiple calculation (~12-18 API calls).
    """
    t_start = time.monotonic()
    now_ts = int(time.time())
    client = CoinalyzeClient(api_key=api_key)

    # Concurrent 4H pre-scan
    prescan_scores = prescan_gate_4h_oi(universe, min_current_oi_usd=min_current_oi_usd)

    exchanges_raw = client.get("/exchanges")
    ex_ranks = compute_exchange_ranks(exchanges_raw)
    markets = client.get("/future-markets")

    allowed_quotes = {"USDT", "USDC", "USD", ""}
    contracts_by_coin: dict[str, list[ContractInfo]] = {}
    for m in markets or []:
        if not m.get("is_perpetual"):
            continue
        if m.get("expire_at") not in (None, 0):
            continue
        quote = str(m.get("quote_asset") or "").strip().upper()
        if quote not in allowed_quotes:
            continue
        norm = normalize_contract_base(str(m.get("base_asset") or ""), universe)
        if not norm:
            continue
        canon_sym, mult = norm
        sc = str(m.get("symbol") or "").strip()
        ex_code = str(m.get("exchange") or "").strip()
        if not sc:
            continue
        contracts_by_coin.setdefault(canon_sym, []).append(
            ContractInfo(
                symbol=sc,
                exchange=ex_code,
                exchange_rank=ex_ranks.get(ex_code, 99),
                base_asset=str(m.get("base_asset") or ""),
                quote_asset=quote,
                canonical_symbol=canon_sym,
                multiplier=mult,
            )
        )

    # Sort each coin's contracts by Tier-1 exchange priority (Binance -> Bybit -> OKX -> Hyperliquid -> Bitget -> Gate)
    for clist in contracts_by_coin.values():
        clist.sort(key=lambda c: (c.exchange_rank, quote_priority(c.quote_asset)))

    # Gap-fill 4H OI change for coins on Tier-1 exchanges (Binance/Bybit/OKX/Hyperliquid/Bitget) not covered by Gate
    uncovered_leads: list[ContractInfo] = []
    for sym, clist in contracts_by_coin.items():
        if sym in prescan_scores:
            continue
        # Only gap-fill coins listed on Tier-1 exchanges (avoids dead obscure contracts)
        if clist[0].exchange_rank <= 5:
            uncovered_leads.append(clist[0])

    # Cap gap-fill to top 20 non-Gate Tier-1 coins (1 single API batch) for ultra-fast runtime
    uncovered_leads.sort(key=lambda c: (c.exchange_rank, -universe[c.canonical_symbol][0].market_cap))
    uncovered_leads = uncovered_leads[:20]

    if uncovered_leads:
        logger.info("Coinalyze gap-filling 4H OI for %d non-Gate Tier-1 coins...", len(uncovered_leads))
        lead_map = {c.symbol: c.canonical_symbol for c in uncovered_leads}
        for batch in chunked(list(lead_map.keys()), 20):
            data = client.get(
                "/open-interest-history",
                params={
                    "symbols": ",".join(batch),
                    "interval": "1hour",
                    "from": now_ts - 6 * 3600,
                    "to": now_ts + 60,
                    "convert_to_usd": "true",
                },
            )
            for row in data or []:
                sc = row.get("symbol")
                hist = row.get("history") or []
                if sc in lead_map and len(hist) >= 5:
                    pts = sorted(
                        [
                            (int(h["t"]), float(h["c"]))
                            for h in hist
                            if h.get("t") is not None and h.get("c") is not None
                        ],
                        key=lambda x: x[0],
                    )
                    if len(pts) >= 5 and pts[-1][0] >= now_ts - 6 * 3600:
                        oi_now = pts[-1][1]
                        oi_4h = pts[-5][1]
                        if oi_now >= min_current_oi_usd * 0.5 and oi_4h > 0:
                            prescan_scores[lead_map[sc]] = (oi_now - oi_4h) / oi_4h * 100.0

    # Rank all Coinalyze-supported >=$5M altcoins by 4H OI change descending and take Top (top_n + 3 buffer)
    ranked_syms = [
        sym for sym, _ in sorted(prescan_scores.items(), key=lambda kv: kv[1], reverse=True)
        if sym in contracts_by_coin
    ]
    shortlist_syms = ranked_syms[: top_n + 3]
    logger.info(
        "Selected Top %d candidates by 4H OI change for exact Coinalyze 1D/2D multiple check.",
        len(shortlist_syms),
    )

    # Keep top 2 Tier-1 exchange contracts (e.g., Binance + Bybit) per shortlisted coin (~44 symbols = 3 calls!)
    shortlist_contracts: dict[str, ContractInfo] = {}
    coin_shortlist_map: dict[str, list[ContractInfo]] = {}
    for sym in shortlist_syms:
        picked = contracts_by_coin[sym][:2]
        coin_shortlist_map[sym] = picked
        for c in picked:
            shortlist_contracts[c.symbol] = c

    # Single-pass 54h hourly OI history (includes live unclosed candle at pts[-1]!)
    fresh_cutoff = now_ts - 6 * 3600
    for batch in chunked(list(shortlist_contracts.keys()), 20):
        data = client.get(
            "/open-interest-history",
            params={
                "symbols": ",".join(batch),
                "interval": "1hour",
                "from": now_ts - 54 * 3600,
                "to": now_ts + 60,
                "convert_to_usd": "true",
            },
        )
        for row in data or []:
            sc = row.get("symbol")
            hist = row.get("history") or []
            if sc in shortlist_contracts and hist:
                pts = sorted(
                    [
                        (int(h["t"]), float(h["c"]))
                        for h in hist
                        if h.get("t") is not None and h.get("c") is not None
                    ],
                    key=lambda x: x[0],
                )
                if pts and pts[-1][0] >= fresh_cutoff and pts[-1][1] > 0:
                    shortlist_contracts[sc].history = pts
                    shortlist_contracts[sc].current_oi_usd = pts[-1][1]
                    shortlist_contracts[sc].last_update = pts[-1][0]

    # Fetch 6h OHLCV ONLY for the #1 highest-OI active contract of each shortlisted coin (~1-2 API calls!)
    lead_contracts: list[ContractInfo] = []
    for sym in shortlist_syms:
        valid_c = [c for c in coin_shortlist_map[sym] if c.current_oi_usd >= 5_000.0]
        if sum(c.current_oi_usd for c in valid_c) < min_current_oi_usd:
            continue
        valid_c.sort(key=lambda c: c.current_oi_usd, reverse=True)
        coin_shortlist_map[sym] = valid_c
        lead_contracts.append(valid_c[0])

    ohlcv_by_symbol: dict[str, list[dict[str, Any]]] = {}
    for batch in chunked([c.symbol for c in lead_contracts], 20):
        data = client.get(
            "/ohlcv-history",
            params={
                "symbols": ",".join(batch),
                "interval": "1hour",
                "from": now_ts - 6 * 3600,
                "to": now_ts + 60,
            },
        )
        for row in data or []:
            sc = row.get("symbol")
            hist = row.get("history") or []
            if sc and hist:
                ohlcv_by_symbol[sc] = sorted(hist, key=lambda h: int(h["t"]))

    # Verify spot price alignment, extract 4H price change, and compute aggregated metrics
    verified: list[ScanResult] = []
    for lead in lead_contracts:
        sym = lead.canonical_symbol
        clist = coin_shortlist_map[sym]
        candles = ohlcv_by_symbol.get(lead.symbol, [])

        chosen_meta: CoinMeta | None = None
        p_chg_4h: float | None = None
        if candles:
            c_now = float(candles[-1]["c"])
            implied_spot = c_now / lead.multiplier if lead.multiplier > 0 else c_now
            for meta in universe[sym]:
                ratio = implied_spot / meta.price if meta.price > 0 else 0.0
                if 0.25 <= ratio <= 4.0:
                    chosen_meta = meta
                    break
            if not chosen_meta:
                logger.info("Dropped %s (contract/spot price collision).", sym)
                continue

            target_4h_ts = int(candles[-1]["t"]) - 4 * 3600
            c_4h: float | None = None
            for cd in candles:
                if int(cd["t"]) <= target_4h_ts + 1800:
                    c_4h = float(cd["c"])
            if c_4h and c_4h > 0:
                p_chg_4h = (c_now - c_4h) / c_4h * 100.0
        else:
            chosen_meta = universe[sym][0]

        res = aggregate_coin_metrics(
            chosen_meta, clist, now_ts=now_ts, price_chg_4h_pct=p_chg_4h
        )
        if res and res.oi_chg_4h_pct is not None and res.oi_now_usd >= min_current_oi_usd:
            verified.append(res)

    verified.sort(
        key=lambda r: r.oi_chg_4h_pct if r.oi_chg_4h_pct is not None else -1e9,
        reverse=True,
    )
    top_results = verified[:top_n]
    logger.info(
        "Coinalyze Top-%d scan finished in %.1fs (%d Coinalyze API calls).",
        len(top_results),
        time.monotonic() - t_start,
        client.call_count,
    )
    return top_results


def scan_via_demo_public(
    universe: dict[str, list[CoinMeta]],
    top_n: int = 20,
    min_current_oi_usd: float = 100_000.0,
) -> list[ScanResult]:
    """Opt-in local demo mode (--demo-public) when COINALYZE_API_KEY is not set."""
    now_ts = int(time.time())
    prescan_scores = prescan_gate_4h_oi(universe, min_current_oi_usd=min_current_oi_usd)
    top_syms = [s for s, _ in sorted(prescan_scores.items(), key=lambda kv: kv[1], reverse=True)][
        : top_n + 4
    ]

    session = requests.Session()
    session.headers.update({"Accept": "application/json", "User-Agent": "scan-shanzhai/2.0"})
    results: list[ScanResult] = []
    for sym in top_syms:
        cname = f"{sym}_USDT"
        try:
            st_resp = session.get(
                GATE_STATS_URL,
                params={"contract": cname, "interval": "1h", "limit": 52},
                timeout=12,
            )
            if st_resp.status_code != 200:
                continue
            pts = sorted(
                [
                    (int(s["time"]), float(s["open_interest_usd"]))
                    for s in st_resp.json()
                    if s.get("time") and s.get("open_interest_usd") is not None
                ],
                key=lambda x: x[0],
            )
            if not pts or pts[-1][1] < min_current_oi_usd:
                continue
            p_chg_4h: float | None = None
            k_resp = session.get(
                GATE_CANDLES_URL,
                params={"contract": cname, "interval": "1h", "limit": 6},
                timeout=10,
            )
            if k_resp.status_code == 200:
                kl = k_resp.json()
                if len(kl) >= 5 and float(kl[-5]["c"]) > 0:
                    p_chg_4h = (float(kl[-1]["c"]) - float(kl[-5]["c"])) / float(kl[-5]["c"]) * 100.0

            ci = ContractInfo(
                symbol=cname,
                exchange="GATE",
                exchange_rank=5,
                base_asset=sym,
                quote_asset="USDT",
                canonical_symbol=sym,
                current_oi_usd=pts[-1][1],
                last_update=now_ts,
                history=pts,
            )
            res = aggregate_coin_metrics(
                universe[sym][0], [ci], now_ts=now_ts, price_chg_4h_pct=p_chg_4h
            )
            if res and res.oi_chg_4h_pct is not None:
                results.append(res)
        except Exception:
            continue

    results.sort(
        key=lambda r: r.oi_chg_4h_pct if r.oi_chg_4h_pct is not None else -1e9,
        reverse=True,
    )
    return results[:top_n]


def format_usd_compact(val: float | None) -> str:
    if val is None:
        return "n/a"
    abs_v = abs(val)
    if abs_v >= 1_000_000_000:
        return f"${val / 1_000_000_000:.2f}b"
    if abs_v >= 1_000_000:
        return f"${val / 1_000_000:.2f}m"
    if abs_v >= 1_000:
        return f"${val / 1_000:.1f}k"
    return f"${val:.0f}"


def format_price(price: float) -> str:
    if price >= 100:
        return f"{price:.2f}"
    if price >= 1:
        return f"{price:.4f}"
    if price >= 0.01:
        return f"{price:.6f}"
    if price >= 0.0001:
        return f"{price:.7f}"
    return f"{price:.8f}"


def format_pct(pct: float | None) -> str:
    if pct is None:
        return "n/a"
    sign = "+" if pct >= 0 else ""
    return f"{sign}{pct:.2f}%"


def format_mult(mult: float | None) -> str:
    if mult is None:
        return "n/a"
    return f"{mult:.2f}x"


def build_telegram_messages(
    items: list[ScanResult],
    min_market_cap: float,
    min_multiple: float,
    top_n: int,
    symbol_suffix: str = "USDT",
    is_test_top: bool = False,
) -> list[str]:
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    title = (
        "<b>Coinalyze OI (测试连通 Top 5)</b>"
        if is_test_top
        else "<b>Coinalyze OI 异动榜</b>"
    )
    filter_desc = (
        f"Filter: MktCap &gt;= {format_usd_compact(min_market_cap)} | 4H OI Top {top_n} (当前暂无 &gt;={min_multiple:.1f}x，展示前5)"
        if is_test_top
        else f"Filter: MktCap &gt;= {format_usd_compact(min_market_cap)} | 4H OI Top {top_n} &amp; 1D/2D &gt;= {min_multiple:.2f}x"
    )
    header = f"{title}\n\nTime: {now_str}\n\n{filter_desc}\n\n"

    blocks: list[str] = []
    for idx, r in enumerate(items, start=1):
        display_sym = html.escape(f"{r.symbol}{symbol_suffix}")
        line1 = f"<b>{idx}. {display_sym}</b> 24H {format_pct(r.price_chg_24h_pct)} | 4H {format_pct(r.price_chg_4h_pct)}"
        line2 = (
            f"Price {format_price(r.price)} | "
            f"MktCap {format_usd_compact(r.market_cap)} | "
            f"Vol {format_usd_compact(r.volume_24h)}"
        )
        line3 = (
            f"OI {format_usd_compact(r.oi_now_usd)} | "
            f"4H {format_pct(r.oi_chg_4h_pct)} | "
            f"24H {format_pct(r.oi_chg_24h_pct)}"
        )
        line4 = f"Multiple 1D {format_mult(r.mult_1d)} | 2D {format_mult(r.mult_2d)}"
        blocks.append(f"{line1}\n{line2}\n{line3}\n{line4}")

    messages: list[str] = []
    current = header
    for block in blocks:
        candidate = f"{current}\n{block}\n"
        if len(candidate) > 3900 and current != header:
            messages.append(current.rstrip())
            current = f"{title} (续)\n\n{block}\n"
        else:
            current = candidate
    if current.strip():
        messages.append(current.rstrip())
    return messages


def load_sent_cache(cache_path: Path) -> dict[str, dict[str, float]]:
    if not cache_path.exists():
        return {}
    try:
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return raw
    except Exception as exc:
        logger.warning("Could not parse cache %s: %s", cache_path, exc)
    return {}


def save_sent_cache(
    cache_path: Path, cache: dict[str, dict[str, float]], retention_hours: float = 72.0
) -> None:
    cutoff = time.time() - retention_hours * 3600
    cleaned = {
        sym: info
        for sym, info in cache.items()
        if isinstance(info, dict) and float(info.get("ts", 0)) >= cutoff
    }
    cache_path.parent.mkdir(parents=True, exist_ok=True)
    cache_path.write_text(json.dumps(cleaned, indent=2, sort_keys=True), encoding="utf-8")


def filter_with_cooldown(
    candidates: list[ScanResult],
    cache: dict[str, dict[str, float]],
    cooldown_hours: float,
    retrigger_jump: float = 3.0,
) -> list[ScanResult]:
    now = time.time()
    fresh: list[ScanResult] = []
    for item in candidates:
        prev = cache.get(item.symbol)
        if prev:
            age_hours = (now - float(prev.get("ts", 0))) / 3600.0
            prev_mult = float(prev.get("max_mult", 0.0))
            if age_hours < cooldown_hours and (item.max_multiple - prev_mult) < retrigger_jump:
                logger.info(
                    "Skipping %s (already alerted %.1fh ago at %.2fx, current %.2fx)",
                    item.symbol,
                    age_hours,
                    prev_mult,
                    item.max_multiple,
                )
                continue
        fresh.append(item)
    return fresh


def send_telegram_messages(bot_token: str, chat_id: str, messages: list[str]) -> None:
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    for msg in messages:
        resp = requests.post(
            url,
            json={
                "chat_id": chat_id,
                "text": msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=20,
        )
        if resp.status_code != 200:
            raise RuntimeError(
                f"Telegram sendMessage failed ({resp.status_code}): {resp.text}"
            )
        time.sleep(0.4)


def print_leaderboard(results: list[ScanResult], limit: int = 20) -> None:
    logger.info("--- Top %d Altcoins Sorted by OI CHG 4H (MktCap >= $5M) ---", min(limit, len(results)))
    for i, r in enumerate(results[:limit], start=1):
        flag = " ★>=5x" if r.max_multiple >= 5.0 else ""
        logger.info(
            "%2d. %-10s | MktCap %-8s | OI %-8s | OI_4H %-9s | OI_24H %-9s | 1D %-6s | 2D %-6s%s",
            i,
            r.symbol,
            format_usd_compact(r.market_cap),
            format_usd_compact(r.oi_now_usd),
            format_pct(r.oi_chg_4h_pct),
            format_pct(r.oi_chg_24h_pct),
            format_mult(r.mult_1d),
            format_mult(r.mult_2d),
            flag,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coinalyze Altcoin 5x OI Surge Scanner (Fast Top-20)")
    parser.add_argument(
        "--top-n",
        type=int,
        default=int(os.getenv("TOP_N_CANDIDATES", "20")),
        help="Number of top OI CHG 4H candidates to inspect for >=5x multiple (default: 20)",
    )
    parser.add_argument(
        "--min-mkt-cap",
        type=float,
        default=float(os.getenv("MIN_MARKET_CAP_USD", "5000000")),
        help="Minimum market cap in USD (default: 5,000,000)",
    )
    parser.add_argument(
        "--min-multiple",
        type=float,
        default=float(os.getenv("MIN_OI_MULTIPLE", "5.0")),
        help="Minimum 1D or 2D OI multiple to trigger push (default: 5.0)",
    )
    parser.add_argument(
        "--min-oi-usd",
        type=float,
        default=float(os.getenv("MIN_CURRENT_OI_USD", "100000")),
        help="Minimum current aggregated OI in USD (default: 100,000)",
    )
    parser.add_argument(
        "--cooldown-hours",
        type=float,
        default=float(os.getenv("COOLDOWN_HOURS", "12")),
        help="Deduplication cooldown window in hours per symbol (default: 12)",
    )
    parser.add_argument(
        "--cache-file",
        type=Path,
        default=Path(os.getenv("STATE_CACHE_FILE", "state/sent_cache.json")),
        help="Path to deduplication state JSON file",
    )
    parser.add_argument(
        "--test-push-top",
        action="store_true",
        default=os.getenv("TEST_PUSH_TOP", "").lower() in ("1", "true", "yes"),
        help="If no >=5x coins found in Top 20, push Top 5 to test Telegram delivery",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print formatted Telegram message to stdout without sending to Telegram",
    )
    parser.add_argument(
        "--demo-public",
        action="store_true",
        help="Opt-in local demo mode when COINALYZE_API_KEY is not set",
    )
    return parser.parse_args()


def main() -> int:
    t_boot = time.monotonic()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    args = parse_args()
    coinalyze_key = os.getenv("COINALYZE_API_KEY", "").strip()
    tg_token = os.getenv("TG_BOT_TOKEN", "").strip()
    tg_chat_id = os.getenv("TG_CHAT_ID", DEFAULT_TG_CHAT_ID).strip() or DEFAULT_TG_CHAT_ID
    symbol_suffix = os.getenv("SYMBOL_SUFFIX", "USDT")
    extra_excl_env = os.getenv("EXTRA_EXCLUDED_SYMBOLS", "")
    extra_excluded = {s for s in extra_excl_env.split(",") if s.strip()}

    if not coinalyze_key and not args.demo_public:
        logger.error(
            "Missing COINALYZE_API_KEY secret. Please add COINALYZE_API_KEY in GitHub Secrets."
        )
        return 1

    if not args.dry_run and not tg_token:
        logger.error("Missing TG_BOT_TOKEN secret. Please add TG_BOT_TOKEN in GitHub Secrets.")
        return 1

    universe = fetch_fast_universe(
        min_market_cap=args.min_mkt_cap,
        extra_excluded=extra_excluded,
    )

    if coinalyze_key:
        top_candidates = scan_top20_via_coinalyze(
            api_key=coinalyze_key,
            universe=universe,
            top_n=args.top_n,
            min_current_oi_usd=args.min_oi_usd,
        )
    else:
        top_candidates = scan_via_demo_public(
            universe=universe,
            top_n=args.top_n,
            min_current_oi_usd=args.min_oi_usd,
        )

    print_leaderboard(top_candidates, limit=args.top_n)

    qualified = [
        r
        for r in top_candidates
        if (r.mult_1d is not None and r.mult_1d >= args.min_multiple)
        or (r.mult_2d is not None and r.mult_2d >= args.min_multiple)
    ]

    cache = load_sent_cache(args.cache_file)
    to_notify = filter_with_cooldown(
        qualified, cache=cache, cooldown_hours=args.cooldown_hours
    )

    is_test_top = False
    if not to_notify and args.test_push_top and top_candidates:
        logger.info(
            "0 coins in Top %d currently >= %.2fx; TEST_PUSH_TOP enabled -> pushing Top 5 to verify Telegram.",
            args.top_n,
            args.min_multiple,
        )
        to_notify = top_candidates[:5]
        is_test_top = True

    if not to_notify:
        logger.info(
            "Completed in %.1fs: %d qualified (>= %.2fx) in Top %d, 0 new after cooldown. Nothing to push.",
            time.monotonic() - t_boot,
            len(qualified),
            args.min_multiple,
            args.top_n,
        )
        save_sent_cache(args.cache_file, cache)
        return 0

    messages = build_telegram_messages(
        to_notify,
        min_market_cap=args.min_mkt_cap,
        min_multiple=args.min_multiple,
        top_n=args.top_n,
        symbol_suffix=symbol_suffix,
        is_test_top=is_test_top,
    )

    if args.dry_run:
        print("\n================ DRY RUN TELEGRAM PREVIEW ================\n")
        for m in messages:
            print(m)
            print("\n----------------------------------------------------------\n")
        logger.info("Total dry-run runtime: %.1fs", time.monotonic() - t_boot)
        return 0

    logger.info(
        "Sending %d Telegram message(s) (%d coins) to channel %s...",
        len(messages),
        len(to_notify),
        tg_chat_id,
    )
    send_telegram_messages(bot_token=tg_token, chat_id=tg_chat_id, messages=messages)
    logger.info("Telegram push succeeded! Total runtime: %.1fs", time.monotonic() - t_boot)

    if not is_test_top:
        now_epoch = time.time()
        for item in to_notify:
            cache[item.symbol] = {
                "ts": now_epoch,
                "max_mult": round(item.max_multiple, 4),
            }
        save_sent_cache(args.cache_file, cache)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
