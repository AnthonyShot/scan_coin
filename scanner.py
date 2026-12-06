#!/usr/bin/env python3
"""
Coinalyze Altcoin Open Interest Surge Scanner -> Telegram Channel Notifier.

Workflow:
1. Fetch active crypto assets from CoinGecko and strictly filter out:
   - Market Cap == n/a (including tokenized stocks/ETFs/commodities)
   - Market Cap < $5,000,000 (configurable via MIN_MARKET_CAP_USD)
   - Stablecoins, wrapped assets, and BTC/ETH majors
2. Fetch perpetual futures Open Interest & hourly OI history across all exchanges
   via the official Coinalyze REST API (https://api.coinalyze.net/v1).
3. Aggregate USD Open Interest per coin, compute:
   - OI CHG 4H %  (used for descending sort, matching Coinalyze UI)
   - OI CHG 24H %
   - Multiple 1D  (Current OI / OI 24h ago)
   - Multiple 2D  (Current OI / OI 48h ago)
4. Verify contract underlying prices against CoinGecko spot prices (via 1h OHLCV)
   to eliminate ticker collisions (e.g., tokenized stocks sharing a meme ticker)
   and extract 4H price change %.
5. Filter coins where Multiple 1D >= 5.0x OR Multiple 2D >= 5.0x, sort by
   OI CHG 4H descending, apply cooldown deduplication, and push to Telegram.
"""

from __future__ import annotations

import argparse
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

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("scan_shanzhai")

COINALYZE_BASE_URL = "https://api.coinalyze.net/v1"
COINGECKO_MARKETS_URL = "https://api.coingecko.com/api/v3/coins/markets"
DEFAULT_TG_CHAT_ID = "-1003878866306"

# Stablecoins, wrapped tokens, liquid staking derivatives, and non-altcoin majors
EXCLUDED_SYMBOLS: set[str] = {
    # Majors
    "BTC", "ETH",
    # Stablecoins
    "USDT", "USDC", "DAI", "FDUSD", "USDE", "USDD", "TUSD", "PYUSD", "FRAX",
    "BUSD", "USDS", "USD0", "USD1", "USDY", "GHO", "LUSD", "CRVUSD", "MIM",
    "USDP", "EURC", "EURS", "RLUSD", "USDX", "DEUSD", "USR", "AUSD", "SATUSD",
    # Wrapped / staked BTC & ETH & SOL derivatives
    "WBTC", "TBTC", "CBBTC", "LBTC", "SOLVBTC", "FBTC", "EBTC", "BTCB", "RENBTC",
    "WETH", "STETH", "WSTETH", "WEETH", "EETH", "CBETH", "RETH", "RSETH",
    "EZETH", "METH", "SWETH", "PUFETH", "CMETH", "FRXETH", "SFRXETH", "OSETH",
    "JITOSOL", "MSOL", "BSOL", "BNSOL", "JUPSOL", "INF",
    # Gold / silver / commodities tokens
    "XAUT", "PAXG", "KAU", "XAU", "XAG", "KAG", "SLVON", "GLDON",
}

# Substrings in CoinGecko `id` or `name` identifying tokenized stocks/ETFs/RWAs
# (which show Mkt Cap = n/a on Coinalyze and are not crypto altcoins)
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

# Known contract multiplier prefixes used by futures exchanges (e.g., 1000PEPE, 1MBABYDOGE, kBONK)
MULTIPLIER_PREFIXES: tuple[tuple[str, float], ...] = (
    ("1000000", 1_000_000.0),
    ("100000", 100_000.0),
    ("10000", 10_000.0),
    ("1000", 1_000.0),
    ("100", 100.0),
    ("1M", 1_000_000.0),
    ("K", 1_000.0),
)


@dataclass
class CoinMeta:
    cg_id: str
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
    base_asset: str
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


def normalize_contract_base(
    raw_base: str, universe: dict[str, list[CoinMeta]]
) -> tuple[str, float] | None:
    """
    Map exchange contract base_asset (e.g., 'POWER', '1000PEPE', 'kBONK')
    to (canonical_symbol, contract_price_multiplier) if present in our >=$5M universe.
    """
    if not raw_base:
        return None
    upper = raw_base.strip().upper()

    # Exact match first (prevents breaking symbols like '1INCH' or 'KAS')
    if upper in universe:
        return upper, 1.0

    for prefix, mult in MULTIPLIER_PREFIXES:
        if upper.startswith(prefix) and len(upper) > len(prefix):
            stripped = upper[len(prefix) :]
            if stripped in universe:
                return stripped, mult

    return None


def fetch_coingecko_universe(
    min_market_cap: float = 5_000_000.0,
    extra_excluded: set[str] | None = None,
    max_pages: int = 12,
) -> dict[str, list[CoinMeta]]:
    """
    Fetch all cryptocurrencies with valid Market Cap >= min_market_cap from CoinGecko.
    Coins with Market Cap == n/a (None/0) or < min_market_cap are excluded.
    Returns mapping: UPPER_SYMBOL -> list[CoinMeta] (sorted by market_cap desc).
    """
    excluded = set(EXCLUDED_SYMBOLS)
    if extra_excluded:
        excluded |= {s.strip().upper() for s in extra_excluded if s.strip()}

    session = requests.Session()
    headers = {
        "Accept": "application/json",
        "User-Agent": "scan-shanzhai/1.0",
    }
    cg_api_key = os.getenv("COINGECKO_API_KEY", "").strip()
    if cg_api_key:
        headers["x-cg-demo-api-key"] = cg_api_key

    universe: dict[str, list[CoinMeta]] = {}
    total_kept = 0

    for page in range(1, max_pages + 1):
        params = {
            "vs_currency": "usd",
            "order": "market_cap_desc",
            "per_page": 250,
            "page": page,
            "sparkline": "false",
            "price_change_percentage": "24h",
        }
        rows: list[dict[str, Any]] = []
        for attempt in range(4):
            try:
                resp = session.get(
                    COINGECKO_MARKETS_URL, headers=headers, params=params, timeout=20
                )
                if resp.status_code == 429:
                    wait_s = int(resp.headers.get("Retry-After", "15"))
                    logger.warning("CoinGecko rate limit hit on page %d, waiting %ds...", page, wait_s)
                    time.sleep(max(wait_s, 10))
                    continue
                resp.raise_for_status()
                rows = resp.json()
                break
            except Exception as exc:
                if attempt == 3:
                    raise RuntimeError(f"Failed fetching CoinGecko page {page}: {exc}") from exc
                time.sleep(3 * (attempt + 1))

        if not rows:
            break

        reached_floor = False
        for item in rows:
            mcap = item.get("market_cap")
            price = item.get("current_price")
            if mcap is None or price is None or price <= 0:
                continue
            if float(mcap) < min_market_cap:
                reached_floor = True
                continue

            sym = str(item.get("symbol", "")).strip().upper()
            if not sym or sym in excluded:
                continue

            cg_id_str = str(item.get("id", ""))
            name_str = str(item.get("name", sym))
            haystack = f"{cg_id_str} {name_str}".lower()
            if any(marker in haystack for marker in TOKENIZED_EQUITY_MARKERS):
                continue

            chg_24h = item.get("price_change_percentage_24h")
            meta = CoinMeta(
                cg_id=cg_id_str,
                symbol=sym,
                name=name_str,
                price=float(price),
                market_cap=float(mcap),
                volume_24h=float(item.get("total_volume") or 0.0),
                price_chg_24h_pct=float(chg_24h) if chg_24h is not None else None,
            )
            universe.setdefault(sym, []).append(meta)
            total_kept += 1

        if reached_floor:
            break
        time.sleep(2.2)

    for sym_list in universe.values():
        sym_list.sort(key=lambda c: c.market_cap, reverse=True)

    logger.info(
        "CoinGecko universe loaded: %d coins (%d unique tickers) with Mkt Cap >= $%.2fm",
        total_kept,
        len(universe),
        min_market_cap / 1e6,
    )
    return universe


class CoinalyzeClient:
    """Rate-limited client for Coinalyze Official API v1 (40 req/min free tier)."""

    def __init__(self, api_key: str, min_interval_sec: float = 1.58) -> None:
        self.api_key = api_key
        self.min_interval_sec = min_interval_sec
        self._last_call_ts = 0.0
        self.session = requests.Session()
        self.session.headers.update(
            {
                "api_key": api_key,
                "Accept": "application/json",
                "User-Agent": "scan-shanzhai/1.0",
            }
        )

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        url = f"{COINALYZE_BASE_URL}{path}"
        for attempt in range(5):
            elapsed = time.monotonic() - self._last_call_ts
            if elapsed < self.min_interval_sec:
                time.sleep(self.min_interval_sec - elapsed)

            try:
                self._last_call_ts = time.monotonic()
                resp = self.session.get(url, params=params, timeout=25)
                if resp.status_code == 401:
                    raise RuntimeError(
                        "Coinalyze API returned 401 Unauthorized: please check COINALYZE_API_KEY."
                    )
                if resp.status_code == 429:
                    retry_after = float(resp.headers.get("Retry-After", "15"))
                    wait_s = max(retry_after, 5.0) + 1.0
                    logger.warning("Coinalyze 429 rate limit; sleeping %.1fs...", wait_s)
                    time.sleep(wait_s)
                    continue
                if resp.status_code in (500, 502, 503, 504):
                    time.sleep(3.0 * (attempt + 1))
                    continue
                resp.raise_for_status()
                return resp.json()
            except RuntimeError:
                raise
            except Exception as exc:
                if attempt == 4:
                    raise RuntimeError(f"Coinalyze API {path} failed: {exc}") from exc
                time.sleep(2.5 * (attempt + 1))
        raise RuntimeError(f"Coinalyze API {path} exhausted retries")


def aggregate_coin_metrics(
    coin_meta: CoinMeta,
    contracts: list[ContractInfo],
    now_ts: int,
    price_chg_4h_pct: float | None = None,
) -> ScanResult | None:
    """
    Aggregate live OI and forward-filled hourly OI history across all active contracts of a coin.
    """
    active = [c for c in contracts if c.current_oi_usd > 0]
    if not active:
        return None

    oi_now = sum(c.current_oi_usd for c in active)
    if oi_now <= 0:
        return None

    # Reference hourly bucket (floor to hour)
    now_hour = (now_ts // 3600) * 3600

    def oi_at_target(target_ts: int) -> float | None:
        total = 0.0
        has_any_history = False
        for c in active:
            if not c.history:
                continue
            first_t = c.history[0][0]
            if target_ts < first_t - 3600:
                # Contract was not yet active at target_ts
                continue
            # Find latest hourly close <= target_ts + 1800 (half-hour tolerance)
            chosen_val: float | None = None
            chosen_t: int = 0
            for t, val in c.history:
                if t <= target_ts + 1800:
                    chosen_t = t
                    chosen_val = val
                else:
                    break
            # Only forward-fill up to 8 hours to avoid stale gaps
            if chosen_val is not None and (target_ts - chosen_t) <= 8 * 3600:
                total += max(chosen_val, 0.0)
                has_any_history = True
        return total if (has_any_history and total > 0) else None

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


def scan_via_coinalyze(
    api_key: str,
    universe: dict[str, list[CoinMeta]],
    min_multiple: float,
    min_current_oi_usd: float = 100_000.0,
) -> list[ScanResult]:
    client = CoinalyzeClient(api_key=api_key)
    now_ts = int(time.time())

    logger.info("Fetching supported perpetual futures markets from Coinalyze...")
    markets = client.get("/future-markets")

    contracts_by_symbol: dict[str, ContractInfo] = {}
    allowed_quotes = {"USDT", "USDC", "USD", ""}
    for m in markets:
        if not m.get("is_perpetual"):
            continue
        expire_at = m.get("expire_at")
        if expire_at not in (None, 0):
            continue
        quote = str(m.get("quote_asset") or "").strip().upper()
        if quote not in allowed_quotes:
            continue
        norm = normalize_contract_base(str(m.get("base_asset", "")), universe)
        if not norm:
            continue
        canon_sym, mult = norm
        sym_code = str(m.get("symbol", "")).strip()
        if not sym_code:
            continue
        contracts_by_symbol[sym_code] = ContractInfo(
            symbol=sym_code,
            exchange=str(m.get("exchange", "")),
            base_asset=str(m.get("base_asset", "")),
            canonical_symbol=canon_sym,
            multiplier=mult,
        )

    logger.info(
        "Matched %d perpetual contracts across exchanges for >=$5M universe.",
        len(contracts_by_symbol),
    )

    # Stage A: Fetch live Open Interest in USD (20 symbols per call)
    all_contract_codes = list(contracts_by_symbol.keys())
    stale_cutoff = now_ts - 12 * 3600
    for batch in chunked(all_contract_codes, 20):
        data = client.get(
            "/open-interest",
            params={"symbols": ",".join(batch), "convert_to_usd": "true"},
        )
        for row in data or []:
            sc = row.get("symbol")
            val = row.get("value")
            upd = int(row.get("update") or 0)
            if sc in contracts_by_symbol and val is not None and float(val) > 0 and upd >= stale_cutoff:
                contracts_by_symbol[sc].current_oi_usd = float(val)
                contracts_by_symbol[sc].last_update = upd

    # Group active contracts by canonical coin symbol and prune dust coins/contracts
    grouped: dict[str, list[ContractInfo]] = {}
    for c in contracts_by_symbol.values():
        if c.current_oi_usd > 0:
            grouped.setdefault(c.canonical_symbol, []).append(c)

    active_contracts: list[ContractInfo] = []
    kept_coins: dict[str, list[ContractInfo]] = {}
    for sym, clist in grouped.items():
        total_oi = sum(x.current_oi_usd for x in clist)
        if total_oi < min_current_oi_usd:
            continue
        # Keep contracts contributing meaningful OI (>= max($15k, 1.5% of coin OI))
        floor_oi = max(15_000.0, total_oi * 0.015)
        filtered = [x for x in clist if x.current_oi_usd >= floor_oi]
        if filtered:
            filtered.sort(key=lambda x: x.current_oi_usd, reverse=True)
            kept_coins[sym] = filtered
            active_contracts.extend(filtered)

    logger.info(
        "Active coins with OI >= $%.0fk: %d coins (%d contracts). Fetching 72h hourly OI history...",
        min_current_oi_usd / 1e3,
        len(kept_coins),
        len(active_contracts),
    )

    # Stage B: Fetch 76h hourly OI history in USD (20 symbols per call)
    from_ts = now_ts - 76 * 3600
    to_ts = now_ts + 60
    active_map = {c.symbol: c for c in active_contracts}
    for batch in chunked(list(active_map.keys()), 20):
        data = client.get(
            "/open-interest-history",
            params={
                "symbols": ",".join(batch),
                "interval": "1hour",
                "from": from_ts,
                "to": to_ts,
                "convert_to_usd": "true",
            },
        )
        for row in data or []:
            sc = row.get("symbol")
            hist = row.get("history") or []
            if sc in active_map and hist:
                pts = [
                    (int(h["t"]), float(h["c"]))
                    for h in hist
                    if h.get("t") is not None and h.get("c") is not None
                ]
                pts.sort(key=lambda x: x[0])
                active_map[sc].history = pts

    # Initial aggregation across all kept coins
    prelim_results: list[tuple[ScanResult, list[ContractInfo]]] = []
    for sym, clist in kept_coins.items():
        primary_meta = universe[sym][0]
        res = aggregate_coin_metrics(primary_meta, clist, now_ts=now_ts)
        if res is not None and res.oi_chg_4h_pct is not None:
            prelim_results.append((res, clist))

    # Sort descending by OI CHG 4H (matching Coinalyze UI sort)
    prelim_results.sort(
        key=lambda pair: pair[0].oi_chg_4h_pct if pair[0].oi_chg_4h_pct is not None else -1e9,
        reverse=True,
    )

    # Stage C: Price sanity check + 4H price change via OHLCV on:
    #   - all coins meeting min_multiple
    #   - top 15 coins by OI CHG 4H (for diagnostic logging / test mode)
    inspect_syms: set[str] = set()
    for idx, (res, _) in enumerate(prelim_results):
        if idx < 15 or res.max_multiple >= min_multiple:
            inspect_syms.add(res.symbol)

    contracts_to_verify: list[ContractInfo] = []
    for res, clist in prelim_results:
        if res.symbol in inspect_syms:
            contracts_to_verify.extend(clist)

    ohlcv_by_contract: dict[str, list[dict[str, Any]]] = {}
    if contracts_to_verify:
        ohlcv_from = now_ts - 7 * 3600
        for batch in chunked([c.symbol for c in contracts_to_verify], 20):
            data = client.get(
                "/ohlcv-history",
                params={
                    "symbols": ",".join(batch),
                    "interval": "1hour",
                    "from": ohlcv_from,
                    "to": to_ts,
                },
            )
            for row in data or []:
                sc = row.get("symbol")
                hist = row.get("history") or []
                if sc and hist:
                    ohlcv_by_contract[sc] = sorted(hist, key=lambda h: int(h["t"]))

    verified_results: list[ScanResult] = []
    for res, clist in prelim_results:
        if res.symbol not in inspect_syms:
            verified_results.append(res)
            continue

        # Match contracts against candidate CoinGecko entries with same symbol using price sanity check
        candidates_meta = universe[res.symbol]
        best_meta: CoinMeta | None = None
        best_valid_contracts: list[ContractInfo] = []

        for meta in candidates_meta:
            valid_for_meta: list[ContractInfo] = []
            for c in clist:
                candles = ohlcv_by_contract.get(c.symbol)
                if not candles:
                    # If OHLCV unavailable on a minor exchange, allow only if primary exchange already matched
                    continue
                latest_close = float(candles[-1]["c"])
                implied_spot = latest_close / c.multiplier if c.multiplier > 0 else latest_close
                ratio = implied_spot / meta.price if meta.price > 0 else 0.0
                # Allow 0.25x..4.0x tolerance to accommodate volatile pumps while rejecting stock/meme collisions
                if 0.25 <= ratio <= 4.0:
                    valid_for_meta.append(c)

            if valid_for_meta:
                best_meta = meta
                best_valid_contracts = valid_for_meta
                break

        if not best_meta or not best_valid_contracts:
            logger.info(
                "Dropped %s due to contract/spot price mismatch (likely tokenized equity or ticker collision).",
                res.symbol,
            )
            continue

        # Compute 4H price change from largest-OI verified contract
        lead_contract = best_valid_contracts[0]
        lead_candles = ohlcv_by_contract.get(lead_contract.symbol, [])
        p_chg_4h: float | None = None
        if len(lead_candles) >= 2:
            c_now = float(lead_candles[-1]["c"])
            target_4h_ts = int(lead_candles[-1]["t"]) - 4 * 3600
            c_4h: float | None = None
            for candle in lead_candles:
                if int(candle["t"]) <= target_4h_ts + 1800:
                    c_4h = float(candle["c"])
            if c_4h and c_4h > 0:
                p_chg_4h = (c_now - c_4h) / c_4h * 100.0

        recomputed = aggregate_coin_metrics(
            best_meta, best_valid_contracts, now_ts=now_ts, price_chg_4h_pct=p_chg_4h
        )
        if recomputed is not None and recomputed.oi_chg_4h_pct is not None:
            verified_results.append(recomputed)

    verified_results.sort(
        key=lambda r: r.oi_chg_4h_pct if r.oi_chg_4h_pct is not None else -1e9,
        reverse=True,
    )
    return verified_results


def scan_via_demo_public(
    universe: dict[str, list[CoinMeta]],
    min_current_oi_usd: float = 100_000.0,
) -> list[ScanResult]:
    """
    Opt-in local demo mode (--demo-public) using Gate.io USDT perpetual public endpoints
    (accessible without API keys even from US networks) to verify filtering, sorting, and formatting.
    """
    logger.info("Running opt-in --demo-public scan via Gate.io public futures API...")
    session = requests.Session()
    session.headers.update({"Accept": "application/json", "User-Agent": "scan-shanzhai/1.0"})
    now_ts = int(time.time())

    resp = session.get("https://api.gateio.ws/api/v4/futures/usdt/contracts", timeout=20)
    resp.raise_for_status()
    raw_contracts = resp.json()

    matched: list[tuple[str, CoinMeta, ContractInfo]] = []
    for item in raw_contracts:
        if item.get("in_delisting"):
            continue
        name = str(item.get("name", ""))  # e.g. POWER_USDT
        if not name.endswith("_USDT"):
            continue
        raw_base = name[:-5]
        norm = normalize_contract_base(raw_base, universe)
        if not norm:
            continue
        canon_sym, mult = norm
        mark_price = float(item.get("mark_price") or 0.0)
        quanto = float(item.get("quanto_multiplier") or 1.0)
        size = float(item.get("position_size") or 0.0)
        oi_usd = size * quanto * mark_price
        if oi_usd < min_current_oi_usd or mark_price <= 0:
            continue

        # Price sanity check against CoinGecko candidates
        implied_spot = mark_price / mult
        chosen_meta: CoinMeta | None = None
        for meta in universe[canon_sym]:
            ratio = implied_spot / meta.price if meta.price > 0 else 0.0
            if 0.25 <= ratio <= 4.0:
                chosen_meta = meta
                break
        if not chosen_meta:
            continue

        ci = ContractInfo(
            symbol=name,
            exchange="GATE",
            base_asset=raw_base,
            canonical_symbol=canon_sym,
            multiplier=mult,
            current_oi_usd=oi_usd,
            last_update=now_ts,
        )
        matched.append((name, chosen_meta, ci))

    matched.sort(key=lambda x: x[2].current_oi_usd, reverse=True)
    # Sample top 80 active altcoin contracts for fast local verification
    sample = matched[:80]
    logger.info("Matched %d active contracts (checking top %d in demo mode)...", len(matched), len(sample))

    results: list[ScanResult] = []
    for contract_name, meta, ci in sample:
        try:
            st_resp = session.get(
                "https://api.gateio.ws/api/v4/futures/usdt/contract_stats",
                params={"contract": contract_name, "interval": "1h", "limit": 52},
                timeout=12,
            )
            if st_resp.status_code != 200:
                continue
            stats = st_resp.json()
            pts = [
                (int(s["time"]), float(s["open_interest_usd"]))
                for s in stats
                if s.get("time") and s.get("open_interest_usd") is not None
            ]
            pts.sort(key=lambda x: x[0])
            ci.history = pts
            if pts:
                ci.current_oi_usd = pts[-1][1]
            res = aggregate_coin_metrics(meta, [ci], now_ts=now_ts)
            if res and res.oi_chg_4h_pct is not None:
                results.append(res)
            time.sleep(0.08)
        except Exception as exc:
            logger.debug("Demo stats error for %s: %s", contract_name, exc)

    results.sort(
        key=lambda r: r.oi_chg_4h_pct if r.oi_chg_4h_pct is not None else -1e9,
        reverse=True,
    )
    # Populate 4H price change for top 10 in demo mode
    for r in results[:10]:
        try:
            k_resp = session.get(
                "https://api.gateio.ws/api/v4/futures/usdt/candlesticks",
                params={"contract": f"{r.symbol}_USDT", "interval": "1h", "limit": 6},
                timeout=10,
            )
            if k_resp.status_code == 200:
                klines = k_resp.json()
                if len(klines) >= 5:
                    c_now = float(klines[-1]["c"])
                    c_4h = float(klines[-5]["c"])
                    if c_4h > 0:
                        r.price_chg_4h_pct = (c_now - c_4h) / c_4h * 100.0
        except Exception:
            pass
    return results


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
    symbol_suffix: str = "USDT",
    is_test_top: bool = False,
) -> list[str]:
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    title = (
        "<b>Coinalyze OI (测试连通 Top 榜)</b>"
        if is_test_top
        else "<b>Coinalyze OI 异动榜</b>"
    )
    filter_desc = (
        f"Filter: MktCap &gt;= {format_usd_compact(min_market_cap)} | OI 4H Sort (Test Top)"
        if is_test_top
        else f"Filter: MktCap &gt;= {format_usd_compact(min_market_cap)} | 1D/2D OI &gt;= {min_multiple:.2f}x"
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

    # Paginate safely below Telegram's 4096-character limit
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
    """
    Suppress duplicate notifications within cooldown_hours unless the coin's
    OI multiple surged by an additional +retrigger_jump (e.g., 5.2x -> 8.5x).
    """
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
        time.sleep(0.5)


def print_leaderboard(results: list[ScanResult], limit: int = 15) -> None:
    logger.info("--- Top %d Altcoins Sorted by OI CHG 4H (MktCap >= $5M) ---", min(limit, len(results)))
    for i, r in enumerate(results[:limit], start=1):
        logger.info(
            "%2d. %-8s | MktCap %-8s | OI %-8s | OI_4H %-8s | OI_24H %-9s | 1D %-6s | 2D %-6s",
            i,
            r.symbol,
            format_usd_compact(r.market_cap),
            format_usd_compact(r.oi_now_usd),
            format_pct(r.oi_chg_4h_pct),
            format_pct(r.oi_chg_24h_pct),
            format_mult(r.mult_1d),
            format_mult(r.mult_2d),
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Coinalyze Altcoin 5x OI Surge Scanner")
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
        help="If no >=5x coins found, push top 5 OI CHG 4H coins to test Telegram delivery",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print formatted Telegram message to stdout without sending to Telegram",
    )
    parser.add_argument(
        "--demo-public",
        action="store_true",
        help="Opt-in local demo mode using public exchange API when COINALYZE_API_KEY is not set",
    )
    return parser.parse_args()


def main() -> int:
    # Ensure UTF-8 stdout on Windows terminals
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
            "Missing COINALYZE_API_KEY environment variable. "
            "Get a free API key at https://coinalyze.net/account/api-key/ "
            "(or pass --demo-public for local dry-run testing)."
        )
        return 1

    if not args.dry_run and not tg_token:
        logger.error(
            "Missing TG_BOT_TOKEN environment variable (or pass --dry-run to preview output)."
        )
        return 1

    universe = fetch_coingecko_universe(
        min_market_cap=args.min_mkt_cap,
        extra_excluded=extra_excluded,
    )

    if coinalyze_key:
        all_sorted = scan_via_coinalyze(
            api_key=coinalyze_key,
            universe=universe,
            min_multiple=args.min_multiple,
            min_current_oi_usd=args.min_oi_usd,
        )
    else:
        all_sorted = scan_via_demo_public(
            universe=universe,
            min_current_oi_usd=args.min_oi_usd,
        )

    print_leaderboard(all_sorted, limit=15)

    qualified = [
        r
        for r in all_sorted
        if (r.mult_1d is not None and r.mult_1d >= args.min_multiple)
        or (r.mult_2d is not None and r.mult_2d >= args.min_multiple)
    ]

    cache = load_sent_cache(args.cache_file)
    to_notify = filter_with_cooldown(
        qualified, cache=cache, cooldown_hours=args.cooldown_hours
    )

    is_test_top = False
    if not to_notify and args.test_push_top and all_sorted:
        logger.info(
            "No coins currently >= %.2fx; --test-push-top enabled -> selecting Top 5 by OI CHG 4H.",
            args.min_multiple,
        )
        to_notify = all_sorted[:5]
        is_test_top = True

    if not to_notify:
        logger.info(
            "Scan finished: %d qualified (>= %.2fx), 0 new after cooldown filter. Nothing to push.",
            len(qualified),
            args.min_multiple,
        )
        save_sent_cache(args.cache_file, cache)
        return 0

    messages = build_telegram_messages(
        to_notify,
        min_market_cap=args.min_mkt_cap,
        min_multiple=args.min_multiple,
        symbol_suffix=symbol_suffix,
        is_test_top=is_test_top,
    )

    if args.dry_run:
        print("\n================ DRY RUN TELEGRAM PREVIEW ================\n")
        for m in messages:
            print(m)
            print("\n----------------------------------------------------------\n")
        return 0

    logger.info(
        "Sending %d Telegram message(s) (%d coins) to channel %s...",
        len(messages),
        len(to_notify),
        tg_chat_id,
    )
    send_telegram_messages(bot_token=tg_token, chat_id=tg_chat_id, messages=messages)
    logger.info("Telegram push succeeded.")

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
