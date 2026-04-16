"""
onchain.py — On-chain participant profiler for Polymarket 5M BTC markets.


Queries OrderFilled / OrdersMatched events from the Polymarket CTF Exchange
contracts on Polygon, profiles participants by strategy, speed, and volume.

Returns structured data (BattlefieldReport) — no direct terminal output.
"""
from __future__ import annotations

import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Optional

import requests

# ─── Constants ───────────────────────────────────────────────────────────────

CTF_EXCHANGE = "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E"
NEG_RISK_EXCHANGE = "0xC5d563A36AE78145C45a50134d48A1215220f80a"
GAMMA_API = "https://gamma-api.polymarket.com"
USDC_DECIMALS = 6
FALLBACK_RPC = "https://polygon.drpc.org"

# Precomputed keccak256 hashes of event signatures
ORDER_FILLED_TOPIC = "0xd0a08e8c493f9c94f29311604c9de1d4e1f2d7966c8f1108b0b8ef647898f5ad"
ORDERS_MATCHED_TOPIC = "0x091a7a4b85135b58ac8d7df23b4306c14e76faaaba561f18e3a6446a4dba3557"

try:
    from web3 import Web3
    _of = Web3.keccak(text="OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)")
    ORDER_FILLED_TOPIC = "0x" + _of.hex()
    _om = Web3.keccak(text="OrdersMatched(bytes32,address,uint256,uint256,uint256,uint256)")
    ORDERS_MATCHED_TOPIC = "0x" + _om.hex()
except ImportError:
    pass


# ─── Data Structures ────────────────────────────────────────────────────────

@dataclass
class ParticipantProfile:
    address: str
    maker_trades: int = 0
    taker_trades: int = 0
    maker_volume: float = 0.0
    taker_volume: float = 0.0
    market_count: int = 0
    avg_trade_size: float = 0.0
    fees_paid: float = 0.0
    trade_sizes: list = field(default_factory=list)
    block_numbers: list = field(default_factory=list)
    strategy: str = ""
    strategy_detail: str = ""
    speed_class: str = ""

    @property
    def total_trades(self):
        return self.maker_trades + self.taker_trades

    @property
    def total_volume(self):
        return self.maker_volume + self.taker_volume

    @property
    def maker_pct(self):
        if self.total_trades == 0:
            return 0.0
        return self.maker_trades / self.total_trades * 100


@dataclass
class BattlefieldReport:
    markets_analyzed: int = 0
    hours_scanned: float = 0.0
    block_range: tuple = (0, 0)
    total_volume: float = 0.0
    total_trades: int = 0
    participants: list = field(default_factory=list)
    strategy_distribution: dict = field(default_factory=dict)
    scan_timestamp: str = ""
    avg_trade_size: float = 0.0
    unfiltered_fallback: bool = False


# ─── RPC Client ──────────────────────────────────────────────────────────────

class PolygonRPC:
    """Minimal JSON-RPC client for Polygon."""

    def __init__(self, url: str):
        self.url = url
        self.session = requests.Session()
        self._id = 0

    def _call(self, method: str, params: list, timeout: int = 60) -> dict:
        self._id += 1
        resp = self.session.post(self.url, json={
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": self._id,
        }, timeout=timeout)
        resp.raise_for_status()
        data = resp.json()
        if "error" in data:
            raise RuntimeError(f"RPC error: {data['error']}")
        return data["result"]

    def health_check(self) -> bool:
        """Quick sanity check: can we fetch a block number + small log range?"""
        try:
            block = self.get_block_number()
            params = {
                "fromBlock": hex(block - 5),
                "toBlock": hex(block),
                "address": CTF_EXCHANGE.lower(),
            }
            self._call("eth_getLogs", [params], timeout=10)
            return True
        except Exception:
            return False

    def get_block_number(self) -> int:
        return int(self._call("eth_blockNumber", []), 16)

    def get_block(self, block_num: int) -> dict:
        return self._call("eth_getBlockByNumber", [hex(block_num), False])

    def get_logs(self, from_block: int, to_block: int,
                 address: list, topics: list) -> list:
        return self._call("eth_getLogs", [{
            "fromBlock": hex(from_block),
            "toBlock": hex(to_block),
            "address": address,
            "topics": topics,
        }])

    def get_logs_chunked(self, from_block: int, to_block: int,
                         address: list, topics: list,
                         chunk_size: int = 200,
                         on_progress: Optional[Callable] = None,
                         parse_fn: Optional[Callable] = None,
                         filter_fn: Optional[Callable] = None,
                         max_results: int = 0) -> list:
        """Query logs in chunks, optionally parse+filter per-chunk to save RAM.

        If parse_fn and filter_fn are given, each chunk is immediately parsed
        and filtered before the raw logs are discarded. This keeps memory
        proportional to the *matching* events, not all exchange activity.
        """
        all_results = []
        current = from_block
        total = to_block - from_block + 1
        while current <= to_block:
            if max_results and len(all_results) >= max_results:
                break
            end = min(current + chunk_size - 1, to_block)
            retries = 0
            success = False
            while retries < 4:
                try:
                    raw_logs = self.get_logs(current, end, address, topics)
                    if parse_fn and filter_fn:
                        parsed = [parse_fn(log) for log in raw_logs]
                        filtered = filter_fn(parsed)
                        all_results.extend(filtered)
                        del raw_logs, parsed, filtered
                    else:
                        all_results.extend(raw_logs)
                        del raw_logs
                    success = True
                    break
                except Exception as e:
                    retries += 1
                    if chunk_size > 25:
                        chunk_size = chunk_size // 2
                        end = min(current + chunk_size - 1, to_block)
                    time.sleep(1)
            if not success:
                current = end + 1
                continue
            if on_progress:
                scanned = min(end - from_block + 1, total)
                on_progress(scanned, total, len(all_results))
            current = end + 1
            time.sleep(0.15)
        return all_results


# ─── Event Decoding ──────────────────────────────────────────────────────────

def _decode_uint256(hex_str: str, offset: int) -> int:
    start = offset * 64
    return int(hex_str[start:start + 64], 16)


def _decode_address_from_topic(topic: str) -> str:
    return "0x" + topic[-40:]


def _parse_order_filled(log: dict) -> dict:
    topics = log["topics"]
    data = log["data"][2:]
    return {
        "type": "OrderFilled",
        "tx_hash": log["transactionHash"],
        "block": int(log["blockNumber"], 16),
        "log_index": int(log["logIndex"], 16),
        "order_hash": topics[1],
        "maker": _decode_address_from_topic(topics[2]),
        "taker_raw": _decode_address_from_topic(topics[3]),
        "maker_asset_id": _decode_uint256(data, 0),
        "taker_asset_id": _decode_uint256(data, 1),
        "maker_amount": _decode_uint256(data, 2),
        "taker_amount": _decode_uint256(data, 3),
        "fee": _decode_uint256(data, 4),
        "exchange": log["address"].lower(),
    }


def _parse_orders_matched(log: dict) -> dict:
    topics = log["topics"]
    data = log["data"][2:]
    return {
        "type": "OrdersMatched",
        "tx_hash": log["transactionHash"],
        "block": int(log["blockNumber"], 16),
        "log_index": int(log["logIndex"], 16),
        "taker_order_hash": topics[1],
        "taker_address": _decode_address_from_topic(topics[2]),
        "maker_asset_id": _decode_uint256(data, 0),
        "taker_asset_id": _decode_uint256(data, 1),
        "maker_amount": _decode_uint256(data, 2),
        "taker_amount": _decode_uint256(data, 3),
        "exchange": log["address"].lower(),
    }


# ─── Gamma API ───────────────────────────────────────────────────────────────

def _extract_market_info(event: dict) -> Optional[dict]:
    try:
        event_markets = event.get("markets", [])
        if not event_markets:
            return None

        token_ids = set()
        condition_ids = set()
        neg_risk = False

        for m in event_markets:
            neg_risk = m.get("negRisk", neg_risk)
            cid = m.get("conditionId", "")
            if cid:
                condition_ids.add(cid)

            clob_ids = m.get("clobTokenIds")
            if isinstance(clob_ids, str):
                try:
                    clob_ids = json.loads(clob_ids)
                except json.JSONDecodeError:
                    clob_ids = [clob_ids]
            if clob_ids:
                for tid in clob_ids:
                    if tid:
                        token_ids.add(str(tid))

        if not token_ids:
            return None

        end_date = event.get("endDate", "")
        end_ts = 0
        if end_date:
            try:
                dt = datetime.fromisoformat(end_date.replace("Z", "+00:00"))
                end_ts = int(dt.timestamp())
            except Exception:
                pass

        return {
            "slug": event.get("slug", "unknown"),
            "token_ids": token_ids,
            "condition_ids": condition_ids,
            "end_timestamp": end_ts,
            "start_timestamp": end_ts - 300 if end_ts else 0,
            "neg_risk": neg_risk,
        }
    except Exception:
        return None


def fetch_btc_5m_markets(hours: int = 6, max_markets: int = 30,
                          on_progress: Optional[Callable] = None) -> list:
    """Fetch recent 5-minute BTC Up/Down markets from Gamma API."""
    now = int(time.time())
    markets = []

    if on_progress:
        on_progress("querying_gamma", "Querying Gamma API for BTC 5m markets...")

    try:
        resp = requests.get(f"{GAMMA_API}/events", params={
            "closed": "true",
            "limit": max_markets,
            "order": "endDate",
            "ascending": "false",
            "tag": "btc-5m-updown",
        }, timeout=15)
        if resp.status_code == 200:
            events = resp.json()
            if events:
                for event in events:
                    info = _extract_market_info(event)
                    if info:
                        markets.append(info)
                if markets:
                    return markets[:max_markets]
    except Exception:
        pass

    if on_progress:
        on_progress("slug_fallback", "Tag query empty, falling back to slug generation...")

    latest_boundary = now - (now % 300)
    checked = 0
    ts = latest_boundary
    cutoff = now - (hours * 3600)

    while ts > cutoff and len(markets) < max_markets and checked < max_markets * 3:
        slug = f"btc-updown-5m-{ts}"
        try:
            resp = requests.get(f"{GAMMA_API}/events", params={"slug": slug}, timeout=10)
            if resp.status_code == 200:
                events = resp.json()
                if events:
                    for event in events:
                        info = _extract_market_info(event)
                        if info:
                            markets.append(info)
        except Exception:
            pass

        ts -= 300
        checked += 1
        if on_progress and checked % 5 == 0:
            on_progress("slug_progress", f"Checked {checked} slugs, found {len(markets)} markets")
        if checked % 10 == 0:
            time.sleep(0.2)

    return markets


# ─── Filtering ───────────────────────────────────────────────────────────────

def _filter_by_token_ids(events: list, token_ids: set) -> list:
    int_ids = set()
    for tid in token_ids:
        try:
            int_ids.add(int(tid))
        except ValueError:
            pass
    return [
        e for e in events
        if e.get("maker_asset_id") in int_ids or e.get("taker_asset_id") in int_ids
    ]


# ─── Profiling ───────────────────────────────────────────────────────────────

class _Participant:
    """Mutable accumulator used during profile building."""

    def __init__(self, address: str):
        self.address = address
        self.maker_trades = 0
        self.taker_trades = 0
        self.maker_volume = 0.0
        self.taker_volume = 0.0
        self.markets_seen: set = set()
        self.block_numbers: list = []
        self.trade_sizes: list = []
        self.fees_paid = 0.0

    @property
    def total_trades(self):
        return self.maker_trades + self.taker_trades

    @property
    def total_volume(self):
        return self.maker_volume + self.taker_volume

    @property
    def maker_pct(self):
        if self.total_trades == 0:
            return 0.0
        return self.maker_trades / self.total_trades * 100

    @property
    def avg_trade_size(self):
        if not self.trade_sizes:
            return 0.0
        return sum(self.trade_sizes) / len(self.trade_sizes)


def _build_profiles(filled: list, matched: list, all_token_ids: set) -> dict:
    participants: dict[str, _Participant] = {}

    def get(addr: str) -> _Participant:
        addr = addr.lower()
        if addr not in participants:
            participants[addr] = _Participant(addr)
        return participants[addr]

    # Detect operator addresses (matching engine) — appears as taker_raw most often
    op_counts: dict[str, int] = defaultdict(int)
    for ev in filled:
        op_counts[ev["taker_raw"].lower()] += 1

    operators = set()
    if op_counts:
        max_count = max(op_counts.values())
        for addr, count in op_counts.items():
            if count > max_count * 0.5 and count > 10:
                operators.add(addr)

    int_token_ids = set()
    for tid in all_token_ids:
        try:
            int_token_ids.add(int(tid))
        except ValueError:
            pass

    # Process OrderFilled — maker side
    for ev in filled:
        maker = ev["maker"].lower()
        if maker in operators:
            continue

        p = get(maker)
        p.maker_trades += 1
        usdc_amount = min(ev["maker_amount"], ev["taker_amount"]) / 10**USDC_DECIMALS
        p.maker_volume += usdc_amount
        p.trade_sizes.append(usdc_amount)
        p.fees_paid += ev["fee"] / 10**USDC_DECIMALS
        p.block_numbers.append(ev["block"])

        for tid in [ev["maker_asset_id"], ev["taker_asset_id"]]:
            if tid in int_token_ids:
                p.markets_seen.add(tid)

    # Process OrdersMatched — taker side
    for ev in matched:
        taker = ev["taker_address"].lower()
        if taker in operators:
            continue

        p = get(taker)
        p.taker_trades += 1
        usdc_amount = min(ev["maker_amount"], ev["taker_amount"]) / 10**USDC_DECIMALS
        p.taker_volume += usdc_amount
        p.trade_sizes.append(usdc_amount)
        p.block_numbers.append(ev["block"])

        for tid in [ev["maker_asset_id"], ev["taker_asset_id"]]:
            if tid in int_token_ids:
                p.markets_seen.add(tid)

    for op in operators:
        participants.pop(op, None)

    return participants


def _classify_strategy(p: _Participant, avg_trade_size: float,
                       total_markets: int, unfiltered: bool = False) -> tuple:
    maker_pct = p.maker_pct
    market_coverage = len(p.markets_seen) / max(total_markets, 1) * 100

    # In unfiltered mode, we can't use market_coverage (token IDs don't match).
    # Instead rely on trade count + maker/taker ratio + size patterns.
    if unfiltered:
        if maker_pct >= 70 and p.total_trades >= 20:
            return "MARKET MAKER", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"
        if maker_pct >= 70 and p.total_trades >= 8:
            return "MARKET MAKER", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"
        if maker_pct <= 25 and p.total_trades >= 10:
            return "SNIPER BOT", f"Taker {100 - maker_pct:.0f}% | {p.total_trades} trades"
        if maker_pct <= 30 and p.total_trades >= 5:
            return "TAKER", f"Taker {100 - maker_pct:.0f}% | {p.total_trades} trades"
        if p.avg_trade_size > avg_trade_size * 3 and p.total_trades >= 3:
            return "WHALE", f"Avg ${p.avg_trade_size:.2f} ({p.avg_trade_size / max(avg_trade_size, 0.01):.1f}x avg)"
        if p.total_trades >= 15:
            return "HYBRID BOT", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"
        if p.total_trades <= 3:
            return "RETAIL", f"{p.total_trades} trades"
        return "UNCLASSIFIED", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"

    # Filtered mode: can use market coverage
    if maker_pct >= 70 and market_coverage >= 20 and p.total_trades >= 10:
        return "MARKET MAKER", f"Maker {maker_pct:.0f}% | {market_coverage:.0f}% market coverage"
    if maker_pct <= 30 and p.total_trades >= 5:
        if market_coverage >= 15:
            return "SNIPER BOT", f"Taker {100 - maker_pct:.0f}% | {market_coverage:.0f}% coverage"
        return "TAKER", f"Taker {100 - maker_pct:.0f}% | {p.total_trades} trades"
    if p.avg_trade_size > avg_trade_size * 2 and p.total_trades >= 3:
        return "WHALE", f"Avg ${p.avg_trade_size:.2f} ({p.avg_trade_size / max(avg_trade_size, 0.01):.1f}x avg)"
    if p.total_trades >= 15 and market_coverage >= 10:
        return "HYBRID BOT", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"
    if p.total_trades <= 3:
        return "RETAIL", f"{p.total_trades} trades"
    return "UNCLASSIFIED", f"Maker {maker_pct:.0f}% | {p.total_trades} trades"


def _speed_class(p: _Participant) -> str:
    if len(p.block_numbers) < 2:
        return "N/A"
    blocks = sorted(p.block_numbers)
    intervals = [blocks[i + 1] - blocks[i] for i in range(len(blocks) - 1)]
    intervals = [i for i in intervals if i > 0]
    if not intervals:
        return "SAME BLOCK (<2s)"
    avg_interval = sum(intervals) / len(intervals)
    avg_seconds = avg_interval * 2.1
    if avg_seconds < 5:
        return "<5s"
    elif avg_seconds < 15:
        return "<15s"
    elif avg_seconds < 60:
        return "<60s"
    else:
        return ">60s"


# ─── Main Entry Point ───────────────────────────────────────────────────────

def run_onchain_analysis(
    rpc_url: str,
    hours: float = 6.0,
    max_markets: int = 30,
    on_progress: Optional[Callable] = None,
) -> BattlefieldReport:
    """
    Run the full on-chain battlefield analysis.

    on_progress(phase: str, detail: str, *extra) — optional callback for TUI updates.
    """
    report = BattlefieldReport()
    report.hours_scanned = hours
    report.scan_timestamp = datetime.now(timezone.utc).isoformat()

    def progress(phase, detail, *extra):
        if on_progress:
            on_progress(phase, detail, *extra)

    # Step 1: current chain state
    progress("chain_state", "Connecting to Polygon RPC...")
    rpc = PolygonRPC(rpc_url)
    if not rpc.health_check():
        progress("chain_state", f"Primary RPC unhealthy, falling back to {FALLBACK_RPC}")
        rpc = PolygonRPC(FALLBACK_RPC)
    latest_block = rpc.get_block_number()
    # Tip block can be null on some RPCs; step back a few blocks until we get one
    latest_block_data = None
    for _offset in range(5):
        latest_block_data = rpc.get_block(latest_block - _offset)
        if latest_block_data is not None:
            latest_block = latest_block - _offset
            break
    if latest_block_data is None:
        raise RuntimeError("RPC returned null for recent blocks — try a different --rpc endpoint")
    latest_ts = int(latest_block_data["timestamp"], 16)
    progress("chain_state", f"Latest block: {latest_block:,}")

    # Step 2: fetch markets
    progress("gamma", "Fetching BTC 5m markets from Gamma API...")
    markets = fetch_btc_5m_markets(hours=int(hours), max_markets=max_markets, on_progress=on_progress)

    if not markets:
        progress("gamma", "No markets found — returning empty report")
        return report

    all_token_ids: set = set()
    for m in markets:
        all_token_ids.update(m["token_ids"])

    report.markets_analyzed = len(markets)
    progress("gamma", f"Found {len(markets)} markets, {len(all_token_ids)} token IDs")

    # Step 3: block range
    from_ts = latest_ts - int(hours * 3600)
    diff_blocks = int((latest_ts - from_ts) / 2.1)
    from_block = max(latest_block - diff_blocks - 100, 0)
    report.block_range = (from_block, latest_block)
    total_blocks = latest_block - from_block
    progress("blocks", f"Scanning {total_blocks:,} blocks ({from_block:,} -> {latest_block:,})")

    # Step 4: query events — parse+filter per-chunk to keep memory bounded.
    # Each RPC chunk returns ~40k raw events for 200 blocks. We parse and
    # filter inside the chunk callback so only matching events stay in RAM.
    exchanges = [CTF_EXCHANGE.lower(), NEG_RISK_EXCHANGE.lower()]
    MAX_UNFILTERED = 10_000

    int_token_ids = set()
    for tid in all_token_ids:
        try:
            int_token_ids.add(int(tid))
        except ValueError:
            pass

    def _filter_filled(parsed_list):
        return [e for e in parsed_list
                if e.get("maker_asset_id") in int_token_ids
                or e.get("taker_asset_id") in int_token_ids]

    def _filter_matched(parsed_list):
        return [e for e in parsed_list
                if e.get("maker_asset_id") in int_token_ids
                or e.get("taker_asset_id") in int_token_ids]

    def rpc_progress(scanned, total, found):
        progress("rpc_scan", f"Scanned {scanned:,}/{total:,} blocks, {found} matching events")

    # --- Pass 1: filtered scan (only keep events matching our token IDs) ---
    progress("rpc_scan", "Querying OrderFilled events (filtered)...")
    filled_filtered = rpc.get_logs_chunked(
        from_block, latest_block, exchanges,
        [[ORDER_FILLED_TOPIC]], on_progress=rpc_progress,
        parse_fn=_parse_order_filled, filter_fn=_filter_filled,
    )

    progress("rpc_scan", "Querying OrdersMatched events (filtered)...")
    matched_filtered = rpc.get_logs_chunked(
        from_block, latest_block, exchanges,
        [[ORDERS_MATCHED_TOPIC]], on_progress=rpc_progress,
        parse_fn=_parse_orders_matched, filter_fn=_filter_matched,
    )

    progress("parsing", f"Token-filtered: {len(filled_filtered)} OrderFilled + {len(matched_filtered)} OrdersMatched")

    # If token-ID filter yielded nothing, do a second pass keeping everything
    # but capped to MAX_UNFILTERED to avoid RAM explosion.
    if not filled_filtered and not matched_filtered:
        progress("fallback", f"No token ID matches — unfiltered scan (capped at {MAX_UNFILTERED})")
        report.unfiltered_fallback = True

        filled_filtered = rpc.get_logs_chunked(
            from_block, latest_block, exchanges,
            [[ORDER_FILLED_TOPIC]], on_progress=rpc_progress,
            parse_fn=_parse_order_filled, filter_fn=lambda x: x,
            max_results=MAX_UNFILTERED,
        )

        matched_filtered = rpc.get_logs_chunked(
            from_block, latest_block, exchanges,
            [[ORDERS_MATCHED_TOPIC]], on_progress=rpc_progress,
            parse_fn=_parse_orders_matched, filter_fn=lambda x: x,
            max_results=MAX_UNFILTERED,
        )

    progress("profiling", f"Building profiles from {len(filled_filtered)} + {len(matched_filtered)} events...")

    # Step 5: build profiles
    raw_participants = _build_profiles(filled_filtered, matched_filtered, all_token_ids)

    if not raw_participants:
        return report

    sorted_p = sorted(raw_participants.values(), key=lambda p: p.total_volume, reverse=True)
    total_volume = sum(p.total_volume for p in sorted_p)
    total_trades = sum(p.total_trades for p in sorted_p)
    avg_trade = total_volume / max(total_trades, 1)

    report.total_volume = total_volume
    report.total_trades = total_trades
    report.avg_trade_size = avg_trade

    strategy_dist: dict[str, int] = defaultdict(int)
    profiles = []

    for p in sorted_p:
        strategy, detail = _classify_strategy(p, avg_trade, len(markets), report.unfiltered_fallback)
        speed = _speed_class(p)
        strategy_dist[strategy] += 1

        profiles.append(ParticipantProfile(
            address=p.address,
            maker_trades=p.maker_trades,
            taker_trades=p.taker_trades,
            maker_volume=p.maker_volume,
            taker_volume=p.taker_volume,
            market_count=len(p.markets_seen),
            avg_trade_size=p.avg_trade_size,
            fees_paid=p.fees_paid,
            trade_sizes=p.trade_sizes,
            block_numbers=p.block_numbers,
            strategy=strategy,
            strategy_detail=detail,
            speed_class=speed,
        ))

    report.participants = profiles
    report.strategy_distribution = dict(strategy_dist)

    progress("done", f"Profiled {len(profiles)} participants")
    return report
