#!/usr/bin/env python3
"""
Fetch all ERC-1155 transfers for a Polymarket event via getLogs and classify
on-market vs off-market by operator (Polymarket settlement contracts = on-market).

Single-file pipeline: Gamma (event + clobTokenIds) -> Etherscan getLogs (TransferSingle
+ TransferBatch) -> decode operator/from/to/token_id/value -> filter by token ID ->
classify by operator -> write CSVs.

Usage:
  python fetch_on_chain/off_market_transfers.py <slug>
  python fetch_on_chain/off_market_transfers.py arizona-us-senate-election-winner
  python fetch_on_chain/off_market_transfers.py <slug> --max-transfers 0   # fetch all (no cap)

By default fetches at most 100000 transfers (--max-transfers 100000) so you can verify off-market detection before a full run.
Requires ETHERSCAN_API_KEY in .env.
Output: on_chain_data/<slug>/off_market_transfers/ (all_transfers.csv, off_market_only.csv, per-market CSVs).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

# -----------------------------------------------------------------------------
# Constants
# -----------------------------------------------------------------------------
GAMMA_BASE = "https://gamma-api.polymarket.com"
GAMMA_EVENT_BY_SLUG = f"{GAMMA_BASE}/events/slug"
ETHERSCAN_BASE = "https://api.etherscan.io/v2/api"
POLYGON_CHAIN_ID = 137

# Conditional Tokens (CTF) contract on Polygon
CTF_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"

# ERC-1155 TransferSingle / TransferBatch topic0 (keccak256 of event signature)
# TransferSingle(address,address,address,uint256,uint256)
TRANSFER_SINGLE_TOPIC = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
# TransferBatch(address,address,address,uint256[],uint256[])
TRANSFER_BATCH_TOPIC = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"

# Polymarket settlement addresses: operator in this set => on-market trade
SETTLEMENT_OPERATORS = frozenset(
    {
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",  # CTF Exchange
        "0xc5d563a36ae78145c45a50134d48a1215220f80a",   # Neg-Risk CTF Exchange
        "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",  # Neg-Risk Adapter
    }
)

GETLOGS_PAGE_SIZE = 1000
RATE_LIMIT_DELAY = 0.25
MAX_RETRIES = 3
RETRY_DELAY = 1.0
REQUEST_TIMEOUT = 60


# -----------------------------------------------------------------------------
# Env and Gamma
# -----------------------------------------------------------------------------
def load_env() -> str:
    """Load .env from project root and return ETHERSCAN_API_KEY."""
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def get_event_by_slug(slug: str) -> dict:
    """Fetch event metadata from Gamma API by slug."""
    log.info("Fetching event from Gamma (slug=%s)...", slug)
    url = f"{GAMMA_EVENT_BY_SLUG}/{slug}"
    try:
        r = requests.get(url, timeout=15)
        r.raise_for_status()
        event = r.json()
        log.info("Gamma OK: event id=%s", event.get("id", "?"))
        return event
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            r2 = requests.get(f"{GAMMA_BASE}/events", params={"slug": slug}, timeout=15)
            if r2.ok:
                data = r2.json()
                if isinstance(data, list) and data:
                    return data[0]
            raise SystemExit(f"Event not found for slug: {slug!r}") from e
        raise SystemExit(f"Gamma API error: {e}") from e
    except requests.exceptions.RequestException as e:
        raise SystemExit(f"Request failed: {e}") from e


def slug_from_event(event: dict) -> str:
    """Output folder slug from event."""
    if event.get("slug"):
        return event["slug"]
    title = event.get("title") or "unknown"
    slug = re.sub(r"[^\w\s-]", "", title).strip().lower()
    slug = re.sub(r"[-\s]+", "-", slug)
    return slug or "unknown"


def parse_clob_token_ids(raw: Any) -> list[str]:
    """Parse clobTokenIds from a market into list of token ID strings."""
    if not raw:
        return []
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if x]
    if isinstance(raw, str):
        s = raw.strip()
        if s.startswith("["):
            try:
                parsed = json.loads(s)
                return [str(x).strip() for x in parsed if x]
            except json.JSONDecodeError:
                pass
        return [p.strip().strip('"[]') for p in s.split(",") if p.strip()]
    return []


def collect_markets_with_tokens(event: dict) -> list[tuple[str, list[str]]]:
    """Return list of (market_id, clob_token_ids) for each market that has clobTokenIds."""
    out = []
    for market in event.get("markets") or []:
        mid = market.get("id") or "unknown"
        ids = parse_clob_token_ids(market.get("clobTokenIds"))
        if ids:
            out.append((mid, ids))
    return out


def parse_iso8601_utc(s: str) -> int:
    """Parse ISO8601 to Unix seconds UTC."""
    s = s.strip()
    if s.endswith("Z"):
        s = s.replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def get_block_by_timestamp(ts: int, api_key: str, closest: str = "before") -> int:
    """Etherscan getblocknobytime for Polygon."""
    params = {
        "chainid": POLYGON_CHAIN_ID,
        "module": "block",
        "action": "getblocknobytime",
        "timestamp": ts,
        "closest": closest,
        "apikey": api_key,
    }
    resp = requests.get(ETHERSCAN_BASE, params=params, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    if data.get("status") != "1":
        raise RuntimeError(f"getblocknobytime error ts={ts}: {data}")
    return int(data["result"])


# -----------------------------------------------------------------------------
# Etherscan getLogs and decode
# -----------------------------------------------------------------------------
def get_logs(
    api_key: str,
    address: str,
    topic0: str,
    from_block: int,
    to_block: int,
) -> list[dict]:
    """Etherscan getLogs for one topic0; returns list of log objects."""
    params = {
        "chainid": POLYGON_CHAIN_ID,
        "module": "logs",
        "action": "getLogs",
        "address": address,
        "fromBlock": from_block,
        "toBlock": to_block,
        "topic0": topic0,
        "apikey": api_key,
    }
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(ETHERSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            data = resp.json()
            if data.get("status") == "0" and data.get("message") != "No records found":
                raise RuntimeError(f"getLogs error: {data}")
            result = data.get("result") or []
            return result if isinstance(result, list) else []
        except (requests.exceptions.RequestException, RuntimeError) as e:
            if attempt + 1 >= MAX_RETRIES:
                raise
            time.sleep(RETRY_DELAY * (2**attempt))
    return []


def topic_to_address(topic: str) -> str:
    """Convert 32-byte topic to 20-byte address (lowercase hex)."""
    if not topic or len(topic) < 66:
        return "0x0000000000000000000000000000000000000000"
    # topic is 0x + 64 hex chars; address is last 40
    addr = "0x" + topic[-40:].lower()
    return addr


def _parse_int_block_or_index(v: Any) -> int:
    """Parse block number or log index from API (hex string or int). Handles '0x', None, empty."""
    if v is None:
        return 0
    if isinstance(v, int):
        return v
    s = str(v).strip()
    if not s or s == "0x":
        return 0
    try:
        return int(s, 16) if s.startswith("0x") else int(s)
    except ValueError:
        return 0


def decode_transfer_single(log_entry: dict) -> list[dict]:
    """Decode one TransferSingle log into one row. data = id (32) + value (32)."""
    topics = log_entry.get("topics") or []
    if len(topics) < 4:
        return []
    data_hex = (log_entry.get("data") or "").strip()
    if not data_hex or data_hex == "0x":
        return []
    if data_hex.startswith("0x"):
        data_hex = data_hex[2:]
    if len(data_hex) < 128:
        return []
    # first 32 bytes = id, next 32 = value (big-endian)
    token_id = str(int(data_hex[:64], 16))
    value = int(data_hex[64:128], 16)
    return [
        {
            "block_number": _parse_int_block_or_index(log_entry.get("blockNumber")),
            "transaction_hash": (log_entry.get("transactionHash") or "").lower(),
            "operator": topic_to_address(topics[1]),
            "from": topic_to_address(topics[2]),
            "to": topic_to_address(topics[3]),
            "token_id": token_id,
            "value": value,
            "log_index": _parse_int_block_or_index(log_entry.get("logIndex")),
        }
    ]


def decode_transfer_batch(log_entry: dict) -> list[dict]:
    """Decode one TransferBatch log; expand to one row per (token_id, value)."""
    topics = log_entry.get("topics") or []
    if len(topics) < 4:
        return []
    data_hex = (log_entry.get("data") or "").strip()
    if not data_hex or data_hex.startswith("0x"):
        data_hex = data_hex[2:] if data_hex else ""
    if len(data_hex) < 128:
        return []
    # ABI-encoded (uint256[] ids, uint256[] values): offset_ids (32), offset_values (32), len_ids (32), ids..., len_values (32), values...
    offset_ids = int(data_hex[0:64], 16)
    offset_values = int(data_hex[64:128], 16)
    # Headers are 2 * 32 = 64 hex chars; so data body starts at byte 64
    # offset_ids is in bytes; first word after 2 offsets is at 64 hex = 32 bytes
    n_ids = int(data_hex[offset_ids * 2 : offset_ids * 2 + 64], 16)
    n_values = int(data_hex[offset_values * 2 : offset_values * 2 + 64], 16)
    ids = []
    pos = offset_ids * 2 + 64
    for _ in range(n_ids):
        ids.append(str(int(data_hex[pos : pos + 64], 16)))
        pos += 64
    values = []
    pos = offset_values * 2 + 64
    for _ in range(n_values):
        values.append(int(data_hex[pos : pos + 64], 16))
        pos += 64
    operator = topic_to_address(topics[1])
    from_addr = topic_to_address(topics[2])
    to_addr = topic_to_address(topics[3])
    block_number = _parse_int_block_or_index(log_entry.get("blockNumber"))
    tx_hash = (log_entry.get("transactionHash") or "").lower()
    log_index = _parse_int_block_or_index(log_entry.get("logIndex"))
    rows = []
    for i, (tid, val) in enumerate(zip(ids, values)):
        rows.append({
            "block_number": block_number,
            "transaction_hash": tx_hash,
            "operator": operator,
            "from": from_addr,
            "to": to_addr,
            "token_id": tid,
            "value": val,
            "log_index": log_index,
        })
    return rows


def fetch_logs_in_range(
    api_key: str,
    from_block: int,
    to_block: int,
    token_ids: set[str],
) -> list[dict]:
    """Fetch TransferSingle and TransferBatch for CTF in block range; decode and filter by token_ids."""
    all_rows: list[dict] = []
    for topic0, decoder in [
        (TRANSFER_SINGLE_TOPIC, decode_transfer_single),
        (TRANSFER_BATCH_TOPIC, decode_transfer_batch),
    ]:
        logs = get_logs(api_key, CTF_CONTRACT, topic0, from_block, to_block)
        for le in logs:
            for row in decoder(le):
                if row["token_id"] in token_ids:
                    all_rows.append(row)
        if logs:
            time.sleep(RATE_LIMIT_DELAY)
    return all_rows


def fetch_all_logs_paginated(
    api_key: str,
    start_block: int,
    end_block: int,
    token_ids: set[str],
    chunk_blocks: int = 10_000,
    max_transfers: int | None = None,
) -> list[dict]:
    """Paginate by block chunks to avoid exceeding API result limit. If max_transfers is set, stop once we have that many rows (for verification runs)."""
    all_rows: list[dict] = []
    current = start_block
    while current <= end_block:
        if max_transfers is not None and len(all_rows) >= max_transfers:
            log.info("Reached max_transfers=%d, stopping fetch", max_transfers)
            break
        to_b = min(current + chunk_blocks - 1, end_block)
        log.info("Fetching logs blocks %s..%s", current, to_b)
        rows = fetch_logs_in_range(api_key, current, to_b, token_ids)
        all_rows.extend(rows)
        if max_transfers is not None and len(all_rows) >= max_transfers:
            all_rows = all_rows[:max_transfers]
            log.info("Capped at %d transfers", max_transfers)
            break
        if len(rows) >= GETLOGS_PAGE_SIZE:
            chunk_blocks = max(1000, chunk_blocks // 2)
        current = to_b + 1
        time.sleep(RATE_LIMIT_DELAY)
    return all_rows


# -----------------------------------------------------------------------------
# Block range from event markets
# -----------------------------------------------------------------------------
def event_block_range(event: dict, api_key: str) -> tuple[int, int]:
    """Compute overall [start_block, end_block] from event markets' startDate/endDate."""
    blocks: list[int] = []
    for market in event.get("markets") or []:
        start_iso = market.get("startDate")
        end_iso = market.get("endDate")
        if not start_iso or not end_iso:
            continue
        try:
            start_ts = parse_iso8601_utc(start_iso)
            end_ts = parse_iso8601_utc(end_iso)
            blocks.append(get_block_by_timestamp(start_ts, api_key, closest="before"))
            blocks.append(get_block_by_timestamp(end_ts, api_key, closest="after"))
        except (ValueError, RuntimeError):
            continue
    if not blocks:
        raise SystemExit("No market time windows found in event")
    return min(blocks), max(blocks)


# -----------------------------------------------------------------------------
# Classification and output
# -----------------------------------------------------------------------------
def classify_on_market(operator: str) -> bool:
    """True if operator is one of Polymarket's settlement contracts (on-market)."""
    return operator.lower() in SETTLEMENT_OPERATORS


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Fetch CTF ERC-1155 transfers via getLogs and classify on-market vs off-market by operator.",
    )
    parser.add_argument("slug", help="Event slug (e.g. arizona-us-senate-election)")
    parser.add_argument(
        "--start-block",
        type=int,
        default=None,
        help="Override start block (default: from event markets)",
    )
    parser.add_argument(
        "--end-block",
        type=int,
        default=None,
        help="Override end block (default: from event markets)",
    )
    parser.add_argument(
        "--chunk-blocks",
        type=int,
        default=10_000,
        help="Block range per getLogs request (default 10000)",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Override output directory (default: on_chain_data/<slug>/off_market_transfers)",
    )
    parser.add_argument(
        "--max-transfers",
        type=int,
        default=100_000,
        metavar="N",
        help="Cap total transfers to fetch (default 100000). Use 0 to fetch all.",
    )
    args = parser.parse_args()

    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent

    event = get_event_by_slug(args.slug)
    event_slug = slug_from_event(event)
    markets_with_tokens = collect_markets_with_tokens(event)
    if not markets_with_tokens:
        raise SystemExit("No markets with clobTokenIds in event")

    all_token_ids = set()
    for _mid, ids in markets_with_tokens:
        all_token_ids.update(ids)
    log.info("Event has %d markets, %d unique token IDs", len(markets_with_tokens), len(all_token_ids))

    if args.start_block is not None and args.end_block is not None:
        start_block, end_block = args.start_block, args.end_block
        log.info("Using block range from args: %s..%s", start_block, end_block)
    else:
        start_block, end_block = event_block_range(event, api_key)
        log.info("Block range from event markets: %s..%s", start_block, end_block)

    # 0 or omitted "no limit" would require a different default; we use 100k default, 0 = no cap
    max_transfers = None if args.max_transfers == 0 else args.max_transfers
    if max_transfers is not None:
        log.info("Capping fetch at %d transfers (use --max-transfers 0 to fetch all)", max_transfers)
    rows = fetch_all_logs_paginated(
        api_key,
        start_block,
        end_block,
        all_token_ids,
        chunk_blocks=args.chunk_blocks,
        max_transfers=max_transfers,
    )
    if not rows:
        log.warning("No transfers found in block range")
        rows = []

    df = pd.DataFrame(rows)
    df["on_market"] = df["operator"].str.lower().map(lambda o: o in SETTLEMENT_OPERATORS)

    out_dir = Path(args.output_dir) if args.output_dir else repo_root / "on_chain_data" / event_slug / "off_market_transfers"
    out_dir.mkdir(parents=True, exist_ok=True)
    log.info("Output directory: %s", out_dir)

    # Optional: add timestamp if we have block -> time mapping (skip for simplicity; user can join later)
    all_path = out_dir / "all_transfers.csv"
    df.to_csv(all_path, index=False)
    log.info("Wrote %d rows to %s", len(df), all_path.name)

    off_only = df.loc[~df["on_market"]]
    off_path = out_dir / "off_market_only.csv"
    off_only.to_csv(off_path, index=False)
    log.info("Wrote %d off-market rows to %s", len(off_only), off_path.name)

    # Per-market CSVs (filter by market's clobTokenIds)
    per_market_dir = out_dir / "per_market"
    per_market_dir.mkdir(parents=True, exist_ok=True)
    for market_id, token_ids in markets_with_tokens:
        mask = df["token_id"].astype(str).isin(token_ids)
        df_m = df.loc[mask]
        if df_m.empty:
            continue
        safe_mid = re.sub(r"[^\w-]", "_", str(market_id))
        market_path = per_market_dir / f"{safe_mid}_transfers.csv"
        df_m.to_csv(market_path, index=False)
        n_off = (~df_m["on_market"]).sum()
        log.info("  %s: %d rows (%d off-market) -> %s", market_id, len(df_m), int(n_off), market_path.name)

    log.info("Done. Output under %s", out_dir)


if __name__ == "__main__":
    main()
