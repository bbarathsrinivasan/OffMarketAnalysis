#!/usr/bin/env python3
"""
Hybrid approach: fetch transfers via token1155tx, get operator from receipts, classify.

Processes in batches: fetch one batch of transfers -> receipts for that batch ->
classify; if any off-market is found, print it and exit. Otherwise continue until
max_transfers or end of block range. Output: on_chain_data/<slug>/off_market_hybrid/

Usage:
  python fetch_on_chain/off_market_hybrid.py <slug>
  python fetch_on_chain/off_market_hybrid.py arizona-us-senate-election-winner --max-transfers 10000

Requires ETHERSCAN_API_KEY in .env.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv
from tqdm import tqdm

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
CTF_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"

TRANSFER_SINGLE_TOPIC = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
TRANSFER_BATCH_TOPIC = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"

SETTLEMENT_OPERATORS = frozenset({
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
    "0xc5d563a36ae78145c45a50134d48a1215220f80a",
    "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
})

PAGE_OFFSET = 10000
RATE_LIMIT_DELAY = 0.2
RECEIPT_DELAY = 0.15
MAX_RETRIES = 3
RETRY_DELAY = 1.0
REQUEST_TIMEOUT = 60
MAX_TRANSFERS_DEFAULT = 500_000


def load_env() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def get_event_by_slug(slug: str) -> dict:
    log.info("Fetching event from Gamma (slug=%s)...", slug)
    url = f"{GAMMA_EVENT_BY_SLUG}/{slug}"
    try:
        r = requests.get(url, timeout=15)
        r.raise_for_status()
        return r.json()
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
    if event.get("slug"):
        return event["slug"]
    title = event.get("title") or "unknown"
    slug = re.sub(r"[^\w\s-]", "", title).strip().lower()
    return re.sub(r"[-\s]+", "-", slug) or "unknown"


def parse_clob_token_ids(raw: Any) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, list):
        return [str(x).strip() for x in raw if x]
    if isinstance(raw, str):
        s = raw.strip()
        if s.startswith("["):
            try:
                return [str(x).strip() for x in json.loads(s) if x]
            except json.JSONDecodeError:
                pass
        return [p.strip().strip('"[]') for p in s.split(",") if p.strip()]
    return []


def collect_token_ids(event: dict) -> set[str]:
    out = set()
    for market in event.get("markets") or []:
        out.update(parse_clob_token_ids(market.get("clobTokenIds")))
    return out


def parse_iso8601_utc(s: str) -> int:
    s = s.strip().replace("Z", "+00:00") if s.strip().endswith("Z") else s.strip()
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def get_block_by_timestamp(ts: int, api_key: str, closest: str = "before") -> int:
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
        raise RuntimeError(f"getblocknobytime error: {data}")
    return int(data["result"])


def event_block_range(event: dict, api_key: str) -> tuple[int, int]:
    blocks = []
    for market in event.get("markets") or []:
        start_iso = market.get("startDate")
        end_iso = market.get("endDate")
        if not start_iso or not end_iso:
            continue
        try:
            blocks.append(get_block_by_timestamp(parse_iso8601_utc(start_iso), api_key, "before"))
            blocks.append(get_block_by_timestamp(parse_iso8601_utc(end_iso), api_key, "after"))
        except (ValueError, RuntimeError):
            continue
    if not blocks:
        raise SystemExit("No market time windows in event")
    return min(blocks), max(blocks)


# -----------------------------------------------------------------------------
# token1155tx fetch (filter by token_ids, cap at max_transfers)
# -----------------------------------------------------------------------------
def _normalize_transfer_df(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df.columns = df.columns.str.lower()
    column_mapping = {
        "txhash": "transactionhash",
        "hash": "transactionhash",
        "blockno": "blocknumber",
        "tokenid": "tokenid",
    }
    for old, new in column_mapping.items():
        if old in df.columns and new not in df.columns:
            df = df.rename(columns={old: new})
    if "transactionhash" not in df.columns:
        raise ValueError("transactionHash missing (Etherscan keys: %s)" % (list(df.columns),))
    df["transactionhash"] = df["transactionhash"].astype(str).str.lower()
    if "tokenid" in df.columns:
        df["tokenid"] = df["tokenid"].astype(str)
    for col in ("blocknumber", "timestamp", "value", "tokenvalue"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "value" not in df.columns and "tokenvalue" in df.columns:
        df["value"] = df["tokenvalue"]
    return df


def fetch_one_batch_token1155(
    api_key: str,
    start_block: int,
    end_block: int,
    token_ids: set[str],
) -> tuple[pd.DataFrame, int | None]:
    """
    Fetch one token1155tx page (up to PAGE_OFFSET rows), filter to token_ids.
    Returns (df_batch, next_start_block). next_start_block is None if no more pages.
    """
    params = {
        "chainid": POLYGON_CHAIN_ID,
        "module": "account",
        "action": "token1155tx",
        "contractaddress": CTF_CONTRACT,
        "tokenid": "0",
        "startblock": start_block,
        "endblock": end_block,
        "sort": "asc",
        "page": 1,
        "offset": PAGE_OFFSET,
        "apikey": api_key,
    }
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(ETHERSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            data = resp.json()
            if data.get("status") == "0":
                msg = data.get("message", "")
                if "No transactions" in msg or "No record" in msg:
                    return pd.DataFrame(), None
                raise RuntimeError(f"Etherscan: {data}")
            result = data.get("result", [])
            if not result:
                return pd.DataFrame(), None
            df_full = _normalize_transfer_df(pd.DataFrame(result))
            mask = df_full["tokenid"].astype(str).isin(token_ids)
            df_batch = df_full.loc[mask].copy()
            if len(result) < PAGE_OFFSET:
                next_start = None
            else:
                block_key = "blocknumber" if "blocknumber" in df_full.columns else "blockno"
                if block_key in df_full.columns:
                    max_block = int(pd.to_numeric(df_full[block_key], errors="coerce").max())
                else:
                    max_block = start_block + PAGE_OFFSET
                next_start = max_block + 1
                if next_start > end_block:
                    next_start = None
            time.sleep(RATE_LIMIT_DELAY)
            return df_batch, next_start
        except (requests.exceptions.RequestException, RuntimeError) as e:
            if attempt + 1 >= MAX_RETRIES:
                raise
            time.sleep(RETRY_DELAY * (2 ** attempt))
    return pd.DataFrame(), None


# -----------------------------------------------------------------------------
# Receipt and operator decoding
# -----------------------------------------------------------------------------
def topic_to_address(topic: str) -> str:
    if not topic or len(topic) < 66:
        return "0x0000000000000000000000000000000000000000"
    return ("0x" + topic[-40:].lower()) if not topic.startswith("0x") else topic.lower()


def _parse_hex_int(v: Any) -> int:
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


def decode_log_transfer_single(log_entry: dict) -> list[tuple[str, str, str, str, int]]:
    """Return list of (operator, from, to, token_id, value)."""
    topics = log_entry.get("topics") or []
    if len(topics) < 4:
        return []
    data_hex = (log_entry.get("data") or "").strip()
    if data_hex.startswith("0x"):
        data_hex = data_hex[2:]
    if len(data_hex) < 128:
        return []
    token_id = str(int(data_hex[:64], 16))
    value = int(data_hex[64:128], 16)
    op = topic_to_address(topics[1])
    from_a = topic_to_address(topics[2])
    to_a = topic_to_address(topics[3])
    return [(op, from_a, to_a, token_id, value)]


def decode_log_transfer_batch(log_entry: dict) -> list[tuple[str, str, str, str, int]]:
    topics = log_entry.get("topics") or []
    if len(topics) < 4:
        return []
    data_hex = (log_entry.get("data") or "").strip()
    if data_hex.startswith("0x"):
        data_hex = data_hex[2:]
    if len(data_hex) < 128:
        return []
    offset_ids = int(data_hex[0:64], 16)
    offset_vals = int(data_hex[64:128], 16)
    n_ids = int(data_hex[offset_ids * 2 : offset_ids * 2 + 64], 16)
    n_vals = int(data_hex[offset_vals * 2 : offset_vals * 2 + 64], 16)
    ids = []
    pos = offset_ids * 2 + 64
    for _ in range(n_ids):
        ids.append(str(int(data_hex[pos : pos + 64], 16)))
        pos += 64
    vals = []
    pos = offset_vals * 2 + 64
    for _ in range(n_vals):
        vals.append(int(data_hex[pos : pos + 64], 16))
        pos += 64
    op = topic_to_address(topics[1])
    from_a = topic_to_address(topics[2])
    to_a = topic_to_address(topics[3])
    return [(op, from_a, to_a, tid, val) for tid, val in zip(ids, vals)]


def get_transaction_receipt(api_key: str, tx_hash: str) -> dict | None:
    params = {
        "chainid": POLYGON_CHAIN_ID,
        "module": "proxy",
        "action": "eth_getTransactionReceipt",
        "txhash": tx_hash,
        "apikey": api_key,
    }
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(ETHERSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            data = resp.json()
            result = data.get("result")
            if result is None:
                return None
            return result
        except (requests.exceptions.RequestException, KeyError):
            if attempt + 1 >= MAX_RETRIES:
                return None
            time.sleep(RETRY_DELAY * (2 ** attempt))
    return None


def extract_operators_from_receipt(receipt: dict) -> list[tuple[str, str, str, str, int]]:
    """From receipt.logs, decode CTF TransferSingle/TransferBatch and return (operator, from, to, token_id, value)."""
    out = []
    logs = receipt.get("logs") or []
    ctf_lower = CTF_CONTRACT.lower()

    for log_entry in logs:
        addr = (log_entry.get("address") or "").strip()
        if addr and addr.lower() != ctf_lower:
            continue
        topics = log_entry.get("topics") or []
        if not topics:
            continue
        t0 = (topics[0] if isinstance(topics[0], str) else "").lower()
        if t0 == TRANSFER_SINGLE_TOPIC:
            out.extend(decode_log_transfer_single(log_entry))
        elif t0 == TRANSFER_BATCH_TOPIC:
            out.extend(decode_log_transfer_batch(log_entry))
    return out


def build_tx_to_operators(
    api_key: str,
    tx_hashes: list[str],
) -> dict[tuple[str, str, str, int], str]:
    """(tx_hash, token_id, from, to, value) -> operator. Use value to disambiguate same tx token/from/to."""
    key_to_operator: dict[tuple[str, str, str, int], str] = {}

    for tx_hash in tqdm(tx_hashes, desc="Fetching receipts"):
        receipt = get_transaction_receipt(api_key, tx_hash)
        time.sleep(RECEIPT_DELAY)
        if not receipt:
            continue
        for op, from_a, to_a, token_id, value in extract_operators_from_receipt(receipt):
            key = (tx_hash.lower(), token_id, from_a, to_a, value)
            key_to_operator[key] = op
    return key_to_operator


def _normalize_batch_for_join(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure standard columns and types for operator join."""
    df = df.copy()
    df["transactionhash"] = df["transactionhash"].astype(str).str.lower()
    df["tokenid"] = df["tokenid"].astype(str)
    if "from" not in df.columns:
        df["from"] = ""
    if "to" not in df.columns:
        df["to"] = ""
    df["from"] = df["from"].astype(str).str.lower()
    df["to"] = df["to"].astype(str).str.lower()
    if "value" not in df.columns and "tokenvalue" in df.columns:
        df["value"] = df["tokenvalue"]
    df["value"] = pd.to_numeric(df["value"], errors="coerce").fillna(0).astype(int)
    return df


# -----------------------------------------------------------------------------
# Main
# -----------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description="Hybrid: token1155tx + receipt operator -> off-market classification.")
    parser.add_argument("slug", help="Event slug (e.g. arizona-us-senate-election-winner)")
    parser.add_argument(
        "--max-transfers",
        type=int,
        default=MAX_TRANSFERS_DEFAULT,
        metavar="N",
        help=f"Max transfers to process (default {MAX_TRANSFERS_DEFAULT})",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Override output directory",
    )
    args = parser.parse_args()

    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent

    event = get_event_by_slug(args.slug)
    event_slug = slug_from_event(event)
    token_ids = collect_token_ids(event)
    if not token_ids:
        raise SystemExit("No clobTokenIds in event")

    start_block, end_block = event_block_range(event, api_key)
    log.info("Block range: %s .. %s", start_block, end_block)
    log.info("Batch processing: exit on first off-market. Max transfers: %s", args.max_transfers)

    out_dir = Path(args.output_dir) if args.output_dir else repo_root / "on_chain_data" / event_slug / "off_market_hybrid"
    out_dir.mkdir(parents=True, exist_ok=True)

    all_dfs: list[pd.DataFrame] = []
    total_processed = 0
    current_start = start_block

    while current_start is not None and current_start <= end_block and total_processed < args.max_transfers:
        df_batch, next_start = fetch_one_batch_token1155(api_key, current_start, end_block, token_ids)
        if df_batch.empty and next_start is None:
            break
        if df_batch.empty:
            current_start = next_start
            continue

        df_batch = _normalize_batch_for_join(df_batch)
        batch_txs = df_batch["transactionhash"].unique().tolist()
        log.info("  Batch: %d transfers (%d unique txs), fetching receipts...", len(df_batch), len(batch_txs))

        tx_to_ops = build_tx_to_operators(api_key, batch_txs)

        def get_operator(row: pd.Series) -> str:
            key = (str(row["transactionhash"]), str(row["tokenid"]), str(row["from"]), str(row["to"]), int(row.get("value", 0)))
            return tx_to_ops.get(key, "")

        df_batch["operator"] = df_batch.apply(get_operator, axis=1)
        df_batch["on_market"] = df_batch["operator"].str.lower().isin(SETTLEMENT_OPERATORS)
        off_confident = df_batch.loc[(~df_batch["on_market"]) & (df_batch["operator"].str.len() > 0)]

        if not off_confident.empty:
            row = off_confident.iloc[0]
            print(
                f"OFF-MARKET detected: tx={row['transactionhash']} block={row.get('blocknumber', '')} "
                f"token_id={row['tokenid']} from={row['from']} to={row['to']} operator={row['operator']}"
            )
            log.info("Exiting on first off-market transfer.")
            sys.exit(0)

        all_dfs.append(df_batch)
        total_processed += len(df_batch)
        log.info("  Batch on-market only. Total processed: %d", total_processed)
        current_start = next_start
        if total_processed >= args.max_transfers:
            break

    df = pd.concat(all_dfs, ignore_index=True) if all_dfs else pd.DataFrame(
        columns=["transactionhash", "blocknumber", "tokenid", "from", "to", "value", "operator", "on_market"]
    )
    if df.empty:
        log.warning("No transfers processed")
    else:
        all_path = out_dir / "all_transfers.csv"
        df.to_csv(all_path, index=False)
        log.info("Wrote %d rows to %s", len(df), all_path.name)
        off_only = df.loc[(~df["on_market"]) & (df["operator"].str.len() > 0)]
        if not off_only.empty:
            off_path = out_dir / "off_market_only.csv"
            off_only.to_csv(off_path, index=False)
            log.info("Wrote %d off-market rows to %s", len(off_only), off_path.name)
    log.info("Done.")


if __name__ == "__main__":
    main()
