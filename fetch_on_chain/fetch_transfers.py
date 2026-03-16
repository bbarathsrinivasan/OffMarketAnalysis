#!/usr/bin/env python3
"""
Fetch on-chain ERC-1155 transfers for a Polymarket event.

Given an event slug, fetches event metadata and outcome token IDs from Gamma API,
then fetches all transfer transactions from Etherscan for each token and writes
to on_chain_data/<event_slug>/.

Usage:
  python fetch_transfers.py <event_slug>
  python fetch_transfers.py arizona-us-senate-election-winner

Requires ETHERSCAN_API_KEY in .env. Polymarket trades are not fetched; add them to
on_chain_data/<event_slug>/ externally.
"""

import argparse
import json
import logging
import os
import re
import time
from pathlib import Path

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

# Constants from plan
GAMMA_BASE = "https://gamma-api.polymarket.com"
GAMMA_EVENT_BY_SLUG = f"{GAMMA_BASE}/events/slug"
ETHERSCAN_BASE = "https://api.etherscan.io/v2/api"
POLYGON_CHAIN_ID = 137
CTF_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
# Etherscan: page=1 & offset=10000 works (per API). PageNo*Offset must be <=10000, so use page=1 only; paginate by block range when >10k results.
PAGE_OFFSET = 10000
RATE_LIMIT_DELAY = 0.2
MAX_RETRIES = 3
RETRY_DELAY = 1.0
REQUEST_TIMEOUT = 30


def load_env():
    """Load .env from project root."""
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def get_event_by_slug(slug: str) -> dict:
    """
    Fetch event metadata from Gamma API by slug.
    Returns full event dict; raises on 404 or error.
    """
    log.info("Fetching event metadata from Gamma API (slug=%s)...", slug)
    url = f"{GAMMA_EVENT_BY_SLUG}/{slug}"
    try:
        r = requests.get(url, timeout=15)
        r.raise_for_status()
        event = r.json()
        log.info("Gamma API OK: event loaded (id=%s)", event.get("id", "?"))
        return event
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            # Optional: try query param
            r2 = requests.get(
                f"{GAMMA_BASE}/events",
                params={"slug": slug},
                timeout=15,
            )
            if r2.ok:
                data = r2.json()
                if isinstance(data, list) and len(data) > 0:
                    return data[0]
            raise SystemExit(f"Event not found for slug: {slug!r}") from e
        raise SystemExit(f"Gamma API error: {e}") from e
    except requests.exceptions.RequestException as e:
        raise SystemExit(f"Request failed: {e}") from e


def collect_token_ids(event: dict) -> list[str]:
    """
    Extract unique ERC-1155 token IDs from event.markets[].clobTokenIds.
    clobTokenIds can be a JSON array string (e.g. "[\"id1\", \"id2\"]") or comma-separated.
    """
    seen = set()
    for market in event.get("markets") or []:
        raw = market.get("clobTokenIds")
        if not raw:
            continue
        if isinstance(raw, list):
            ids = [str(x).strip() for x in raw if x]
        elif isinstance(raw, str):
            raw = raw.strip()
            if raw.startswith("["):
                try:
                    ids = json.loads(raw)
                    ids = [str(x).strip() for x in ids if x]
                except json.JSONDecodeError:
                    ids = [p.strip().strip('"[]') for p in raw.split(",") if p.strip()]
            else:
                ids = [p.strip().strip('"[]') for p in raw.split(",") if p.strip()]
        else:
            continue
        for tid in ids:
            if tid and tid not in seen:
                seen.add(tid)
    return sorted(seen)


def slug_from_event(event: dict) -> str:
    """Folder name: event.slug if present, else slugify event.title."""
    if event.get("slug"):
        return event["slug"]
    title = event.get("title") or "unknown"
    slug = re.sub(r"[^\w\s-]", "", title).strip().lower()
    slug = re.sub(r"[-\s]+", "-", slug)
    return slug or "unknown"


def _normalize_transfer_df(df: pd.DataFrame) -> pd.DataFrame:
    """Normalize Etherscan transfer DataFrame columns and types."""
    if df.empty:
        return df
    df = df.copy()
    df.columns = df.columns.str.lower()
    column_mapping = {
        "txhash": "transactionhash",
        "hash": "transactionhash",
        "blockno": "blocknumber",
        "timestamp": "timestamp",
        "tokenid": "tokenid",
        "logindex": "logindex",
    }
    for old_col, new_col in column_mapping.items():
        if old_col in df.columns and new_col not in df.columns:
            df = df.rename(columns={old_col: new_col})
    if "transactionhash" not in df.columns:
        raise ValueError("transactionHash not in Etherscan response")
    df["transactionhash"] = df["transactionhash"].astype(str).str.lower()
    if "tokenid" in df.columns:
        df["tokenid"] = df["tokenid"].astype(str)
    for col in ("blocknumber", "timestamp", "value", "logindex"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def fetch_erc1155_transfers_contract(
    api_key: str,
    contract_address: str = CTF_CONTRACT,
    start_block: int = 0,
    end_block: int = 99999999,
    base_url: str = ETHERSCAN_BASE,
    chain_id: int = POLYGON_CHAIN_ID,
    rate_limit_delay: float = RATE_LIMIT_DELAY,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
    max_transfers: int | None = None,
    token_id_param: str | None = None,
) -> pd.DataFrame:
    """
    Fetch all ERC-1155 transfer logs for the contract from Etherscan (one API stream).

    On Polygon the API ignores tokenid and returns the same full set for any tokenid.
    We call once and split by tokenid client-side for per-market CSVs (see docs/ETHERSCAN_TOKEN1155_FILTER.md).
    Uses page=1 & offset=10000; paginates by block range when needed.
    """
    # Use first token ID in request only to satisfy API; response is same for any id on Polygon
    token_id_param = token_id_param or "0"
    log.info(
        "Fetching all ERC-1155 transfers for contract (single stream; tokenid param ignored on Polygon)..."
    )
    all_transfers = []
    current_start = start_block
    offset = PAGE_OFFSET
    has_more = True

    while has_more:
        params = {
            "chainid": chain_id,
            "module": "account",
            "action": "token1155tx",
            "contractaddress": contract_address,
            "tokenid": token_id_param,
            "startblock": current_start,
            "endblock": end_block,
            "sort": "asc",
            "page": 1,
            "offset": offset,
            "apikey": api_key,
        }
        retries = 0
        success = False

        while retries < max_retries and not success:
            try:
                response = requests.get(base_url, params=params, timeout=REQUEST_TIMEOUT)
                response.raise_for_status()
                data = response.json()

                if data.get("status") == "0":
                    msg = data.get("message", "Unknown error")
                    if "No transactions found" in msg or "No record found" in msg:
                        has_more = False
                        break
                    raise RuntimeError(f"Etherscan API error: {msg}")

                result = data.get("result", [])
                if not result:
                    has_more = False
                    break

                keys_lower = {k.lower(): k for k in result[0].keys()}
                block_key = (
                    keys_lower.get("blocknumber")
                    or keys_lower.get("blockno")
                    or keys_lower.get("block")
                )
                block_range = ""
                if block_key:
                    blocks = [int(r.get(block_key, 0)) for r in result]
                    block_range = f", blocks {min(blocks)}–{max(blocks)}"
                log.info("  Etherscan batch: %d transfers%s", len(result), block_range)

                df_batch = pd.DataFrame(result)
                total_so_far = sum(len(t) for t in all_transfers) + len(df_batch)
                if max_transfers and total_so_far >= max_transfers:
                    take = max_transfers - sum(len(t) for t in all_transfers)
                    df_batch = df_batch.head(take)
                    all_transfers.append(df_batch)
                    has_more = False
                    log.info("  Reached total limit of %d transfers", max_transfers)
                else:
                    all_transfers.append(df_batch)
                    if len(result) < offset:
                        has_more = False
                    else:
                        if not block_key:
                            has_more = False
                            break
                        max_block = max(
                            int(r.get(block_key, 0)) for r in result
                        )
                        current_start = max_block + 1
                success = True
                if has_more:
                    time.sleep(rate_limit_delay)

            except requests.exceptions.RequestException as e:
                retries += 1
                if retries >= max_retries:
                    raise RuntimeError(
                        f"Failed after {max_retries} retries: {e}"
                    ) from e
                time.sleep(retry_delay * (2 ** (retries - 1)))

    if not all_transfers:
        return pd.DataFrame()

    df = pd.concat(all_transfers, ignore_index=True)
    return _normalize_transfer_df(df)


def main():
    parser = argparse.ArgumentParser(
        description="Fetch ERC-1155 transfers for a Polymarket event (Gamma + Etherscan)."
    )
    parser.add_argument(
        "slug",
        help="Event slug (e.g. arizona-us-senate-election-winner)",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Override output directory (default: on_chain_data/<event_slug>)",
    )
    parser.add_argument(
        "--max-transfers",
        type=int,
        default=50000,
        metavar="N",
        help="Max transfers to fetch per token (default: 50000, use 0 for no limit)",
    )
    args = parser.parse_args()

    max_per_token = args.max_transfers if args.max_transfers else None
    if max_per_token is not None:
        log.info("Cap: %d transfers per token", max_per_token)
    log.info("Starting fetch_transfers (slug=%s)", args.slug)
    api_key = load_env()
    log.info("Using ETHERSCAN_API_KEY from .env")
    repo_root = Path(__file__).resolve().parent.parent

    # 1. Gamma: event metadata + token IDs
    event = get_event_by_slug(args.slug)
    event_slug = slug_from_event(event)
    token_ids = collect_token_ids(event)
    if not token_ids:
        raise SystemExit("No clobTokenIds found in event markets.")
    log.info("Event has %d outcome token(s) to fetch", len(token_ids))

    out_dir = Path(args.output_dir) if args.output_dir else repo_root / "on_chain_data" / event_slug
    out_dir.mkdir(parents=True, exist_ok=True)
    log.info("Output directory: %s", out_dir)

    # 2. Write event metadata
    meta_path = out_dir / "event_metadata.json"
    log.info("Writing event_metadata.json...")
    with open(meta_path, "w") as f:
        json.dump(event, f, indent=2)
    log.info("Wrote %s", meta_path)

    # 3. Etherscan: fetch once (API returns same full set for any tokenid on Polygon), then split by tokenid
    total_cap = (max_per_token * len(token_ids)) if max_per_token else None
    df_all = fetch_erc1155_transfers_contract(
        api_key,
        token_id_param=token_ids[0],
        max_transfers=total_cap,
    )
    if df_all.empty:
        log.warning("No transfers returned from Etherscan")
    else:
        log.info("Fetched %d total transfers; splitting by token ID", len(df_all))
        if "tokenid" not in df_all.columns:
            raise SystemExit("Etherscan response missing tokenid column")
        for i, token_id in enumerate(tqdm(token_ids, desc="Writing token CSVs"), start=1):
            mask = df_all["tokenid"].astype(str) == str(token_id)
            df_token = df_all.loc[mask]
            if max_per_token and len(df_token) > max_per_token:
                df_token = df_token.head(max_per_token)
            safe_name = str(token_id).strip()
            csv_path = out_dir / f"{safe_name}_transfers.csv"
            df_token.to_csv(csv_path, index=False)
            log.info("  %s: %d transfers -> %s", safe_name[:24] + "...", len(df_token), csv_path.name)

    log.info("Done. All output under %s", out_dir)


if __name__ == "__main__":
    main()
