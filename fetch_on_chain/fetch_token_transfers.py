#!/usr/bin/env python3
"""
Fetch ERC-1155 transfers for a single token ID (Polygon / Polymarket CTF).

This script does NOT use Gamma / event slugs / CLOB token IDs.
You provide an ERC-1155 token ID and it writes a CSV of transfers for that token.

Important note (Polygon / Etherscan v2):
The `account=token1155tx` endpoint does not reliably filter by `tokenid` on Polygon
(we observed identical results for different tokenid query params). This script
therefore fetches the contract-wide transfer stream and filters rows client-side
by the `tokenID` field in the response.

Usage:
  python fetch_on_chain/fetch_token_transfers.py <token_id>
  python fetch_on_chain/fetch_token_transfers.py 1044182026500000034667... --max-transfers 50000

Outputs:
  on_chain_data/token_<token_id>/<token_id>_transfers.csv
"""

import argparse
import json
import logging
import os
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

ETHERSCAN_BASE = "https://api.etherscan.io/v2/api"
POLYGON_CHAIN_ID = 137
CTF_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"

PAGE = 1
OFFSET = 10000  # max window; we paginate by startblock
RATE_LIMIT_DELAY = 0.2
MAX_RETRIES = 3
RETRY_DELAY = 1.0
REQUEST_TIMEOUT = 30


def load_api_key() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def _normalize_transfer_df(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df.columns = df.columns.str.lower()
    mapping = {
        "txhash": "transactionhash",
        "hash": "transactionhash",
        "blockno": "blocknumber",
        "timestamp": "timestamp",
        "tokenid": "tokenid",
        "logindex": "logindex",
    }
    for old, new in mapping.items():
        if old in df.columns and new not in df.columns:
            df = df.rename(columns={old: new})
    if "transactionhash" in df.columns:
        df["transactionhash"] = df["transactionhash"].astype(str).str.lower()
    if "tokenid" in df.columns:
        df["tokenid"] = df["tokenid"].astype(str)
    for col in ("blocknumber", "timestamp", "value", "logindex"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df


def fetch_token_transfers(
    api_key: str,
    token_id: str,
    start_block: int = 0,
    end_block: int = 99999999,
    max_transfers: int | None = 50000,
    contract_address: str = CTF_CONTRACT,
) -> pd.DataFrame:
    """
    Fetch up to max_transfers transfers for a given ERC-1155 token ID.

    Implementation detail:
    We query token1155tx for the contract stream (page=1, offset=10000) and
    advance startblock by the max block seen when we get a full page back.
    Each batch is filtered client-side to token_id using the response tokenID column.
    """
    wanted = str(token_id).strip().strip('"')
    log.info("Fetching transfers for token_id=%s (cap=%s)", wanted, "none" if not max_transfers else max_transfers)
    log.info("Note: Etherscan token1155tx tokenid filter is ignored on Polygon; filtering client-side.")

    collected: list[pd.DataFrame] = []
    current_start = start_block
    total_kept = 0

    with tqdm(desc="Etherscan batches", unit="batch") as pbar:
        while True:
            params = {
                "chainid": POLYGON_CHAIN_ID,
                "module": "account",
                "action": "token1155tx",
                "contractaddress": contract_address,
                # tokenid param included but not relied upon
                "tokenid": wanted,
                "startblock": current_start,
                "endblock": end_block,
                "sort": "asc",
                "page": PAGE,
                "offset": OFFSET,
                "apikey": api_key,
            }

            retries = 0
            while True:
                try:
                    r = requests.get(ETHERSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
                    r.raise_for_status()
                    data = r.json()
                    break
                except requests.exceptions.RequestException as e:
                    retries += 1
                    if retries >= MAX_RETRIES:
                        raise RuntimeError(f"Failed after {MAX_RETRIES} retries: {e}") from e
                    time.sleep(RETRY_DELAY * (2 ** (retries - 1)))

            if data.get("status") == "0":
                msg = data.get("message", "Unknown error")
                if "No transactions found" in msg or "No record found" in msg:
                    log.info("No more results (message=%s).", msg)
                    break
                raise RuntimeError(f"Etherscan API error: {msg}")

            result = data.get("result", [])
            if not result:
                break

            # Identify block key for pagination
            keys_lower = {k.lower(): k for k in result[0].keys()}
            block_key = keys_lower.get("blocknumber") or keys_lower.get("blockno") or keys_lower.get("block")
            if not block_key:
                log.warning("Could not find blockNumber key; stopping pagination.")
                break

            # Filter to token_id (response uses tokenID / tokenid)
            token_key = keys_lower.get("tokenid") or keys_lower.get("tokenid".lower()) or keys_lower.get("tokenID".lower())
            token_key = token_key or keys_lower.get("tokenid")  # best effort
            if not token_key:
                # fall back to raw 'tokenID' field
                token_key = "tokenID" if "tokenID" in result[0] else "tokenid"

            kept_rows = [row for row in result if str(row.get(token_key, "")).strip() == wanted]
            blocks = [int(row.get(block_key, 0)) for row in result]
            log.info(
                "Batch: fetched=%d kept=%d blocks=%d–%d startblock=%d",
                len(result),
                len(kept_rows),
                min(blocks) if blocks else 0,
                max(blocks) if blocks else 0,
                current_start,
            )

            if kept_rows:
                df_kept = pd.DataFrame(kept_rows)
                collected.append(df_kept)
                total_kept += len(df_kept)
                if max_transfers and total_kept >= max_transfers:
                    log.info("Reached max_transfers=%d for token_id=%s", max_transfers, wanted)
                    break

            # paginate
            if len(result) < OFFSET:
                break

            current_start = max(blocks) + 1
            pbar.update(1)
            time.sleep(RATE_LIMIT_DELAY)

    if not collected:
        return _normalize_transfer_df(pd.DataFrame())

    df = pd.concat(collected, ignore_index=True)
    if max_transfers and len(df) > max_transfers:
        df = df.head(max_transfers)
    return _normalize_transfer_df(df)


def main():
    parser = argparse.ArgumentParser(description="Fetch ERC-1155 transfers for a single token ID (Polygon / Polymarket CTF).")
    parser.add_argument("token_id", help="ERC-1155 token ID to filter for (numeric string)")
    parser.add_argument("--start-block", type=int, default=0)
    parser.add_argument("--end-block", type=int, default=99999999)
    parser.add_argument(
        "--max-transfers",
        type=int,
        default=50000,
        metavar="N",
        help="Max transfers to keep for this token (default: 50000, use 0 for no limit).",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Override output directory (default: on_chain_data/token_<token_id>/)",
    )
    args = parser.parse_args()

    max_transfers = args.max_transfers if args.max_transfers else None
    api_key = load_api_key()
    repo_root = Path(__file__).resolve().parent.parent

    token_id = str(args.token_id).strip().strip('"')
    out_dir = Path(args.output_dir) if args.output_dir else repo_root / "on_chain_data" / f"token_{token_id}"
    out_dir.mkdir(parents=True, exist_ok=True)

    # record run params
    with open(out_dir / "run_params.json", "w") as f:
        json.dump(
            {
                "token_id": token_id,
                "start_block": args.start_block,
                "end_block": args.end_block,
                "max_transfers": max_transfers,
                "contract_address": CTF_CONTRACT,
                "chainid": POLYGON_CHAIN_ID,
                "endpoint": ETHERSCAN_BASE,
                "note": "token1155tx tokenid param ignored on Polygon; filtered client-side by response tokenID",
            },
            f,
            indent=2,
        )

    df = fetch_token_transfers(
        api_key=api_key,
        token_id=token_id,
        start_block=args.start_block,
        end_block=args.end_block,
        max_transfers=max_transfers,
    )
    csv_path = out_dir / f"{token_id}_transfers.csv"
    df.to_csv(csv_path, index=False)
    log.info("Wrote %d rows to %s", len(df), csv_path)


if __name__ == "__main__":
    main()

