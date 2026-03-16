#!/usr/bin/env python3
"""
Fetch ERC-1155 transfers for the CTF contract, restricted to the time
windows of each market in a Polymarket event (using event_metadata.json).

Usage:
  python fetch_on_chain/fetch_transfers_by_time.py arizona-us-senate-election-winner

This script:
  - Loads on_chain_data/<slug>/event_metadata.json
  - For each market in event["markets"], reads its startDate and endDate
  - Uses Etherscan v2 getblocknobytime (with chainid=137) to map those
    timestamps to a block range [start_block, end_block]
  - Calls fetch_erc1155_transfers_contract for that block window, capped
    at 50,000 transfers per market
  - Optionally filters exactly by timestamp
  - Writes one CSV per market under on_chain_data/<slug>/:
        <market_id>_contract_transfers_window.csv
  - Additionally, filters by the market's clobTokenIds and writes those
    filtered rows to on_chain_data/<slug>/filter transactions/
"""

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Tuple

import pandas as pd
import requests

# We are in the same directory as fetch_transfers.py, so we import it as a
# sibling module rather than as a package.
from fetch_transfers import (
    ETHERSCAN_BASE,
    POLYGON_CHAIN_ID,
    CTF_CONTRACT,
    fetch_erc1155_transfers_contract,
    load_env,
)


# Cap per market time window (analogous to earlier 50k cap per token)
MAX_TRANSFERS_PER_MARKET = 500_000


def parse_iso8601_utc(s: str) -> int:
    """
    Parse an ISO8601 string like '2024-04-03T21:42:04.216Z' to Unix seconds (UTC).
    """
    s = s.strip()
    if s.endswith("Z"):
        s = s.replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


def get_block_by_timestamp(
    ts: int,
    api_key: str,
    closest: str = "before",
    chain_id: int = POLYGON_CHAIN_ID,
) -> int:
    """
    Use Etherscan v2 getblocknobytime to map timestamp -> block number.

    Docs:
      https://docs.etherscan.io/api-reference/endpoint/getblocknobytime

    Endpoint pattern:
      GET ETHERSCAN_BASE?chainid=<id>&module=block&action=getblocknobytime
          &timestamp=<unix>&closest=before|after&apikey=<key>
    """
    params = {
        "chainid": chain_id,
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
        raise RuntimeError(f"getblocknobytime error for ts={ts}: {data}")
    return int(data["result"])


def load_event_metadata(slug: str, repo_root: Path) -> Dict[str, Any]:
    """Load on_chain_data/<slug>/event_metadata.json."""
    meta_path = repo_root / "on_chain_data" / slug / "event_metadata.json"
    if not meta_path.exists():
        raise SystemExit(f"event_metadata.json not found at {meta_path}")
    with open(meta_path, "r") as f:
        return json.load(f)


def market_time_window(market: Dict[str, Any]) -> Tuple[int, int]:
    """
    Extract start/end timestamps for a single market entry.

    Falls back to event-level dates should fields be missing; callers can
    handle exceptions if strict behavior is desired.
    """
    start_iso = market.get("startDate")
    end_iso = market.get("endDate")
    if not start_iso or not end_iso:
        raise ValueError("Market missing startDate or endDate")
    start_ts = parse_iso8601_utc(start_iso)
    end_ts = parse_iso8601_utc(end_iso)
    return start_ts, end_ts


def parse_clob_token_ids(raw: Any) -> list[str]:
    """
    Parse clobTokenIds field from a market into a list of string IDs.

    Mirrors the logic in fetch_transfers.collect_token_ids but operates
    on a single market entry instead of the whole event.
    """
    if not raw:
        return []
    ids: list[str]
    if isinstance(raw, list):
        ids = [str(x).strip() for x in raw if x]
    elif isinstance(raw, str):
        s = raw.strip()
        if s.startswith("["):
            try:
                parsed = json.loads(s)
                ids = [str(x).strip() for x in parsed if x]
            except json.JSONDecodeError:
                ids = [p.strip().strip('"[]') for p in s.split(",") if p.strip()]
        else:
            ids = [p.strip().strip('"[]') for p in s.split(",") if p.strip()]
    else:
        return []
    return [tid for tid in ids if tid]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch ERC-1155 transfers for the CTF contract, "
            "restricted to each market's time window for a Polymarket event."
        )
    )
    parser.add_argument(
        "slug",
        help="Event slug (e.g. arizona-us-senate-election-winner)",
    )
    parser.add_argument(
        "--no-timestamp-filter",
        action="store_true",
        help=(
            "Skip post-filtering by timestamp and rely solely on block windows. "
            "By default, results are additionally filtered by the exact "
            "start/end timestamps."
        ),
    )
    args = parser.parse_args()

    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent

    event = load_event_metadata(args.slug, repo_root)
    markets = event.get("markets") or []
    if not markets:
        raise SystemExit("No markets found in event_metadata.json")

    out_dir = repo_root / "on_chain_data" / args.slug
    out_dir.mkdir(parents=True, exist_ok=True)
    filtered_dir = out_dir / "filter transactions"
    filtered_dir.mkdir(parents=True, exist_ok=True)

    for market in markets:
        market_id = market.get("id") or "unknown"
        question = market.get("question", "").strip()
        try:
            start_ts, end_ts = market_time_window(market)
        except ValueError:
            # Skip markets without a well-defined time window
            continue

        start_block = get_block_by_timestamp(start_ts, api_key, closest="before")
        end_block = get_block_by_timestamp(end_ts, api_key, closest="after")

        print(
            f"Market {market_id}: '{question}'\n"
            f"  time window: [{start_ts}, {end_ts}] (unix)\n"
            f"  block window: [{start_block}, {end_block}]"
        )

        df_all = fetch_erc1155_transfers_contract(
            api_key=api_key,
            contract_address=CTF_CONTRACT,
            start_block=start_block,
            end_block=end_block,
            max_transfers=MAX_TRANSFERS_PER_MARKET,
        )

        if df_all.empty:
            print(f"  -> No transfers returned in this block window.")
            continue

        if not args.no_timestamp_filter and "timestamp" in df_all.columns:
            df_all = df_all[
                (df_all["timestamp"] >= start_ts) & (df_all["timestamp"] <= end_ts)
            ].copy()
            if df_all.empty:
                print("  -> No transfers remained after timestamp filter.")
                continue

        out_path = out_dir / f"{market_id}_contract_transfers_window.csv"
        df_all.to_csv(out_path, index=False)
        print(f"  -> Wrote {len(df_all)} transfers to {out_path.name}")

        # Also write per-clobTokenId filtered CSVs into "filter transactions"
        clob_raw = market.get("clobTokenIds")
        clob_ids = parse_clob_token_ids(clob_raw)
        if clob_ids and "tokenid" in df_all.columns:
            for tid in clob_ids:
                mask = df_all["tokenid"].astype(str) == str(tid)
                df_token = df_all.loc[mask]
                if df_token.empty:
                    continue
                safe_tid = str(tid).strip()
                filtered_path = filtered_dir / f"{market_id}_{safe_tid}_filtered_transfers.csv"
                df_token.to_csv(filtered_path, index=False)
                print(
                    f"    -> Wrote {len(df_token)} transfers "
                    f"for clobTokenId={safe_tid} to {filtered_path.name}"
                )


if __name__ == "__main__":
    main()

