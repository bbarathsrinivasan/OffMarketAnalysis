#!/usr/bin/env python3
"""
Analyze market-clob-filtered activity for Polymarket users (Option A).

For a given event slug and market id (e.g. slug
`arizona-us-senate-election-winner`, market id `500614`), this script:

- Loads the trades CSV:

    <slug>/<market_id>_trades.csv

  and collects all unique maker/taker wallet addresses.

- Loads clobTokenIds for the provided market id from event metadata.

- For each unique user address, queries Polygonscan token1155 transfers and
  keeps only rows whose tokenID is in that market's clobTokenIds.

- Classifies each transaction *from the user's perspective* as:
    - "polymarket": if either the from or to address in that tx is one of
      the known Polymarket infra addresses (including the CTF ERC‑1155
      contract).
    - "user_user": otherwise (pure wallet↔wallet activity).

- Aggregates per user (on the clob-filtered set):
    - total_txs = polymarket_txs + user_user_txs
    - polymarket_txs
    - user_user_txs
    - pct_polymarket, pct_user_user

Writes a CSV:

    results/<slug>/<market_id>_user_global_activity_optionA_clob_filtered.csv

which lets you answer:
    - "Within this market's clob IDs, what % touches Polymarket infra?"
    - "Within this market's clob IDs, how much is pure user↔user?"

Usage:
    python fetch_on_chain/analyze_user_global_activity.py \\
        arizona-us-senate-election-winner 500614
"""

import argparse
import json
import os
import time
from collections import Counter
from pathlib import Path
from typing import Dict, List, Set

import pandas as pd
import requests
from dotenv import load_dotenv

from strict_off_market import CTF_CONTRACT_ERC1155, polymarket_infra_set


# Use Etherscan/Polygonscan V2 API (requires chainid).
POLYGONSCAN_BASE = "https://api.etherscan.io/v2/api"
MAX_TXS_PER_USER = 1000
RATE_LIMIT_DELAY = 0.25  # seconds between API calls
REQUEST_TIMEOUT = 30


def load_api_key(repo_root: Path) -> str:
    """Load ETHERSCAN_API_KEY (Polygonscan key) from .env at repo root."""
    env_path = repo_root / ".env"
    load_dotenv(env_path)
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit(
            "Missing or placeholder ETHERSCAN_API_KEY in .env "
            f"(expected at {env_path})."
        )
    return key


def load_trades_users(trades_path: Path) -> List[str]:
    """Load unique maker/taker addresses from the trades CSV."""
    df = pd.read_csv(trades_path)
    df = df.copy()
    df.columns = df.columns.str.lower()

    if "maker" not in df.columns or "taker" not in df.columns:
        raise ValueError(
            f"Trades CSV at {trades_path} must contain 'maker' and 'taker' columns."
        )

    users = set()
    for col in ("maker", "taker"):
        vals = df[col].dropna().astype(str).str.lower()
        users.update(vals.tolist())

    return sorted(users)


def _parse_clob_ids(raw: object) -> Set[str]:
    """Parse clobTokenIds field into a set of string token IDs."""
    if raw is None:
        return set()
    if isinstance(raw, list):
        return {str(x).strip() for x in raw if str(x).strip()}
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return set()
        if s.startswith("["):
            try:
                arr = json.loads(s)
                return {str(x).strip() for x in arr if str(x).strip()}
            except json.JSONDecodeError:
                pass
        return {p.strip().strip('"[]') for p in s.split(",") if p.strip()}
    return set()


def load_market_clob_ids(repo_root: Path, slug: str, market_id: str) -> Set[str]:
    """
    Load clobTokenIds for a specific market from:
      on_chain_data/<slug>/event_metadata.json
    """
    meta_path = repo_root / "on_chain_data" / slug / "event_metadata.json"
    if not meta_path.exists():
        raise SystemExit(f"Metadata not found: {meta_path}")
    try:
        event_data = json.loads(meta_path.read_text())
    except json.JSONDecodeError as e:
        raise SystemExit(f"Invalid JSON in metadata file: {meta_path}") from e

    markets = event_data.get("markets") or []
    market = next((m for m in markets if str(m.get("id", "")) == str(market_id)), None)
    if market is None:
        raise SystemExit(f"Market id {market_id} not found in {meta_path}")
    ids = _parse_clob_ids(market.get("clobTokenIds"))
    if not ids:
        raise SystemExit(f"No clobTokenIds found for market id {market_id} in {meta_path}")
    return ids


def _fetch_account_action(
    addr: str, action: str, api_key: str, max_txs: int
) -> List[Dict]:
    """
    Generic helper to call Polygonscan account endpoints with offset=max_txs,
    page=1, sort=desc as per Etherscan guidance.
    """
    params = {
        "chainid": 137,  # Polygon PoS
        "module": "account",
        "action": action,
        "address": addr,
        "startblock": 0,
        "endblock": 99999999,
        "page": 1,
        "offset": max_txs,
        "sort": "desc",
        "apikey": api_key,
    }
    try:
        r = requests.get(POLYGONSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
        r.raise_for_status()
        data = r.json()
    except requests.RequestException as e:
        print(f"Error fetching {action} for {addr}: {e}")
        return []

    if data.get("status") != "1":
        return []

    result = data.get("result") or []
    for tx in result:
        if "from" in tx:
            tx["from"] = str(tx["from"]).lower()
        if "to" in tx:
            tx["to"] = str(tx["to"]).lower()
        if "hash" in tx:
            tx["hash"] = str(tx["hash"]).lower()
    return result


def fetch_user_activities(
    addr: str, api_key: str, max_txs: int = MAX_TXS_PER_USER, clob_ids: Set[str] | None = None
) -> List[Dict]:
    """
    Fetch up to max_txs recent activities for an address across:
      - normal txs        (txlist)
      - internal txs      (txlistinternal)
      - ERC-20 transfers  (tokentx)
      - ERC-721 transfers (tokennfttx)
      - ERC-1155 transfers(token1155tx)

    Each returned dict is expected to have at least from/to/hash fields.
    """
    # If clob_ids are provided, only token1155tx can be precisely filtered by market token IDs.
    if clob_ids:
        actions = ["token1155tx"]
    else:
        actions = [
            "txlist",
            "txlistinternal",
            "tokentx",
            "tokennfttx",
            "token1155tx",
        ]

    all_txs: List[Dict] = []
    seen_keys = set()

    for action in actions:
        txs = _fetch_account_action(addr, action, api_key, max_txs)
        for tx in txs:
            if clob_ids:
                if action != "token1155tx":
                    continue
                token_id = str(tx.get("tokenID") or tx.get("tokenid") or "").strip()
                if token_id not in clob_ids:
                    continue
                contract_addr = str(tx.get("contractAddress") or tx.get("contractaddress") or "").lower()
                if contract_addr and contract_addr != CTF_CONTRACT_ERC1155.lower():
                    continue
            key = (
                tx.get("hash", ""),
                tx.get("from", ""),
                tx.get("to", ""),
                tx.get("contractAddress", ""),
                tx.get("tokenID", ""),
                tx.get("value", ""),
            )
            if key in seen_keys:
                continue
            seen_keys.add(key)
            all_txs.append(tx)

    return all_txs


def classify_tx(tx: Dict, user_addr: str, pm_set: set[str]) -> str:
    """
    Classify a single transaction from the perspective of user_addr.

    Returns:
        "polymarket" if either side in pm_set,
        "user_user" if both sides are non-Polymarket,
        "ignore" if the tx doesn't actually involve user_addr.
    """
    from_addr = str(tx.get("from", "")).lower()
    to_addr = str(tx.get("to", "")).lower()
    user_addr = user_addr.lower()

    if user_addr not in {from_addr, to_addr}:
        return "ignore"

    if from_addr in pm_set or to_addr in pm_set:
        return "polymarket"

    return "user_user"


def summarize_user_activity(
    addr: str,
    api_key: str,
    pm_set: set[str],
    max_txs: int = MAX_TXS_PER_USER,
    clob_ids: Set[str] | None = None,
) -> Dict:
    """Fetch and summarize global activity for a single user address."""
    txs = fetch_user_activities(addr, api_key, max_txs=max_txs, clob_ids=clob_ids)
    counts: Counter = Counter()

    for tx in txs:
        label = classify_tx(tx, addr, pm_set)
        if label == "ignore":
            continue
        counts[label] += 1

    polymarket_txs = counts["polymarket"]
    user_user_txs = counts["user_user"]
    total = polymarket_txs + user_user_txs

    pct_polymarket = polymarket_txs / total if total else 0.0
    pct_user_user = user_user_txs / total if total else 0.0

    return {
        "user": addr.lower(),
        "total_txs": total,
        "polymarket_txs": polymarket_txs,
        "user_user_txs": user_user_txs,
        "pct_polymarket": pct_polymarket,
        "pct_user_user": pct_user_user,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Analyze global on-chain activity for Polymarket users "
            "(Option A: only infra + CTF contracts considered Polymarket)."
        )
    )
    parser.add_argument(
        "slug",
        help="Event slug (e.g. arizona-us-senate-election-winner)",
    )
    parser.add_argument(
        "market_id",
        help="Numeric market id (e.g. 500614)",
    )
    parser.add_argument(
        "--max-txs",
        type=int,
        default=MAX_TXS_PER_USER,
        help="Max number of recent transactions to fetch per user (default: 1000).",
    )
    parser.add_argument(
        "--limit-users",
        type=int,
        default=None,
        help="Optional cap on number of users to process (for testing).",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    api_key = load_api_key(repo_root)

    # Trades file lives at <slug>/<market_id>_trades.csv
    trades_path = repo_root / args.slug / f"{args.market_id}_trades.csv"
    if not trades_path.exists():
        raise SystemExit(f"Trades CSV not found: {trades_path}")

    users = load_trades_users(trades_path)
    if not users:
        raise SystemExit(f"No maker/taker addresses found in {trades_path}")

    if args.limit_users is not None:
        users = users[: args.limit_users]

    print(f"Found {len(users)} unique maker/taker addresses in trades.")
    market_clob_ids = load_market_clob_ids(repo_root, args.slug, args.market_id)
    print(f"Using {len(market_clob_ids)} clobTokenIds for market {args.market_id}.")

    # Polymarket set: infra addresses + CTF ERC-1155 contract.
    pm_set = set(polymarket_infra_set())
    pm_set.add(CTF_CONTRACT_ERC1155.lower())

    rows: List[Dict] = []
    for i, addr in enumerate(users, start=1):
        print(f"[{i}/{len(users)}] Analyzing {addr} ...")
        summary = summarize_user_activity(
            addr,
            api_key,
            pm_set,
            max_txs=args.max_txs,
            clob_ids=market_clob_ids,
        )
        rows.append(summary)
        time.sleep(RATE_LIMIT_DELAY)

    df_out = pd.DataFrame(rows)

    results_dir = repo_root / "results" / args.slug
    results_dir.mkdir(parents=True, exist_ok=True)

    out_path = results_dir / f"{args.market_id}_user_global_activity_optionA_clob_filtered.csv"
    df_out.to_csv(out_path, index=False)

    print(f"Wrote user global activity summary to {out_path}")


if __name__ == "__main__":
    main()

