#!/usr/bin/env python3
"""
Compute per-user on-/off-market ERC-1155 activity and counterparty coverage
for a single Polymarket event/market.

For a given event slug and market id (e.g. slug
`arizona-us-senate-election-winner`, market id `500614`), this script:

- Loads the per-market transfer CSV with an `on_market` flag:

    on_chain_data/<slug>/off_market_transfers/per_market/<market_id>_transfers.csv

- Loads the full contract-transfer window CSV:

    on_chain_data/<slug>/<market_id>_contract_transfers_window.csv

- Filters the contract-window transfers down to:
    - the CTF ERC-1155 contract
    - the event's token IDs (from the per-market CSV)
    - transfers where either endpoint is an event user (appears in
      on-market per-market transfers, excluding infra + zero address)

- Left-joins the per-market `on_market` labels onto the filtered
  contract-window transfers using a robust key derived from on-chain
  fields present in both CSVs:
  (block_number, transaction_hash, token_id, from, to, value).

- Builds a user–transfer table (one row per user-side of a transfer)
  and computes, per user:
    - total number of transfers (n_total)
    - number of on-market transfers (n_on)
    - number of off-market transfers (n_off)
    - share on/off (pct_on, pct_off)

- Builds a user–counterparty graph (only user↔user links, excluding
  infra/zero), and for each user computes:
    - number of distinct counterparties (n_neighbors)
    - number of distinct counterparties that have *ever* appeared
      on-market for the event (n_neighbors_on)
    - coverage fraction (coverage = n_neighbors_on / n_neighbors)

Outputs:
- results/<slug>/<market_id>_user_on_off_shares.csv
- results/<slug>/<market_id>_user_counterparty_coverage.csv

Usage:
    python fetch_on_chain/analyze_on_off_market.py \\
        arizona-us-senate-election-winner 500614
"""

import argparse
from pathlib import Path
from typing import Iterable, Set

import pandas as pd

from strict_off_market import CTF_CONTRACT_ERC1155, polymarket_infra_set


ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"


def _normalize_addresses(df: pd.DataFrame, cols: Iterable[str]) -> pd.DataFrame:
    """Lowercase hex addresses in-place for the given columns."""
    for col in cols:
        if col in df.columns:
            df[col] = df[col].astype(str).str.lower()
    return df


def load_per_market_transfers(base_dir: Path, market_id: str) -> pd.DataFrame:
    """Load the per-market transfers CSV with on_market flags."""
    path = base_dir / "off_market_transfers" / "per_market" / f"{market_id}_transfers.csv"
    df = pd.read_csv(path)

    # Normalize expected columns.
    df = df.copy()
    df.columns = df.columns.str.lower()

    required_cols = {
        "block_number",
        "transaction_hash",
        "log_index",
        "token_id",
        "from",
        "to",
        "on_market",
    }
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"Missing columns in per-market CSV {path}: {sorted(missing)}")

    _normalize_addresses(df, ("from", "to"))
    df["transaction_hash"] = df["transaction_hash"].astype(str).str.lower()
    df["token_id"] = df["token_id"].astype(str)
    df["block_number"] = pd.to_numeric(df["block_number"], errors="coerce").astype("Int64")
    df["log_index"] = pd.to_numeric(df["log_index"], errors="coerce").astype("Int64")
    df["on_market"] = df["on_market"].astype(bool)

    return df


def load_contract_window_transfers(base_dir: Path, market_id: str) -> pd.DataFrame:
    """
    Load the full contract-transfers window CSV for this market.

    Expected columns (based on fetch_transfers_by_time outputs):
        blocknumber, timestamp, transactionhash, tokenid, tokenvalue,
        contractaddress, from, to, ...
    """
    path = base_dir / f"{market_id}_contract_transfers_window.csv"
    df = pd.read_csv(path)
    df = df.copy()
    df.columns = df.columns.str.lower()

    # Map to snake_case names to align with per-market CSV.
    col_map = {
        "blocknumber": "block_number",
        "transactionhash": "transaction_hash",
        "tokenid": "token_id",
        "tokenvalue": "value",
    }
    for old, new in col_map.items():
        if old in df.columns:
            df = df.rename(columns={old: new})

    required_cols = {
        "block_number",
        "transaction_hash",
        "token_id",
        "contractaddress",
        "from",
        "to",
        "value",
    }
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(
            f"Missing columns in contract-transfers window CSV {path}: {sorted(missing)}"
        )

    _normalize_addresses(df, ("contractaddress", "from", "to"))
    df["transaction_hash"] = df["transaction_hash"].astype(str).str.lower()
    df["token_id"] = df["token_id"].astype(str)
    df["block_number"] = pd.to_numeric(df["block_number"], errors="coerce").astype("Int64")
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("Int64")

    return df


def compute_event_user_set(
    df_market: pd.DataFrame, pm: Set[str]
) -> Set[str]:
    """
    Define event user addresses: all from/to in per-market transfers that
    are on-market, excluding infra + zero address.
    """
    on_mask = df_market["on_market"] == True  # noqa: E712
    users: Set[str] = set()

    for col in ("from", "to"):
        if col not in df_market.columns:
            continue
        vals = df_market.loc[on_mask, col].dropna().astype(str).str.lower()
        vals = vals[~vals.isin(pm | {ZERO_ADDRESS})]
        users.update(vals.tolist())

    return users


def label_event_transfers(
    df_window: pd.DataFrame,
    df_market: pd.DataFrame,
    event_users: Set[str],
) -> pd.DataFrame:
    """
    Restrict the contract-window transfers to:
      - CTF ERC-1155 contract
      - event token IDs (from df_market)
      - rows where from or to is an event user
    Then left-join `on_market` flag from df_market.
    """
    # Filter to CTF contract.
    df = df_window.copy()
    df = df[df["contractaddress"] == CTF_CONTRACT_ERC1155.lower()]

    # Restrict to event's token IDs.
    event_token_ids = sorted(df_market["token_id"].astype(str).unique())
    df = df[df["token_id"].isin(event_token_ids)]

    # Restrict to transfers involving event users.
    mask_users = df["from"].isin(event_users) | df["to"].isin(event_users)
    df = df[mask_users].copy()

    if df.empty:
        return df.assign(on_market=False)

    # Prepare for join. We do not have log_index in the window CSV, so use
    # a combination of fields that uniquely identify a transfer in both
    # views.
    merge_cols = [
        "block_number",
        "transaction_hash",
        "token_id",
        "from",
        "to",
        "value",
    ]

    # Ensure df has the merge columns with consistent types.
    for col in merge_cols:
        if col not in df.columns:
            raise ValueError(f"Expected column {col!r} in window DataFrame for join.")

    df_market_keyed = df_market.copy()

    # Align dtypes for join keys.
    df_market_keyed["block_number"] = df_market_keyed["block_number"].astype("Int64")
    df_market_keyed["token_id"] = df_market_keyed["token_id"].astype(str)
    df_market_keyed["transaction_hash"] = (
        df_market_keyed["transaction_hash"].astype(str).str.lower()
    )
    if "value" in df_market_keyed.columns:
        df_market_keyed["value"] = pd.to_numeric(
            df_market_keyed["value"], errors="coerce"
        ).astype("Int64")

    df["block_number"] = df["block_number"].astype("Int64")
    df["token_id"] = df["token_id"].astype(str)
    df["transaction_hash"] = df["transaction_hash"].astype(str).str.lower()

    # Ensure numeric value alignment on the window side as well.
    df["value"] = pd.to_numeric(df["value"], errors="coerce").astype("Int64")

    df_labeled = df.merge(
        df_market_keyed[merge_cols + ["on_market"]],
        on=merge_cols,
        how="left",
        suffixes=("", "_market"),
    )

    # Missing on_market means "not seen as on-market in per-market file" -> off-market.
    df_labeled["on_market"] = df_labeled["on_market"].fillna(False).astype(bool)

    return df_labeled


def build_user_transfer_view(
    df_labeled: pd.DataFrame,
) -> pd.DataFrame:
    """
    Build a user–transfer long-form view:
      one row per (user, counterparty, on_market) side of each transfer.
    """
    records = []

    for _, row in df_labeled.iterrows():
        from_addr = str(row["from"]).lower()
        to_addr = str(row["to"]).lower()
        on_market = bool(row["on_market"])

        # From-side perspective.
        records.append(
            {
                "user": from_addr,
                "counterparty": to_addr,
                "on_market": on_market,
            }
        )

        # To-side perspective.
        records.append(
            {
                "user": to_addr,
                "counterparty": from_addr,
                "on_market": on_market,
            }
        )

    df_long = pd.DataFrame.from_records(records)
    return df_long


def compute_user_on_off_shares(
    df_long: pd.DataFrame, pm: Set[str]
) -> pd.DataFrame:
    """
    Compute per-user on-/off-market transaction shares.

    We treat each (user, transfer side) as one observation, and count how
    many are on_market vs off_market. Infra + zero addresses are excluded
    as "users" but can still appear as counterparties.
    """
    # Exclude infra + zero as users.
    mask_user = ~df_long["user"].isin(pm | {ZERO_ADDRESS})
    df_users = df_long[mask_user].copy()

    if df_users.empty:
        return pd.DataFrame(
            columns=["user", "n_total", "n_on", "n_off", "pct_on", "pct_off"]
        )

    # Aggregate directly on the DataFrame groupby to avoid the
    # SeriesGroupBy/tuple kwargs issue.
    agg = df_users.groupby("user", as_index=False).agg(
        n_total=("on_market", "size"),
        n_on=("on_market", "sum"),
    )
    agg["n_off"] = agg["n_total"] - agg["n_on"]
    agg["pct_on"] = agg["n_on"] / agg["n_total"]
    agg["pct_off"] = agg["n_off"] / agg["n_total"]

    return agg.sort_values("n_total", ascending=False).reset_index(drop=True)


def compute_user_counterparty_coverage(
    df_long: pd.DataFrame, pm: Set[str], event_on_users: Set[str]
) -> pd.DataFrame:
    """
    For each user, compute what fraction of their distinct counterparties
    have appeared on-market for the event.

    - Only consider user↔user relationships where *both* endpoints are
      non-infra and non-zero addresses.
    - event_on_users is the set of addresses that have ever appeared as
      from/to in per-market transfers with on_market == True (excluding
      infra + zero).
    """
    if df_long.empty:
        return pd.DataFrame(
            columns=["user", "n_neighbors", "n_neighbors_on", "coverage"]
        )

    # Keep only user↔user edges (non-infra, non-zero).
    blocked = pm | {ZERO_ADDRESS}
    mask_user = ~df_long["user"].isin(blocked)
    mask_cp = ~df_long["counterparty"].isin(blocked)
    df_pairs = df_long[mask_user & mask_cp].copy()
    df_pairs = df_pairs.dropna(subset=["counterparty"])

    if df_pairs.empty:
        return pd.DataFrame(
            columns=["user", "n_neighbors", "n_neighbors_on", "coverage"]
        )

    # Unique undirected edges per (user, counterparty).
    unique_pairs = df_pairs[["user", "counterparty"]].drop_duplicates()

    neighbors_all = unique_pairs.groupby("user")["counterparty"].agg(list)

    rows = []
    for user, cps in neighbors_all.items():
        cps_set = set(cps)
        n_neighbors = len(cps_set)
        if n_neighbors == 0:
            n_neighbors_on = 0
            coverage = 0.0
        else:
            n_neighbors_on = len(cps_set & event_on_users)
            coverage = n_neighbors_on / n_neighbors

        rows.append(
            {
                "user": user,
                "n_neighbors": n_neighbors,
                "n_neighbors_on": n_neighbors_on,
                "coverage": coverage,
            }
        )

    df_cov = pd.DataFrame(rows)
    return df_cov.sort_values("n_neighbors", ascending=False).reset_index(drop=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Compute per-user on-/off-market activity and counterparty coverage "
            "for a Polymarket event/market."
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
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    base_dir = repo_root / "on_chain_data" / args.slug
    if not base_dir.exists():
        raise SystemExit(f"Base directory not found: {base_dir}")

    pm = polymarket_infra_set()

    df_market = load_per_market_transfers(base_dir, args.market_id)
    df_window = load_contract_window_transfers(base_dir, args.market_id)

    # Event user set and event on-market user set (same definition here).
    event_users = compute_event_user_set(df_market, pm)
    event_on_users = set(event_users)

    if not event_users:
        raise SystemExit("No event users found in per-market transfers.")

    df_labeled = label_event_transfers(df_window, df_market, event_users)
    if df_labeled.empty:
        raise SystemExit("No labeled event transfers found after filtering.")

    df_long = build_user_transfer_view(df_labeled)

    user_shares = compute_user_on_off_shares(df_long, pm)
    user_cov = compute_user_counterparty_coverage(df_long, pm, event_on_users)

    results_dir = repo_root / "results" / args.slug
    results_dir.mkdir(parents=True, exist_ok=True)

    shares_path = results_dir / f"{args.market_id}_user_on_off_shares.csv"
    cov_path = results_dir / f"{args.market_id}_user_counterparty_coverage.csv"

    user_shares.to_csv(shares_path, index=False)
    user_cov.to_csv(cov_path, index=False)

    print(f"Wrote user on/off shares to {shares_path}")
    print(f"Wrote user counterparty coverage to {cov_path}")


if __name__ == "__main__":
    main()

