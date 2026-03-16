#!/usr/bin/env python3
"""
Detect "strict off-market" ERC-1155 transfers for a Polymarket event.

Definition (your spec):
  A row is off-market iff:
    - contractaddress == 0x4D97DCd97eC945f40cF65F87097ACe5EA0476045
    - from   NOT in PM
    - to     NOT in PM

Where PM is the set of all Polymarket infra addresses, including:
  - 0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E (CTF polymarket contract)
  - 0x4D97DCd97eC945f40cF65F87097ACe5EA0476045 (ERC‑1155 conditional tokens)
  - 0xd91e80cf2e7be2e162c6513ced06f1dd0da35296
  - 0xc5d563a36ae78145c45a50134d48a1215220f80a
  - 0x4cc3522b689a6bf1fb4a2444c523e7776db47552
  - 0x3cf3e8d5427aed066a7a5926980600f6c3cf87b3
  - 0xa5ef39c3d3e10d0b270233af41cac69796b12966
  - 0x6356fb47642a028bc09df92023c35a21a0b41885
  - 0xaB45c5A4B0c941a2F231C04C3f49182e1A254052

This script assumes you've already run:
  python fetch_on_chain/fetch_transfers_by_time.py <slug>

and that you have clobId-filtered CSVs:
  on_chain_data/<slug>/filter transactions/<market_id>_<clobId>_filtered_transfers.csv

It then:
  - Loads each *_filtered_transfers.csv
  - Applies the strict off-market predicate
  - Writes a corresponding file to:
        on_chain_data/<slug>/strict_off_market/<same_stem>_off_market.csv
"""

import argparse
from pathlib import Path

import pandas as pd

CTF_CONTRACT_ERC1155 = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"


def polymarket_infra_set() -> set[str]:
    """Return the PM set (all addresses considered Polymarket infra), lowercased."""
    pm = {
        # Core / CTF contracts
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
        # System / infra addresses (from your logs)
        "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
        "0xc5d563a36ae78145c45a50134d48a1215220f80a",
        "0x4cc3522b689a6bf1fb4a2444c523e7776db47552",
        "0x3cf3e8d5427aed066a7a5926980600f6c3cf87b3",
        "0xa5ef39c3d3e10d0b270233af41cac69796b12966",
        "0x6356fb47642a028bc09df92023c35a21a0b41885",
        "0xab45c5a4b0c941a2f231c04c3f49182e1a254052",
        # Add any additional Polymarket safes/relayers/adapters here
    }
    return pm


def detect_off_market(df: pd.DataFrame, pm: set[str]) -> pd.DataFrame:
    """
    Apply the strict off-market predicate to a DataFrame that looks like the
    *_contract_transfers_window.csv outputs.
    """
    if df.empty:
        return df

    df2 = df.copy()

    # Normalize address columns to lower case strings, handle NaN gracefully.
    for col in ("contractaddress", "from", "to"):
        if col in df2.columns:
            df2[col] = df2[col].astype(str).str.lower()

    mask_contract = df2.get("contractaddress", "").eq(CTF_CONTRACT_ERC1155.lower())

    from_series = df2.get("from")
    to_series = df2.get("to")
    if from_series is None or to_series is None:
        return df2.iloc[0:0]

    mask_from_not_pm = ~from_series.isin(pm)
    mask_to_not_pm = ~to_series.isin(pm)

    mask = mask_contract & mask_from_not_pm & mask_to_not_pm
    return df2.loc[mask]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Detect strict off-market ERC-1155 transfers for a Polymarket event, "
            "using outputs from fetch_transfers_by_time.py."
        )
    )
    parser.add_argument(
        "slug",
        help="Event slug (e.g. arizona-us-senate-election-winner)",
    )
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    base_dir = repo_root / "on_chain_data" / args.slug
    if not base_dir.exists():
        raise SystemExit(f"Directory not found: {base_dir}")

    filter_dir = base_dir / "filter transactions"
    if not filter_dir.exists():
        raise SystemExit(
            f"Filter-transactions directory not found: {filter_dir}. "
            "Run fetch_transfers_by_time.py first."
        )

    strict_dir = base_dir / "strict_off_market"
    strict_dir.mkdir(parents=True, exist_ok=True)

    pm = polymarket_infra_set()

    # Iterate over all clobId-filtered CSVs
    pattern = "*_filtered_transfers.csv"
    files = sorted(filter_dir.glob(pattern))
    if not files:
        raise SystemExit(
            f"No {pattern} files found under {base_dir}. "
            "Run fetch_transfers_by_time.py first."
        )

    for path in files:
        df = pd.read_csv(path)
        df_off = detect_off_market(df, pm)
        if df_off.empty:
            print(f"{path.name}: 0 strict off-market rows")
            continue

        stem = path.stem  # e.g. 500614_<clobId>_filtered_transfers
        out_path = strict_dir / f"{stem}_off_market.csv"
        df_off.to_csv(out_path, index=False)
        print(
            f"{path.name}: {len(df_off)} strict off-market rows -> {out_path.name}"
        )


if __name__ == "__main__":
    main()

