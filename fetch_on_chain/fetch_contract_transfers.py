#!/usr/bin/env python3
"""
Fetch ALL ERC-1155 transfer rows for a given contract address (Polygon/Etherscan v2).

This script does NOT use Gamma, event slugs, or token IDs. You provide a contract
address and it writes a single CSV with all ERC-1155 transfer rows returned by
Etherscan's `account=token1155tx` stream, paginated by block range.

Usage:
  python fetch_on_chain/fetch_contract_transfers.py <contract_address>
  python fetch_on_chain/fetch_contract_transfers.py 0x4D97DCd97eC945f40cF65F87097ACe5EA0476045 --max-transfers 50000

Outputs:
  on_chain_data/contract_<contract_address>/contract_transfers.csv
  on_chain_data/contract_<contract_address>/run_params.json
"""

import argparse
import json
import logging
from pathlib import Path

from fetch_transfers import (
    ETHERSCAN_BASE,
    POLYGON_CHAIN_ID,
    CTF_CONTRACT,
    load_env,
    fetch_erc1155_transfers_contract,
)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


def _norm_addr(addr: str) -> str:
    addr = (addr or "").strip()
    if not addr.startswith("0x") or len(addr) != 42:
        raise SystemExit(f"Invalid contract address: {addr!r}")
    return addr


def main():
    parser = argparse.ArgumentParser(
        description="Fetch ERC-1155 transfer rows for a contract address (Etherscan v2 token1155tx)."
    )
    parser.add_argument(
        "contract_address",
        help="ERC-1155 contract address (0x...)",
    )
    parser.add_argument("--chainid", type=int, default=POLYGON_CHAIN_ID)
    parser.add_argument("--start-block", type=int, default=0)
    parser.add_argument("--end-block", type=int, default=99999999)
    parser.add_argument(
        "--max-transfers",
        type=int,
        default=50000,
        metavar="N",
        help="Max total transfers to fetch (default: 50000, use 0 for no limit).",
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        default=None,
        help="Override output directory (default: on_chain_data/contract_<address>/)",
    )
    args = parser.parse_args()

    contract = _norm_addr(args.contract_address).lower()
    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent
    out_dir = Path(args.output_dir) if args.output_dir else repo_root / "on_chain_data" / f"contract_{contract}"
    out_dir.mkdir(parents=True, exist_ok=True)

    max_transfers = args.max_transfers if args.max_transfers else None
    log.info("Fetching contract transfers for %s (chainid=%s)", contract, args.chainid)
    log.info("Output directory: %s", out_dir)

    # Persist run params for reproducibility
    with open(out_dir / "run_params.json", "w") as f:
        json.dump(
            {
                "contract_address": contract,
                "chainid": args.chainid,
                "start_block": args.start_block,
                "end_block": args.end_block,
                "max_transfers": max_transfers,
                "endpoint": ETHERSCAN_BASE,
                "note": "Uses Etherscan v2 account=token1155tx; paginates by block range.",
                "default_ctf_contract": CTF_CONTRACT,
            },
            f,
            indent=2,
        )

    df = fetch_erc1155_transfers_contract(
        api_key=api_key,
        contract_address=contract,
        chain_id=args.chainid,
        start_block=args.start_block,
        end_block=args.end_block,
        max_transfers=max_transfers,
        # tokenid param is required by the endpoint, but not relied upon on Polygon
        token_id_param="0",
    )

    csv_path = out_dir / "contract_transfers.csv"
    df.to_csv(csv_path, index=False)
    log.info("Wrote %d rows to %s", len(df), csv_path)


if __name__ == "__main__":
    main()

