#!/usr/bin/env python3
"""
Fetch off-market candidate transfers for multiple Polymarket events.

Flow:
1) Fetch Gamma metadata for configured slugs
2) Union all clobTokenIds across those events
3) Build one global block range from all market start/end dates
4) Fetch CTF ERC-1155 transfers (token1155tx), filter by union token IDs
5) Label strict off-market by endpoint infra heuristic
6) (Optional) decode operator from receipts for operator-based labels
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
from dotenv import load_dotenv
from tqdm import tqdm

logging.basicConfig(level=logging.INFO, format="[%(asctime)s] %(levelname)s: %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger(__name__)

GAMMA_BASE = "https://gamma-api.polymarket.com"
GAMMA_EVENT_BY_SLUG = f"{GAMMA_BASE}/events/slug"
ETHERSCAN_BASE = "https://api.etherscan.io/v2/api"
POLYGON_CHAIN_ID = 137
CTF_CONTRACT = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"

TRANSFER_SINGLE_TOPIC = "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62"
TRANSFER_BATCH_TOPIC = "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb"

SETTLEMENT_OPERATORS = frozenset(
    {
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
        "0xc5d563a36ae78145c45a50134d48a1215220f80a",
        "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
    }
)

# CTF contract intentionally excluded from infra heuristic set.
PM_INFRA = frozenset(
    {
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
        "0xd91e80cf2e7be2e162c6513ced06f1dd0da35296",
        "0xc5d563a36ae78145c45a50134d48a1215220f80a",
        "0x4cc3522b689a6bf1fb4a2444c523e7776db47552",
        "0x3cf3e8d5427aed066a7a5926980600f6c3cf87b3",
        "0xa5ef39c3d3e10d0b270233af41cac69796b12966",
        "0x6356fb47642a028bc09df92023c35a21a0b41885",
        "0xab45c5a4b0c941a2f231c04c3f49182e1a254052",
    }
)

PAGE_OFFSET = 10_000
RATE_LIMIT_DELAY = 0.2
RECEIPT_DELAY = 0.12
MAX_RETRIES = 3
RETRY_DELAY = 1.0
REQUEST_TIMEOUT = 60

DEFAULT_SLUGS = [
    "arizona-us-senate-election-winner",
    "florida-us-senate-election-winner",
    "hawaii-us-senate-election-winner",
    "maryland-us-senate-election-winner",
    "michigan-us-senate-election-winner",
    "minnesota-us-senate-election-winner",
    "montana-us-senate-election-winner",
    "nebraska-us-senate-election-winner",
    "nevada-us-senate-election-winner",
    "new-jersey-us-senate-election-winner",
    "ohio-us-senate-election-winner",
    "pennsylvania-us-senate-election-winner",
    "texas-us-senate-election-winner",
    "wisconsin-us-senate-election-winner",
]


def load_env() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def parse_iso8601_utc(s: str) -> datetime:
    s = str(s).strip().replace(" ", "T")
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    # Normalize timezone like +0000 -> +00:00
    s = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", s)
    # Normalize fractional seconds to max 6 digits for fromisoformat compatibility.
    m = re.match(r"^(.*T\d{2}:\d{2}:\d{2})(\.(\d+))?([+-]\d{2}:\d{2})?$", s)
    if m:
        base = m.group(1)
        frac = m.group(3) or ""
        tz = m.group(4) or ""
        if frac:
            frac = (frac + "000000")[:6]
            s = f"{base}.{frac}{tz}"
        else:
            s = f"{base}{tz}"
    try:
        dt = datetime.fromisoformat(s)
    except ValueError as e:
        raise ValueError(f"Invalid ISO datetime string from Gamma: {s!r}") from e
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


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


def get_event_by_slug(slug: str) -> dict:
    url = f"{GAMMA_EVENT_BY_SLUG}/{slug}"
    try:
        r = requests.get(url, timeout=20)
        if r.status_code == 404:
            r2 = requests.get(f"{GAMMA_BASE}/events", params={"slug": slug}, timeout=20)
            if r2.ok:
                data = r2.json()
                if isinstance(data, list) and data:
                    return data[0]
            raise SystemExit(f"Event not found for slug: {slug!r}")
        r.raise_for_status()
        return r.json()
    except requests.exceptions.RequestException as e:
        raise SystemExit(f"Gamma request failed for {slug}: {e}") from e


def get_block_by_timestamp(ts_unix: int, api_key: str, closest: str) -> int:
    params = {
        "chainid": POLYGON_CHAIN_ID,
        "module": "block",
        "action": "getblocknobytime",
        "timestamp": int(ts_unix),
        "closest": closest,
        "apikey": api_key,
    }
    for attempt in range(MAX_RETRIES + 3):
        resp = requests.get(ETHERSCAN_BASE, params=params, timeout=20)
        resp.raise_for_status()
        data = resp.json()
        if data.get("status") == "1":
            return int(data["result"])
        msg = str(data.get("result") or data.get("message") or "")
        if "rate limit" in msg.lower() or "max calls" in msg.lower():
            time.sleep(0.5 * (2 ** min(attempt, 4)))
            continue
        raise RuntimeError(f"getblocknobytime error: {data}")
    raise RuntimeError("getblocknobytime error: exceeded retries")


def normalize_token1155_df(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df.columns = df.columns.str.lower()
    mapping = {"txhash": "transactionhash", "hash": "transactionhash", "blockno": "blocknumber", "tokenid": "tokenid"}
    for old, new in mapping.items():
        if old in df.columns and new not in df.columns:
            df = df.rename(columns={old: new})
    if "transactionhash" not in df.columns:
        raise ValueError(f"transactionHash missing (keys={list(df.columns)})")
    df["transactionhash"] = df["transactionhash"].astype(str).str.lower()
    df["tokenid"] = df.get("tokenid", "").astype(str)
    for col in ("blocknumber", "timestamp", "value", "tokenvalue"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "value" not in df.columns and "tokenvalue" in df.columns:
        df["value"] = df["tokenvalue"]
    return df


def fetch_token1155_page(api_key: str, start_block: int, end_block: int) -> tuple[pd.DataFrame, int | None]:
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
                raise RuntimeError(f"token1155tx error: {data}")
            result = data.get("result", [])
            if not result:
                return pd.DataFrame(), None
            df = normalize_token1155_df(pd.DataFrame(result))
            if len(result) < PAGE_OFFSET:
                return df, None
            max_block = int(pd.to_numeric(df.get("blocknumber"), errors="coerce").max())
            nxt = max_block + 1
            if nxt > end_block:
                nxt = None
            time.sleep(RATE_LIMIT_DELAY)
            return df, nxt
        except (requests.exceptions.RequestException, RuntimeError):
            if attempt + 1 >= MAX_RETRIES:
                raise
            time.sleep(RETRY_DELAY * (2**attempt))
    return pd.DataFrame(), None


def fetch_filtered_transfers(
    api_key: str,
    start_block: int,
    end_block: int,
    token_ids: set[str],
    max_transfers: int | None,
) -> pd.DataFrame:
    rows: list[pd.DataFrame] = []
    cur = start_block
    while cur is not None and cur <= end_block:
        if max_transfers is not None and sum(len(x) for x in rows) >= max_transfers:
            break
        df_full, nxt = fetch_token1155_page(api_key, cur, end_block)
        if df_full.empty and nxt is None:
            break
        df = df_full.loc[df_full["tokenid"].astype(str).isin(token_ids)].copy()
        if not df.empty:
            rows.append(df)
            total = sum(len(x) for x in rows)
            log.info("Filtered batch: +%d rows (total %d)", len(df), total)
            if max_transfers is not None and total >= max_transfers:
                break
        cur = nxt
    if not rows:
        return pd.DataFrame()
    out = pd.concat(rows, ignore_index=True)
    if max_transfers is not None:
        out = out.head(max_transfers)
    return out


def iter_days(start: datetime, end: datetime) -> list[datetime]:
    d0 = start.astimezone(timezone.utc).date()
    d1 = end.astimezone(timezone.utc).date()
    cur = datetime(d0.year, d0.month, d0.day, tzinfo=timezone.utc)
    last = datetime(d1.year, d1.month, d1.day, tzinfo=timezone.utc)
    out: list[datetime] = []
    while cur <= last:
        out.append(cur)
        cur = cur + timedelta(days=1)
    return out


def fetch_filtered_transfers_for_day(
    api_key: str,
    start_block: int,
    end_block: int,
    token_ids: set[str],
    day_start_ts: int,
    day_end_ts: int,
    max_per_day: int,
) -> pd.DataFrame:
    rows: list[pd.DataFrame] = []
    cur = start_block
    while cur is not None and cur <= end_block and sum(len(x) for x in rows) < max_per_day:
        df_full, nxt = fetch_token1155_page(api_key, cur, end_block)
        if df_full.empty and nxt is None:
            break
        df = df_full.loc[df_full["tokenid"].astype(str).isin(token_ids)].copy()
        if not df.empty and "timestamp" in df.columns:
            df = df.loc[(df["timestamp"] >= day_start_ts) & (df["timestamp"] <= day_end_ts)].copy()
        if not df.empty:
            remaining = max_per_day - sum(len(x) for x in rows)
            df = df.head(remaining)
            rows.append(df)
        cur = nxt
    if not rows:
        return pd.DataFrame()
    return pd.concat(rows, ignore_index=True)


def topic_to_address(topic: str) -> str:
    if not topic or len(topic) < 66:
        return "0x0000000000000000000000000000000000000000"
    return "0x" + topic[-40:].lower()


def decode_single(log_entry: dict) -> list[tuple[str, str, str, str, int]]:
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
    return [(topic_to_address(topics[1]), topic_to_address(topics[2]), topic_to_address(topics[3]), token_id, value)]


def decode_batch(log_entry: dict) -> list[tuple[str, str, str, str, int]]:
    topics = log_entry.get("topics") or []
    if len(topics) < 4:
        return []
    data_hex = (log_entry.get("data") or "").strip()
    if data_hex.startswith("0x"):
        data_hex = data_hex[2:]
    if len(data_hex) < 128:
        return []
    off_ids = int(data_hex[0:64], 16)
    off_vals = int(data_hex[64:128], 16)
    n_ids = int(data_hex[off_ids * 2 : off_ids * 2 + 64], 16)
    n_vals = int(data_hex[off_vals * 2 : off_vals * 2 + 64], 16)
    ids: list[str] = []
    pos = off_ids * 2 + 64
    for _ in range(n_ids):
        ids.append(str(int(data_hex[pos : pos + 64], 16)))
        pos += 64
    vals: list[int] = []
    pos = off_vals * 2 + 64
    for _ in range(n_vals):
        vals.append(int(data_hex[pos : pos + 64], 16))
        pos += 64
    op = topic_to_address(topics[1]); frm = topic_to_address(topics[2]); to = topic_to_address(topics[3])
    return [(op, frm, to, tid, val) for tid, val in zip(ids, vals)]


def get_receipt(api_key: str, tx_hash: str) -> dict | None:
    params = {"chainid": POLYGON_CHAIN_ID, "module": "proxy", "action": "eth_getTransactionReceipt", "txhash": tx_hash, "apikey": api_key}
    for attempt in range(MAX_RETRIES):
        try:
            resp = requests.get(ETHERSCAN_BASE, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            return resp.json().get("result")
        except requests.exceptions.RequestException:
            if attempt + 1 >= MAX_RETRIES:
                return None
            time.sleep(RETRY_DELAY * (2**attempt))
    return None


def build_operator_map(api_key: str, tx_hashes: list[str]) -> dict[tuple[str, str, str, str, int], str]:
    m: dict[tuple[str, str, str, str, int], str] = {}
    ctf = CTF_CONTRACT.lower()
    for tx in tqdm(tx_hashes, desc="Receipts"):
        r = get_receipt(api_key, tx)
        time.sleep(RECEIPT_DELAY)
        if not r:
            continue
        for le in r.get("logs") or []:
            if str(le.get("address") or "").lower() != ctf:
                continue
            topics = le.get("topics") or []
            if not topics:
                continue
            t0 = str(topics[0]).lower()
            decoded = decode_single(le) if t0 == TRANSFER_SINGLE_TOPIC else decode_batch(le) if t0 == TRANSFER_BATCH_TOPIC else []
            for op, frm, to, token_id, value in decoded:
                m[(tx.lower(), token_id, frm, to, int(value))] = op
    return m


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-event off-market transfer finder by union of clobTokenIds.")
    parser.add_argument("--slugs-file", default="", help="Optional text file with one slug per line. Defaults to built-in senate list.")
    parser.add_argument("--max-per-day", type=int, default=1000, help="Max filtered transfers per UTC day (default 1000).")
    parser.add_argument("--days-limit", type=int, default=0, help="Optional: process only first N days (0 = all).")
    parser.add_argument("--with-operator", action="store_true", help="Decode operator from receipts and add operator-based labels.")
    parser.add_argument("--output-dir", default="", help="Optional output directory.")
    args = parser.parse_args()

    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent

    slugs = DEFAULT_SLUGS
    if args.slugs_file:
        p = Path(args.slugs_file)
        slugs = [x.strip() for x in p.read_text().splitlines() if x.strip()]
    log.info("Processing %d event slugs", len(slugs))

    events = []
    token_ids: set[str] = set()
    starts: list[datetime] = []
    ends: list[datetime] = []
    event_rows = []

    for slug in slugs:
        event = get_event_by_slug(slug)
        events.append(event)
        markets = event.get("markets") or []
        local_tids: set[str] = set()
        for m in markets:
            tids = parse_clob_token_ids(m.get("clobTokenIds"))
            local_tids.update(tids)
            if m.get("startDate"):
                starts.append(parse_iso8601_utc(m["startDate"]))
            if m.get("endDate"):
                ends.append(parse_iso8601_utc(m["endDate"]))
        token_ids.update(local_tids)
        event_rows.append({"slug": slug, "event_id": event.get("id"), "markets": len(markets), "clob_ids": len(local_tids)})
        log.info("%s: markets=%d clob_ids=%d", slug, len(markets), len(local_tids))

    if not token_ids:
        raise SystemExit("No clobTokenIds found across events.")
    if not starts or not ends:
        raise SystemExit("No market start/end dates found across events.")

    global_start = min(starts)
    global_end = max(ends)
    log.info("Union clob IDs: %d", len(token_ids))
    log.info("Global time window: %s -> %s", global_start.isoformat(), global_end.isoformat())

    start_block = get_block_by_timestamp(int(global_start.timestamp()), api_key, "before")
    time.sleep(0.4)
    end_block = get_block_by_timestamp(int(global_end.timestamp()), api_key, "after")
    log.info("Global block window: %d..%d", start_block, end_block)

    # Daily sampling with per-day cap
    daily_dir_name = "daily_samples"
    daily_frames: list[tuple[str, pd.DataFrame]] = []
    day_rows: list[dict] = []
    days = iter_days(global_start, global_end)
    if args.days_limit and args.days_limit > 0:
        days = days[: args.days_limit]
    log.info("Sampling %d day(s) with max_per_day=%d", len(days), args.max_per_day)
    for day0 in days:
        day_start = max(day0, global_start)
        day_end = min(day0 + timedelta(days=1) - timedelta(seconds=1), global_end)
        if day_end < day_start:
            continue
        day_label = day0.date().isoformat()
        sb = get_block_by_timestamp(int(day_start.timestamp()), api_key, "before")
        time.sleep(0.4)
        eb = get_block_by_timestamp(int(day_end.timestamp()), api_key, "after")
        df_day = fetch_filtered_transfers_for_day(
            api_key=api_key,
            start_block=sb,
            end_block=eb,
            token_ids=token_ids,
            day_start_ts=int(day_start.timestamp()),
            day_end_ts=int(day_end.timestamp()),
            max_per_day=args.max_per_day,
        )
        n = len(df_day)
        log.info("Day %s -> %d filtered rows (blocks %d..%d)", day_label, n, sb, eb)
        if n == 0:
            day_rows.append({"date": day_label, "rows": 0, "start_block": sb, "end_block": eb})
            continue
        daily_frames.append((day_label, df_day))
        day_rows.append({"date": day_label, "rows": int(n), "start_block": sb, "end_block": eb})

    if not daily_frames:
        raise SystemExit("No filtered transfers found in sampled daily windows.")
    df = pd.concat([x[1] for x in daily_frames], ignore_index=True)

    # Human-readable timestamps
    if "timestamp" in df.columns:
        df["timestamp_iso"] = df["timestamp"].map(
            lambda x: datetime.fromtimestamp(int(x), tz=timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
            if pd.notna(x) else ""
        )
        df["date"] = df["timestamp"].map(
            lambda x: datetime.fromtimestamp(int(x), tz=timezone.utc).date().isoformat() if pd.notna(x) else ""
        )

    # Strict heuristic
    df["from"] = df.get("from", "").astype(str).str.lower()
    df["to"] = df.get("to", "").astype(str).str.lower()
    df["strict_off_market"] = (~df["from"].isin(PM_INFRA)) & (~df["to"].isin(PM_INFRA))

    # Optional operator-based
    if args.with_operator:
        txs = df["transactionhash"].dropna().astype(str).str.lower().unique().tolist()
        log.info("Decoding operators for %d unique txs...", len(txs))
        op_map = build_operator_map(api_key, txs)

        def lookup_operator(row: pd.Series) -> str:
            key = (
                str(row.get("transactionhash", "")).lower(),
                str(row.get("tokenid", "")),
                str(row.get("from", "")).lower(),
                str(row.get("to", "")).lower(),
                int(row.get("value", 0) or 0),
            )
            return op_map.get(key, "")

        df["operator"] = df.apply(lookup_operator, axis=1)
        df["operator_found"] = df["operator"].astype(str).str.len() > 0
        df["on_market_operator"] = df["operator"].astype(str).str.lower().isin(SETTLEMENT_OPERATORS)
        df["off_market_operator"] = df["operator_found"] & (~df["on_market_operator"])
    else:
        df["operator"] = ""
        df["operator_found"] = False
        df["on_market_operator"] = False
        df["off_market_operator"] = False

    safe_name = "multi_senate_union"
    out_dir = Path(args.output_dir) if args.output_dir else (repo_root / "results" / safe_name)
    out_dir.mkdir(parents=True, exist_ok=True)
    daily_dir = out_dir / daily_dir_name
    daily_dir.mkdir(parents=True, exist_ok=True)

    # Write metadata / ids
    pd.DataFrame(event_rows).to_csv(out_dir / "events_summary.csv", index=False)
    pd.DataFrame({"tokenid": sorted(token_ids)}).to_csv(out_dir / "union_clob_ids.csv", index=False)
    with open(out_dir / "run_params.json", "w") as f:
        json.dump(
            {
                "slugs": slugs,
                "ctf_contract": CTF_CONTRACT,
                "global_start_iso": global_start.isoformat(),
                "global_end_iso": global_end.isoformat(),
                "start_block": start_block,
                "end_block": end_block,
                "union_clob_ids": len(token_ids),
                "filtered_transfers": int(len(df)),
                "max_per_day": int(args.max_per_day),
                "days_processed": len(day_rows),
                "days_limit": int(args.days_limit),
                "with_operator": args.with_operator,
            },
            f,
            indent=2,
        )
    pd.DataFrame(day_rows).to_csv(out_dir / "daily_summary.csv", index=False)
    # persist raw per-day filtered transfers (before labels) for inspection
    for day_label, day_df in daily_frames:
        day_df.to_csv(daily_dir / f"{day_label}_filtered.csv", index=False)

    # Write transfer outputs
    all_path = out_dir / "all_filtered_transfers.csv"
    strict_off_path = out_dir / "strict_off_market_only.csv"
    op_off_path = out_dir / "operator_off_market_only.csv"

    df.to_csv(all_path, index=False)
    df.loc[df["strict_off_market"]].to_csv(strict_off_path, index=False)
    df.loc[df["off_market_operator"]].to_csv(op_off_path, index=False)

    log.info("Wrote %s (%d rows)", all_path, len(df))
    log.info("Wrote %s (%d rows)", strict_off_path, int(df["strict_off_market"].sum()))
    log.info("Wrote %s (%d rows)", op_off_path, int(df["off_market_operator"].sum()))


if __name__ == "__main__":
    main()

