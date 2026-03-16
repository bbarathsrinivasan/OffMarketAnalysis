#!/usr/bin/env python3
"""
Sample up to N ERC-1155 transfers/day for one Polymarket market (CTF contract),
tag them via:
  - strict_off_market: from/to both not in Polymarket infra set (heuristic)
  - operator-based: operator from receipt logs; on-market iff operator is settlement contract

Writes CSVs with ISO timestamps under:
  results/<event_slug>/market_daily_samples/<market_id>/
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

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

PM_INFRA = frozenset(
    {
        "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
        "0x4d97dcd97ec945f40cf65f87097ace5ea0476045",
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


def load_env() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    load_dotenv(repo_root / ".env")
    key = os.environ.get("ETHERSCAN_API_KEY")
    if not key or key == "your_api_key_here":
        raise SystemExit("Missing or placeholder ETHERSCAN_API_KEY in .env")
    return key


def get_event_by_slug(slug: str) -> dict:
    url = f"{GAMMA_EVENT_BY_SLUG}/{slug}"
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
                parsed = json.loads(s)
                return [str(x).strip() for x in parsed if x]
            except json.JSONDecodeError:
                pass
        return [p.strip().strip('"[]') for p in s.split(",") if p.strip()]
    return []


def parse_iso8601_utc(s: str) -> datetime:
    s = s.strip()
    if s.endswith("Z"):
        s = s.replace("Z", "+00:00")
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def unix_iso_z(ts: int) -> str:
    return iso_z(datetime.fromtimestamp(int(ts), tz=timezone.utc))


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
        # Etherscan throttle: Max calls per sec rate limit reached (3/sec)
        msg = str(data.get("result") or data.get("message") or "")
        if "rate limit" in msg.lower() or "max calls" in msg.lower():
            time.sleep(0.5 * (2 ** min(attempt, 4)))
            continue
        raise RuntimeError(f"getblocknobytime error: {data}")
    raise RuntimeError("getblocknobytime error: exceeded retries due to rate limiting")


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


def sample_transfers_for_window(
    api_key: str,
    token_ids: set[str],
    window_start: datetime,
    window_end: datetime,
    start_block: int,
    end_block: int,
    max_rows: int,
    print_each: bool,
) -> pd.DataFrame:
    want_start = int(window_start.timestamp())
    want_end = int(window_end.timestamp())
    out: list[pd.DataFrame] = []
    cur = start_block
    while cur is not None and cur <= end_block and sum(len(x) for x in out) < max_rows:
        df_full, nxt = fetch_token1155_page(api_key, cur, end_block)
        if df_full.empty and nxt is None:
            break
        df = df_full
        df = df.loc[df["tokenid"].astype(str).isin(token_ids)].copy()
        if not df.empty and "timestamp" in df.columns:
            df = df.loc[(df["timestamp"] >= want_start) & (df["timestamp"] <= want_end)].copy()
        if df.empty:
            cur = nxt
            continue
        df["timestamp_iso"] = df["timestamp"].map(lambda x: unix_iso_z(int(x)) if pd.notna(x) else "")
        df["date"] = df["timestamp"].map(
            lambda x: datetime.fromtimestamp(int(x), tz=timezone.utc).date().isoformat() if pd.notna(x) else ""
        )
        remaining = max_rows - sum(len(x) for x in out)
        df = df.head(remaining)
        if print_each:
            for _, r in df.iterrows():
                print(
                    f"FETCHED {r.get('timestamp_iso','')} day={r.get('date','')} "
                    f"tx={r.get('transactionhash','')} tokenid={r.get('tokenid','')} "
                    f"from={str(r.get('from','')).lower()} to={str(r.get('to','')).lower()} value={int(r.get('value',0) or 0)}"
                )
        out.append(df)
        cur = nxt
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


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
    op = topic_to_address(topics[1])
    frm = topic_to_address(topics[2])
    to = topic_to_address(topics[3])
    return [(op, frm, to, tid, val) for tid, val in zip(ids, vals)]


def get_receipt(api_key: str, tx_hash: str) -> dict | None:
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
            return resp.json().get("result")
        except requests.exceptions.RequestException:
            if attempt + 1 >= MAX_RETRIES:
                return None
            time.sleep(RETRY_DELAY * (2**attempt))
    return None


def build_operator_map(api_key: str, tx_hashes: Iterable[str]) -> dict[tuple[str, str, str, str, int], str]:
    m: dict[tuple[str, str, str, str, int], str] = {}
    ctf = CTF_CONTRACT.lower()
    for tx in tqdm(list(tx_hashes), desc="Receipts"):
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


@dataclass(frozen=True)
class MarketInfo:
    market_id: str
    question: str
    start: datetime
    end: datetime
    token_ids: tuple[str, str]


def get_market_info(event: dict, market_id: str) -> MarketInfo:
    for m in event.get("markets") or []:
        if str(m.get("id")) != str(market_id):
            continue
        start_iso = m.get("startDate")
        end_iso = m.get("endDate")
        if not start_iso or not end_iso:
            raise SystemExit(f"Market {market_id} missing startDate/endDate")
        tids = parse_clob_token_ids(m.get("clobTokenIds"))
        if len(tids) < 2:
            raise SystemExit(f"Market {market_id} missing clobTokenIds")
        return MarketInfo(
            market_id=str(market_id),
            question=str(m.get("question") or "").strip(),
            start=parse_iso8601_utc(start_iso),
            end=parse_iso8601_utc(end_iso),
            token_ids=(str(tids[0]), str(tids[1])),
        )
    raise SystemExit(f"Market id not found: {market_id}")


def iter_days(start: datetime, end: datetime) -> Iterable[datetime]:
    d0 = start.date()
    d1 = end.date()
    cur = datetime(d0.year, d0.month, d0.day, tzinfo=timezone.utc)
    last = datetime(d1.year, d1.month, d1.day, tzinfo=timezone.utc)
    while cur <= last:
        yield cur
        cur = cur + timedelta(days=1)


def main() -> None:
    p = argparse.ArgumentParser(description="Daily sampler with strict + operator tagging.")
    p.add_argument("event_slug")
    p.add_argument("--market-id", required=True)
    p.add_argument("--max-per-day", type=int, default=1000)
    p.add_argument("--days-limit", type=int, default=0)
    p.add_argument("--no-operator", action="store_true")
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args()

    api_key = load_env()
    repo_root = Path(__file__).resolve().parent.parent
    event = get_event_by_slug(args.event_slug)
    event_slug = slug_from_event(event)
    market = get_market_info(event, args.market_id)

    log.info("Market %s: %s", market.market_id, market.question)
    log.info("Lifetime: %s → %s", iso_z(market.start), iso_z(market.end))
    log.info("clobTokenIds: %s", list(market.token_ids))

    out_dir = repo_root / "results" / event_slug / "market_daily_samples" / str(market.market_id)
    out_dir.mkdir(parents=True, exist_ok=True)
    log.info("Output directory: %s", out_dir)

    token_ids = set(market.token_ids)
    all_rows: list[pd.DataFrame] = []
    summary: list[dict] = []
    seen = 0

    for day0 in iter_days(market.start, market.end):
        if args.days_limit and seen >= args.days_limit:
            break
        day_start = max(day0, market.start)
        day_end = min(day0 + timedelta(days=1) - timedelta(seconds=1), market.end)
        if day_end < day_start:
            continue
        day_label = day0.date().isoformat()
        log.info("Day %s: %s → %s", day_label, iso_z(day_start), iso_z(day_end))
        sb = get_block_by_timestamp(int(day_start.timestamp()), api_key, "before")
        # avoid hitting getblocknobytime 3/sec throttle
        time.sleep(0.4)
        eb = get_block_by_timestamp(int(day_end.timestamp()), api_key, "after")
        log.info("  blocks: %s..%s", sb, eb)

        df_day = sample_transfers_for_window(
            api_key, token_ids, day_start, day_end, sb, eb, args.max_per_day, print_each=not args.quiet
        )
        if df_day.empty:
            summary.append({"date": day_label, "sampled_transfers": 0, "strict_off_market": 0, "operator_found": 0, "off_market_operator": 0})
            seen += 1
            continue

        df_day["from"] = df_day.get("from", "").astype(str).str.lower()
        df_day["to"] = df_day.get("to", "").astype(str).str.lower()
        df_day["strict_off_market"] = (~df_day["from"].isin(PM_INFRA)) & (~df_day["to"].isin(PM_INFRA))

        if args.no_operator:
            df_day["operator"] = ""
            df_day["operator_found"] = False
            df_day["on_market_operator"] = False
            df_day["off_market_operator"] = False
        else:
            txs = df_day["transactionhash"].dropna().astype(str).str.lower().unique().tolist()
            log.info("  receipts: %d unique txs", len(txs))
            op_map = build_operator_map(api_key, txs)

            def lookup(row: pd.Series) -> str:
                key = (
                    str(row.get("transactionhash", "")).lower(),
                    str(row.get("tokenid", "")),
                    str(row.get("from", "")).lower(),
                    str(row.get("to", "")).lower(),
                    int(row.get("value", 0) or 0),
                )
                return op_map.get(key, "")

            df_day["operator"] = df_day.apply(lookup, axis=1)
            df_day["operator_found"] = df_day["operator"].astype(str).str.len() > 0
            df_day["on_market_operator"] = df_day["operator"].astype(str).str.lower().isin(SETTLEMENT_OPERATORS)
            df_day["off_market_operator"] = df_day["operator_found"] & (~df_day["on_market_operator"])

            off_ops = df_day.loc[df_day["off_market_operator"]]
            for _, r in off_ops.iterrows():
                print(
                    f"OFF-MARKET(OPERATOR) {r.get('timestamp_iso','')} tx={r.get('transactionhash','')} "
                    f"tokenid={r.get('tokenid','')} from={r.get('from','')} to={r.get('to','')} value={int(r.get('value',0) or 0)} "
                    f"operator={r.get('operator','')}"
                )

        df_day.to_csv(out_dir / f"{day_label}_sample.csv", index=False)
        all_rows.append(df_day)
        summary.append(
            {
                "date": day_label,
                "sampled_transfers": int(len(df_day)),
                "strict_off_market": int(df_day["strict_off_market"].sum()),
                "operator_found": int(df_day["operator_found"].sum()) if "operator_found" in df_day.columns else 0,
                "off_market_operator": int(df_day["off_market_operator"].sum()) if "off_market_operator" in df_day.columns else 0,
            }
        )
        seen += 1

    df_all = pd.concat(all_rows, ignore_index=True) if all_rows else pd.DataFrame()
    df_all.to_csv(out_dir / "combined_samples.csv", index=False)
    pd.DataFrame(summary).to_csv(out_dir / "summary_by_day.csv", index=False)
    log.info("Done. combined_samples.csv rows=%d", len(df_all))


if __name__ == "__main__":
    main()

