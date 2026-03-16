# Off-Market Analysis – On-Chain Fetch

Fetch ERC-1155 transfer data for Polymarket events: get event metadata and outcome token IDs from Gamma, then fetch all transactions from Etherscan for each token. Polymarket trades are **not** fetched; add them to `on_chain_data/` externally.

## Setup

```bash
pip install -r requirements.txt
```

Copy `.env.example` to `.env` and set your Etherscan API key (Polygon):

```
ETHERSCAN_API_KEY=your_api_key_here
```

Get an API key from [Polygonscan](https://polygonscan.com/apis).

## Usage

Run the fetch script with an event **slug** (e.g. from the Polymarket event URL):

```bash
python fetch_on_chain/fetch_transfers.py <event_slug>
```

Example:

```bash
python fetch_on_chain/fetch_transfers.py arizona-us-senate-election-winner
```

Output is written under `on_chain_data/<event_slug>/`:

- **event_metadata.json** – Full Gamma event (markets, token IDs).
- **&lt;token_id&gt;_transfers.csv** – One CSV per outcome token with all ERC-1155 transfer logs from Etherscan.

Add your Polymarket trade CSVs (e.g. `500614_trades.csv`) into the same `on_chain_data/<event_slug>/` folder as needed.

## Layout

```
OffMarketAnalysis/
  .env                    # ETHERSCAN_API_KEY
  on_chain_data/          # Per-event data (Etherscan + your Polymarket CSVs)
    <event_slug>/
      event_metadata.json
      <token_id>_transfers.csv
  fetch_on_chain/
    fetch_transfers.py    # Entrypoint
```

## License

Research use only.
