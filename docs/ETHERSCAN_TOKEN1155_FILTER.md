# Etherscan API: Filtering ERC-1155 by Token ID

## Official API (token1155tx)

From [Etherscan docs](https://docs.etherscan.io/api-reference/endpoint/token1155tx):

- **Purpose:** "Retrieves a list of ERC-1155 tokens transferred **by a specific address**."
- **Parameters:**
  - `contractaddress` – ERC-1155 contract to filter by (optional).
  - `address` – **The address to query** (wallet/account whose transfers you want).
  - `startblock`, `endblock`, `page`, `offset`, `sort`, etc.

**There is no `tokenid` request parameter** in the documented API. The `tokenID` appears only in the **response** (each row has a `tokenID` field).

So the API is designed as **“transfers involving this address”**, not “transfers for this contract + token ID”.

## What we observed on Polygon (chainid=137)

- We called `token1155tx` with different `tokenid` query parameters (different outcome tokens for the same event).
- **Result:** The same response (same rows, same transaction hashes) was returned for every `tokenid`.
- Conclusion: On Polygon, the Etherscan/Polygonscan backend **does not filter by token ID** for this endpoint (or the parameter is ignored). You get the same transfer set for the contract regardless of `tokenid`.

## Workaround: Fetch once, filter by token ID client-side

Because the API returns the same full transfer set for the contract:

1. **Fetch once** – Call `token1155tx` once per contract (e.g. use a single token ID or the first one; result is the same). Paginate by block range as needed until you have all transfers.
2. **Split by token ID** – In your code, filter the response rows by the `tokenID` (or `tokenid`) column and write one CSV (or dataset) per token ID.

That way you get **per-market (per-token) data** without relying on a non-existent or unsupported server-side token ID filter.

## Alternative: getLogs (event logs)

You can also use **Get Event Logs** (`module=logs`, `action=getLogs`):

- `address` = CTF contract (`0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`).
- `topic0` = TransferSingle event signature:  
  `keccak256("TransferSingle(address,address,address,uint256,uint256)")`  
  → `0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62` (check with a Solidity/EVM keccak256 tool).

In ERC-1155, only `operator`, `from`, and `to` are indexed; **token id and value are in the non-indexed `data`**. So you cannot filter by token ID via topics. You get all TransferSingle logs for the contract and must decode `data` client-side to extract token id and value, then filter by token id.

- **Pros:** Standard, works the same on all chains.  
- **Cons:** You must decode log data and handle TransferBatch separately if you need those; pagination is by block range (e.g. 1000 logs per request).

## Summary

| Method              | Filter by token ID on server? | Practical approach                    |
|---------------------|-------------------------------|----------------------------------------|
| token1155tx         | No (param ignored on Polygon) | Fetch once, filter by `tokenID` in app |
| getLogs + topic0    | No (id is in `data`)          | Fetch all TransferSingle, decode & filter |

**Recommendation:** Use **token1155tx once** for the CTF contract, then **split the result by `tokenid`** in your pipeline to get per-market (per-token) CSVs.
