#!/usr/bin/env python3
"""
Silent Pay Indexer stats analyzer

Fetches data from a running silent-pay-indexer instance and computes
basic stats per block and an overall summary.

Endpoint contract (from the indexer):
- GET {base_url}/transactions/height/{height}?filterSpent=<bool>
  -> { "transactions": [
         {
           "id": string,
           "blockHeight": number,
           "blockHash": string,
           "scanTweak": hex string,
           "outputs": [ { "transactionId": string, "vout": number, "pubKey": hex, "value": number, "isSpent": bool } ]
         }, ...
       ] }

Usage (examples):
  python indexer_stats.py --base http://localhost:3000 --start 200000 --end 200010
  python indexer_stats.py --base http://localhost:80    --start 850000 --end 850003 --filter-spent

Notes:
- The indexer must be running and synced for the requested blocks.
- If you see empty results, ensure providerType and network are configured correctly in the indexer config.
"""
import asyncio
import aiohttp
import argparse
import statistics
from typing import Dict, Any, List


async def fetch_block(session: aiohttp.ClientSession, base: str, height: int, filter_spent: bool) -> Dict[str, Any]:
    url = f"{base.rstrip('/')}/transactions/height/{height}?filterSpent={'true' if filter_spent else 'false'}"
    async with session.get(url, timeout=120) as resp:
        if resp.status != 200:
            text = await resp.text()
            raise RuntimeError(f"HTTP {resp.status} for height {height}: {text}")
        return await resp.json()


def block_stats(height: int, payload: Dict[str, Any]) -> Dict[str, Any]:
    txs = payload.get("transactions", []) or []
    tx_count = len(txs)
    outputs = sum(len(tx.get("outputs", []) or []) for tx in txs)
    total_sats = sum(int(out.get("value", 0) or 0) for tx in txs for out in (tx.get("outputs") or []))
    unique_scan_tweaks = len({(tx.get("scanTweak") or tx.get("scantweak")) for tx in txs if (tx.get("scanTweak") or tx.get("scantweak"))})

    spent = 0
    unspent = 0
    for tx in txs:
        for out in (tx.get("outputs") or []):
            if out.get("isSpent"):
                spent += 1
            else:
                unspent += 1

    return {
        "height": height,
        "transactions": tx_count,
        "outputs": outputs,
        "unique_scan_tweaks": unique_scan_tweaks,
        "sats": total_sats,
        "spent_outputs": spent,
        "unspent_outputs": unspent,
    }


async def analyze(base: str, start: int, end: int, concurrency: int, filter_spent: bool) -> Dict[str, Any]:
    heights = list(range(start, end + 1))
    sem = asyncio.Semaphore(concurrency)

    results: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []

    async def worker(h: int, session: aiohttp.ClientSession):
        async with sem:
            try:
                data = await fetch_block(session, base, h, filter_spent)
                results.append(block_stats(h, data))
            except Exception as e:
                errors.append({"height": h, "error": str(e)})

    async with aiohttp.ClientSession() as session:
        await asyncio.gather(*(worker(h, session) for h in heights))

    results.sort(key=lambda r: r["height"])  # keep deterministic order

    # Overall summary
    tx_counts = [r["transactions"] for r in results]
    out_counts = [r["outputs"] for r in results]

    summary = {
        "blocks_total": len(heights),
        "blocks_ok": len(results),
        "blocks_failed": len(errors),
        "transactions_total": sum(tx_counts) if results else 0,
        "outputs_total": sum(out_counts) if results else 0,
        "unique_scan_tweaks_total": sum(r["unique_scan_tweaks"] for r in results) if results else 0,
        "sats_total": sum(r["sats"] for r in results) if results else 0,
        "spent_outputs_total": sum(r["spent_outputs"] for r in results) if results else 0,
        "unspent_outputs_total": sum(r["unspent_outputs"] for r in results) if results else 0,
        "tx_per_block_avg": (statistics.mean(tx_counts) if tx_counts else 0),
        "tx_per_block_p95": (statistics.quantiles(tx_counts, n=20)[18] if len(tx_counts) >= 20 else max(tx_counts) if tx_counts else 0),
        "outs_per_block_avg": (statistics.mean(out_counts) if out_counts else 0),
        "outs_per_block_p95": (statistics.quantiles(out_counts, n=20)[18] if len(out_counts) >= 20 else max(out_counts) if out_counts else 0),
    }

    return {"summary": summary, "per_block": results, "errors": errors}


def main():
    parser = argparse.ArgumentParser(description="Silent Pay Indexer stats analyzer")
    parser.add_argument("--base", required=True, help="Base URL to the indexer (e.g., http://localhost:3000)")
    parser.add_argument("--start", type=int, required=True, help="Start block height (inclusive)")
    parser.add_argument("--end", type=int, required=True, help="End block height (inclusive)")
    parser.add_argument("--concurrency", type=int, default=8, help="Max concurrent HTTP requests")
    parser.add_argument("--filter-spent", action="store_true", help="Pass filterSpent=true to the indexer")
    args = parser.parse_args()

    result = asyncio.run(analyze(args.base, args.start, args.end, args.concurrency, args.filter_spent))

    # Pretty print JSON
    import json
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
