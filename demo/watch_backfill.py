"""Watch a blue/green BackfillWorkflow: knowledge_v2 filling up, then its vector index becoming queryable.

Run from the repo root:
  uv run python -m demo.watch_backfill --model voyage-3-large
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time

from pipeline.clients import mongo_client
from pipeline.config import settings


async def main() -> int:
    parser = argparse.ArgumentParser(description="Watch BackfillWorkflow progress and index readiness.")
    parser.add_argument("--model", required=True)
    parser.add_argument("--source", default=settings.knowledge_collection)
    parser.add_argument("--target", default=settings.knowledge_v2_collection)
    parser.add_argument("--timeout", type=float, default=1800.0)
    args = parser.parse_args()

    from temporalio.client import Client

    client = await Client.connect(settings.temporal_address, namespace=settings.temporal_namespace)
    wf_id = f"backfill-{args.target}-{args.model}"
    db = mongo_client()[settings.mongodb_db]
    src, dst = db[args.source], db[args.target]
    total = src.count_documents({})
    print(f"watching {wf_id}: {args.source} ({total} chunks) -> {args.target} with {args.model}")

    t0 = time.time()
    status = "UNKNOWN"
    while time.time() - t0 < args.timeout:
        done = dst.count_documents({"model": args.model})
        try:
            desc = await client.get_workflow_handle(wf_id).describe()
            status = desc.status.name if desc.status else "UNKNOWN"
        except Exception:
            status = "NOT FOUND"
        sys.stdout.write(f"\r  {done:>5}/{total} re-embedded into {args.target} | Temporal: {status} | {time.time() - t0:5.1f}s\033[K")
        sys.stdout.flush()
        if status in ("FAILED", "TERMINATED", "CANCELED", "TIMED_OUT"):
            print(f"\n  backfill ended with status {status}")
            return 1
        if status == "COMPLETED":
            print()
            break
        await asyncio.sleep(1)
    else:
        print("\n  timed out")
        return 2

    print(f"  waiting for the vector search index on {args.target} to become queryable")
    while time.time() - t0 < args.timeout:
        rows = list(dst.list_search_indexes())
        ready = [r for r in rows if r.get("name") == settings.vector_search_index_name and r.get("queryable")]
        state = ", ".join(f"{r.get('name')}={r.get('status')}" for r in rows) or "no index yet"
        sys.stdout.write(f"\r  {state} | {time.time() - t0:5.1f}s\033[K")
        sys.stdout.flush()
        if ready:
            print(f"\n  {args.target} index is queryable; safe to cut over")
            return 0
        await asyncio.sleep(3)
    print("\n  timed out waiting for the index")
    return 2


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        print()
        sys.exit(0)
