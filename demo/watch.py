"""Live progress for one document's IngestWorkflow, read from MongoDB and Temporal side by side.

Run from the repo root:
  uv run python -m demo.watch --key frankenstein.md
  uv run python -m demo.watch --key frankenstein.md --stop-at 0.3
  uv run python -m demo.watch --key frankenstein.md --for 20

MongoDB side:  chunks_staging rows for the doc (pending vs embedded), then the knowledge count.
Temporal side: workflow status plus pending embed activities (started, queued, highest attempt).

Exit codes: 0 done or stop condition reached, 1 workflow failed/terminated, 2 timeout.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time

from pipeline.clients import knowledge_collection, mongo_client
from pipeline.config import settings
from pipeline.models import doc_id_for_uri

_STARTED = 2
_SCHEDULED = 1


async def _temporal_client():
    from temporalio.client import Client

    try:
        return await asyncio.wait_for(
            Client.connect(settings.temporal_address, namespace=settings.temporal_namespace), timeout=5
        )
    except Exception:
        return None


async def _describe(client, wf_id: str, since: float) -> dict | None:
    if client is None:
        return None
    try:
        desc = await client.get_workflow_handle(wf_id).describe()
    except Exception:
        return None
    if desc.start_time and desc.start_time.timestamp() < since:
        return None
    pending = list(desc.raw_description.pending_activities)
    return {
        "status": desc.status.name if desc.status else "UNKNOWN",
        "started": sum(1 for p in pending if p.state == _STARTED),
        "queued": sum(1 for p in pending if p.state == _SCHEDULED),
        "max_attempt": max((p.attempt for p in pending), default=0),
    }


def _bar(done: int, total: int, width: int = 30) -> str:
    if total <= 0:
        return "[" + "." * width + "]"
    filled = int(width * done / total)
    return "[" + "#" * filled + "." * (width - filled) + "]"


async def main() -> int:
    parser = argparse.ArgumentParser(description="Watch one document's ingest progress.")
    parser.add_argument("--key", required=True, help="S3 key, for example frankenstein.md")
    parser.add_argument("--stop-at", type=float, help="Exit once this fraction of chunks is embedded (0-1).")
    parser.add_argument("--for", dest="for_seconds", type=float, help="Exit after this many seconds.")
    parser.add_argument("--since", type=float, default=0.0,
                        help="Ignore workflow runs started before this epoch time (filters out old runs).")
    parser.add_argument("--show-start", action="store_true",
                        help="Report how many chunks were already embedded when watching began (use after a restart).")
    parser.add_argument("--timeout", type=float, default=900.0)
    parser.add_argument("--interval", type=float, default=0.5)
    args = parser.parse_args()

    uri = f"s3://{settings.s3_bucket}/{args.key}"
    doc_id = doc_id_for_uri(uri)
    wf_id = f"ingest-{doc_id}"
    staging = mongo_client()[settings.mongodb_db][settings.chunks_collection]
    knowledge = knowledge_collection()
    client = await _temporal_client()

    print(f"watching {uri}")
    print(f"  workflow id: {wf_id}   mongodb: {settings.mongodb_db}.{settings.chunks_collection} -> {settings.knowledge_collection}")
    if client is None:
        print("  (Temporal not reachable; showing MongoDB progress only)")

    t0 = time.time()
    total = 0
    first_embedded = None
    seen_staging = False
    last_embedded = -1
    last_change = t0

    while True:
        now = time.time()
        elapsed = now - t0
        staged_total = staging.count_documents({"doc_id": doc_id})
        embedded = staging.count_documents({"doc_id": doc_id, "status": "embedded"})
        indexed = knowledge.count_documents({"doc_id": doc_id})
        info = await _describe(client, wf_id, args.since - 1)

        if staged_total > 0:
            seen_staging = True
            total = staged_total
            if first_embedded is None:
                first_embedded = embedded
                if args.show_start:
                    print(f"\r  starting point: {embedded}/{total} chunks already embedded and stored in MongoDB\033[K")
        if embedded != last_embedded:
            last_embedded = embedded
            last_change = now
        idle = now - last_change

        if staged_total > 0:
            phase = f"{_bar(embedded, total)} {embedded:>4}/{total} embedded"
        elif seen_staging and indexed > 0:
            phase = f"{_bar(total, total)} {indexed:>4} chunks upserted into {settings.knowledge_collection}"
        else:
            phase = "waiting for the workflow to fetch and stage chunks"

        if info:
            t = f"Temporal: {info['status']}"
            if info["status"] == "RUNNING":
                t += f", activities started {info['started']} queued {info['queued']}"
                if info["max_attempt"] > 1:
                    t += f", RETRYING (attempt {info['max_attempt']})"
        else:
            t = "Temporal: (no run yet)"
        stall = f"  no progress {idle:4.0f}s" if staged_total > 0 and idle >= 3 else ""
        sys.stdout.write(f"\r  {phase} | {t} | {elapsed:5.1f}s{stall}\033[K")
        sys.stdout.flush()

        if info and info["status"] in ("FAILED", "TERMINATED", "CANCELED", "TIMED_OUT"):
            print(f"\n  workflow ended with status {info['status']}")
            return 1
        if info and info["status"] == "COMPLETED":
            result = {}
            try:
                result = await client.get_workflow_handle(wf_id).result()
            except Exception:
                pass
            if isinstance(result, dict) and result.get("status") == "unchanged":
                print("\n  completed without embedding anything: content hash already in MongoDB (status 'unchanged')")
            else:
                print(f"\n  completed: {indexed} chunks searchable in {settings.knowledge_collection} after {elapsed:.1f}s")
            return 0
        if info is None and client is None and seen_staging and staged_total == 0 and indexed > 0:
            print(f"\n  indexed: {indexed} chunks in {settings.knowledge_collection} after {elapsed:.1f}s")
            return 0
        if args.stop_at is not None and total > 0 and embedded >= args.stop_at * total:
            print(f"\n  reached {embedded}/{total} ({embedded * 100 // total}%)")
            return 0
        if args.for_seconds is not None and elapsed >= args.for_seconds:
            print()
            return 0
        if elapsed >= args.timeout:
            print("\n  timed out")
            return 2
        await asyncio.sleep(args.interval)


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except KeyboardInterrupt:
        print()
        sys.exit(0)
