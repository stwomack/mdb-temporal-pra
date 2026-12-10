"""Reset demo state so every ingest starts from chunk 0.

Run from the repo root:
  uv run python -m demo.reset                 full reset (asks for confirmation)
  uv run python -m demo.reset --yes           full reset, no prompt
  uv run python -m demo.reset --only frankenstein.md awesome-temporal.md
                                              reset only these S3 keys, keep the rest of the corpus

Full reset:
  1. Terminates running IngestWorkflow, BackfillWorkflow and DeepResearchAgent executions.
  2. Deletes every object in the MinIO bucket (skipped for real AWS S3 unless --include-real-s3).
  3. Deletes all documents in chunks_staging, knowledge, knowledge_v2 and agent_memory.
     Collections are emptied, not dropped, so the Atlas Vector Search indexes survive.
  4. Points temporal_config back at the default collection (undoes a previous cutover).

Temporal history of closed workflows is not deleted. For a clean Temporal UI, restart the
dev server (it is in-memory by default): make stop && make start.
"""

from __future__ import annotations

import argparse
import asyncio
import sys

from pipeline.clients import mongo_client, s3_client
from pipeline.config import settings
from pipeline.config_store import default_active, get_active, set_active
from pipeline.models import doc_id_for_uri

_WORKFLOW_TYPES = ("IngestWorkflow", "BackfillWorkflow", "DeepResearchAgent")


async def _terminate_running(workflow_ids: set[str] | None) -> int:
    from temporalio.client import Client

    try:
        client = await asyncio.wait_for(
            Client.connect(settings.temporal_address, namespace=settings.temporal_namespace),
            timeout=5,
        )
    except Exception as exc:
        print(f"  temporal: not reachable at {settings.temporal_address} ({type(exc).__name__}); skipped")
        return 0

    terminated = 0
    for wf_type in _WORKFLOW_TYPES:
        query = f"WorkflowType = '{wf_type}' AND ExecutionStatus = 'Running'"
        async for wf in client.list_workflows(query):
            if workflow_ids is not None and wf.id not in workflow_ids:
                continue
            handle = client.get_workflow_handle(wf.id, run_id=wf.run_id)
            try:
                await handle.terminate(reason="demo reset")
                terminated += 1
                print(f"  temporal: terminated {wf_type} {wf.id}")
            except Exception as exc:
                print(f"  temporal: could not terminate {wf.id}: {exc}")
    if terminated == 0:
        print("  temporal: no running ingest/backfill/agent workflows")
    return terminated


def _clear_bucket(keys: list[str] | None, include_real_s3: bool) -> int:
    if not settings.s3_bucket:
        print("  s3: S3_BUCKET not set; skipped")
        return 0
    if not settings.s3_endpoint_url and not include_real_s3:
        print("  s3: S3_ENDPOINT_URL is empty (real AWS S3); skipped. Pass --include-real-s3 to clear it.")
        return 0

    s3 = s3_client()
    if keys is not None:
        targets = keys
    else:
        targets = []
        token = None
        while True:
            kwargs = {"Bucket": settings.s3_bucket}
            if token:
                kwargs["ContinuationToken"] = token
            page = s3.list_objects_v2(**kwargs)
            targets.extend(o["Key"] for o in page.get("Contents", []))
            if not page.get("IsTruncated"):
                break
            token = page.get("NextContinuationToken")

    deleted = 0
    for i in range(0, len(targets), 1000):
        batch = [{"Key": k} for k in targets[i : i + 1000]]
        if batch:
            s3.delete_objects(Bucket=settings.s3_bucket, Delete={"Objects": batch, "Quiet": True})
            deleted += len(batch)
    print(f"  s3: deleted {deleted} object(s) from s3://{settings.s3_bucket}")
    return deleted


def _clear_mongo(doc_ids: list[str] | None) -> None:
    db = mongo_client()[settings.mongodb_db]
    names = [
        settings.chunks_collection,
        settings.knowledge_collection,
        settings.knowledge_v2_collection,
    ]
    if doc_ids is None:
        names.append(settings.memory_collection)

    existing = set(db.list_collection_names())
    for name in names:
        if name not in existing:
            print(f"  mongodb: {settings.mongodb_db}.{name} does not exist; skipped")
            continue
        flt = {} if doc_ids is None else {"doc_id": {"$in": doc_ids}}
        res = db[name].delete_many(flt)
        print(f"  mongodb: {settings.mongodb_db}.{name}: deleted {res.deleted_count} document(s)")

    if doc_ids is None:
        before = get_active()
        default = default_active()
        set_active(default["active_collection"], default["model"], default["dim"], default["active_index"])
        if before.get("active_collection") != default["active_collection"]:
            print(f"  mongodb: active pointer {before.get('active_collection')} -> {default['active_collection']}")
        else:
            print(f"  mongodb: active pointer is {default['active_collection']} ({default['model']})")


def main() -> None:
    parser = argparse.ArgumentParser(description="Reset demo state (MongoDB, MinIO, running Temporal workflows).")
    parser.add_argument("--yes", action="store_true", help="Skip the confirmation prompt.")
    parser.add_argument("--only", nargs="+", metavar="KEY",
                        help="Reset only these S3 keys (for example frankenstein.md). Keeps the rest of the corpus.")
    parser.add_argument("--include-real-s3", action="store_true",
                        help="Allow deleting objects when S3_ENDPOINT_URL is empty (real AWS S3).")
    args = parser.parse_args()

    if args.only:
        uris = [f"s3://{settings.s3_bucket}/{k}" for k in args.only]
        doc_ids = [doc_id_for_uri(u) for u in uris]
        wf_ids = {f"ingest-{d}" for d in doc_ids}
        scope = "these documents: " + ", ".join(uris)
    else:
        doc_ids = None
        wf_ids = None
        scope = "ALL demo data"

    print(f"Reset {scope}")
    print(f"  database:  {settings.mongodb_db}")
    print(f"  bucket:    {settings.s3_bucket} ({settings.s3_endpoint_url or 'AWS S3'})")
    print(f"  temporal:  {settings.temporal_address} / {settings.temporal_namespace}")
    if not args.yes:
        if not sys.stdin.isatty():
            raise SystemExit("refusing to reset without --yes when not attached to a terminal")
        if input("Type 'reset' to continue: ").strip() != "reset":
            raise SystemExit("aborted")

    asyncio.run(_terminate_running(wf_ids))
    _clear_bucket(args.only, args.include_real_s3)
    _clear_mongo(doc_ids)
    print("reset complete: the next upload of any reset document re-chunks and re-embeds from chunk 0")


if __name__ == "__main__":
    main()
