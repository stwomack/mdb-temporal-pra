"""Show what the pipeline wrote to MongoDB Atlas: one database for pipeline state, vectors and config.

Run from the repo root:
  uv run python -m demo.inspect_atlas
  uv run python -m demo.inspect_atlas --sample frankenstein.md
"""

from __future__ import annotations

import argparse
import json

from pipeline.clients import mongo_client
from pipeline.config import settings
from pipeline.config_store import get_active
from pipeline.models import doc_id_for_uri


def _index_status(coll) -> str:
    try:
        rows = list(coll.list_search_indexes())
    except Exception as exc:
        return f"unavailable ({type(exc).__name__})"
    if not rows:
        return "none"
    return ", ".join(f"{r.get('name')}: {r.get('status')} queryable={r.get('queryable')}" for r in rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Inspect the Atlas collections used by the demo.")
    parser.add_argument("--sample", metavar="KEY", help="S3 key to pull a sample chunk from (default: any).")
    args = parser.parse_args()

    db = mongo_client()[settings.mongodb_db]
    existing = set(db.list_collection_names())
    active = get_active()

    print(f"database {settings.mongodb_db}")
    print(f"  active pointer ({settings.config_collection}): {active['active_collection']} "
          f"/ {active['active_index']} / {active['model']} / dim {active['dim']}")
    for name in (settings.chunks_collection, settings.knowledge_collection,
                 settings.knowledge_v2_collection, settings.config_collection, settings.memory_collection):
        if name not in existing:
            print(f"  {name:<16} (missing)")
            continue
        print(f"  {name:<16} {db[name].estimated_document_count():>6} docs")

    know = db[settings.knowledge_collection]
    print(f"\nvector search index on {settings.knowledge_collection}: {_index_status(know)}")
    if settings.knowledge_v2_collection in existing:
        print(f"vector search index on {settings.knowledge_v2_collection}: {_index_status(db[settings.knowledge_v2_collection])}")

    rows = list(know.aggregate([
        {"$group": {"_id": {"uri": "$source_uri", "model": "$model"}, "chunks": {"$sum": 1}}},
        {"$sort": {"chunks": -1}},
        {"$limit": 15},
    ]))
    if rows:
        print(f"\nchunks by source in {settings.knowledge_collection}:")
        for r in rows:
            print(f"  {r['chunks']:>5}  {r['_id'].get('uri')}  ({r['_id'].get('model')})")

    flt = {}
    if args.sample:
        flt = {"doc_id": doc_id_for_uri(f"s3://{settings.s3_bucket}/{args.sample}")}
    doc = know.find_one(flt, sort=[("ordinal", 1)])
    if doc:
        emb = doc.get("embedding") or []
        shown = {
            "chunk_id": doc.get("chunk_id"),
            "source_uri": doc.get("source_uri"),
            "ordinal": doc.get("ordinal"),
            "metadata": doc.get("metadata"),
            "model": doc.get("model"),
            "dim": doc.get("dim"),
            "content_hash": (doc.get("content_hash") or "")[:16] + "...",
            "doc_content_hash": (doc.get("doc_content_hash") or "")[:16] + "...",
            "text": (doc.get("text") or "")[:160].replace("\n", " ") + "...",
            "embedding": [round(x, 4) for x in emb[:5]] + [f"... {len(emb)} floats total"],
        }
        print("\nsample chunk document (text, vector, metadata and hashes in one document):")
        print(json.dumps(shown, indent=2, default=str))


if __name__ == "__main__":
    main()
