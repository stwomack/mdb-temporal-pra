# Demo: Temporal durable execution + MongoDB Atlas for agents

A guided, repeatable demo of this repo. `./demo/run-demo.sh` resets all data, then walks through
six acts, printing what to say (`SAY:`) and what to click (`SHOW:`) at each step and pausing for
Enter between steps.

## Why the reset matters

`fetch_and_stage_chunks` computes a SHA-256 hash of the uploaded file and checks `knowledge` for
that `doc_id` + hash. If it is there, the workflow returns `unchanged` and embeds nothing. That is
why a second run looks instant. The reset removes those rows (and the staged chunks, the MinIO
objects, and any running workflows) so every upload re-chunks and re-embeds from chunk 0.

The reset empties collections with `delete_many`; it does not drop them. Dropping `knowledge`
would also drop its Atlas Vector Search index, and the agent would fail until the index rebuilt.

| What                                   | Full reset (default)                 | `--keep-corpus`               |
| -------------------------------------- | ------------------------------------ | ----------------------------- |
| Running Ingest/Backfill/Agent workflows | terminated                           | only the demo docs' ingests   |
| MinIO bucket objects                   | all deleted                          | only the demo docs            |
| `chunks_staging`, `knowledge`, `knowledge_v2` | all documents deleted        | only the demo docs' chunks    |
| `agent_memory`                         | emptied (the repo does not write it yet) | untouched                 |
| `temporal_config` active pointer       | back to `knowledge` (undoes a cutover) | untouched                   |
| Atlas Vector Search indexes            | kept                                 | kept                          |
| Temporal history of closed workflows   | kept (use `--fresh` to clear)        | kept                          |

Use `--keep-corpus` if you ran `make seed-docs` beforehand and want the agent to keep the full
Temporal documentation corpus. Real AWS S3 buckets are never cleared unless you pass
`--include-real-s3` to `demo.reset`.

## Files

| File                     | Purpose                                                                 |
| ------------------------ | ----------------------------------------------------------------------- |
| `demo/run-demo.sh`       | The guided demo (`make demo`)                                           |
| `demo/reset.py`          | Reset (`make demo-reset`, or `ONLY="frankenstein.md"` for one doc)      |
| `demo/watch.py`          | Live progress bar: MongoDB chunk status + Temporal status/attempts      |
| `demo/inspect_atlas.py`  | Collection counts, index status, one sample chunk document              |
| `demo/agent_run.py`      | Ask the agent from the terminal and stream its steps                    |
| `demo/watch_backfill.py` | Progress of the blue/green backfill, then index readiness               |

## Prep (tonight)

1. `.env` filled in: `MONGODB_URI`, `VOYAGE_API_KEY`, `OPENAI_API_KEY`. The code reads
   `AGENT_MODEL` (default `gpt-4.1`), not `ANSWER_MODEL` from `.env.example`. The agent's web
   search tool needs a web-search-capable model.
2. `make setup`, then `make start`, then `make index` once.
3. Do one full dry run: `./demo/run-demo.sh --fresh`. Note how long Frankenstein takes end to
   end on your Voyage key. If your key is rate limited, the embeds will show retries (attempt 2,
   3...) on their own; that is real behavior but it slows the demo. Adjust `KILL_AT` if the kill
   lands too late or too early.
4. Check the agent answers well: `uv run python -m demo.agent_run "<your question>"`.

## Day of

About 10 minutes before:

```bash
./demo/run-demo.sh --fresh
```

`--fresh` runs `make stop && make start`. The Temporal dev server is in-memory by default, so this
gives an empty Temporal UI. It only clears Temporal if `make start` started it; if you started
`temporal server start-dev` yourself, stop it yourself first.

Then stop at the first pause (Act 1). The reset has already run. When the meeting starts, press
Enter.

Screen layout: terminal with the script on one side, browser with the Temporal UI on the other.
Tabs: Temporal UI (`:8233`), agent UI (`:5173`), Atlas collection view of `temporal.knowledge`
(optional, good for showing a real document), MinIO console (`:9001`, optional).

To jump around: `./demo/run-demo.sh --act 3` starts at the crash act without resetting.
`--act 5` goes straight to the agent.

### Worker in its own terminal (optional)

The default restarts the worker in the background for you. If you want the audience to see the
worker die in a visible terminal:

```bash
NO_WORKER=1 make start
make worker
WORKER_MODE=manual ./demo/run-demo.sh
```

When the script kills the worker, that terminal shows the process dying. When prompted, type
`make worker` in it again.

## The acts

| Act | What happens                                                    | Point it makes                                   |
| --- | --------------------------------------------------------------- | ------------------------------------------------ |
| 0   | Reset                                                           | (prep, not shown)                                |
| 1   | Upload `awesome-temporal.md` (69 chunks), watch it embed         | S3 event to `start_workflow` is the whole trigger; fetch, fan-out embed, index as history |
| 2   | Upload the same file again                                       | Content-hash idempotency in MongoDB; zero Voyage calls |
| 3   | Upload `frankenstein.md` (416 chunks, 42 waves of 10), SIGKILL the worker at 30%, upload `docs/LLD.md` during the outage, restart | Resume from the crash point, not chunk 0; events accepted with no worker |
| 4   | Inspect Atlas, run a vector search                               | One database: per-chunk pipeline state, vectors, metadata, active-collection pointer |
| 5   | Ask the agent; optional crash in the middle of its reasoning    | Agent loop is a workflow; LLM and tool calls are activities; completed calls are not repeated |
| 6   | Optional: backfill to `voyage-3-large`, cut over                 | Model change without downtime; agent switches on the next search |

### What to expect in Act 3

- The progress bar stops at about 30%. The Temporal column keeps showing `RUNNING`.
- `embed_staged_chunk` heartbeats with a 30 second heartbeat timeout. Within about 30 seconds of
  the kill, the in-flight attempts time out and the watch line shows `RETRYING (attempt 2)`.
  Talk through the Temporal UI during this window.
- After restart the bar continues from the same number. The run's history shows the retried
  `embed_staged_chunk` activities with attempt 2 and the timeout as the last failure.
- If a chunk was embedded and written to MongoDB but its completion never reached Temporal, the
  retry finds `status: embedded` in `chunks_staging` and returns without calling Voyage again.

### What to expect in the Act 5 crash

- Model calls run as activities with a 60 second start-to-close timeout, tools with 30 seconds,
  and neither heartbeats. Temporal does not detect a dead worker directly; it waits for the
  timeout. Expect up to about a minute after the restart before the in-flight call is retried.
- While no worker is running, the agent UI's step list can go blank: the UI reads progress
  through a workflow query, and a query needs a running worker to answer it. The workflow
  itself is still running on the server.

## Do not oversell

- `agent_memory` exists but nothing writes to it yet. The README calls it reserved. Talk about
  agent state living next to the vectors as the design, not as a shipped feature.
- After a cutover to `knowledge_v2`, new uploads still write to `knowledge` (the trigger does not
  pass a target collection). Run the cutover last, and reset before the next demo.
- The local trigger is a MinIO webhook into a FastAPI endpoint; production is an S3 event into a
  Lambda running the same `handle_s3_event` code.
- `pipeline/seed.py` prints a stale hint about `ChunkWorkflow -> EmbedWriteWorkflow`. The script
  hides that line; the real workflow is `IngestWorkflow`.

## Likely questions

- **Why one activity per chunk?** Each embed is independently retryable and idempotent, so a
  failure costs one chunk, not the file. Waves of 10 bound the fan-out against Voyage limits.
- **What if the same file is uploaded while it is still ingesting?** The trigger starts the
  workflow with `WorkflowIDConflictPolicy.TERMINATE_EXISTING` on `ingest-<doc_id>`, so the newer
  upload replaces the running ingest.
- **How does it scale?** Add worker processes on the same task queue; activities spread across
  them.
- **Why MongoDB for staging instead of passing chunks through workflow history?** Chunk text and
  vectors stay out of Temporal history (keeps payloads and history small); activities pass chunk
  ids. MongoDB holds the data, Temporal holds the progress.

## Troubleshooting

| Symptom                                           | Fix                                                                 |
| ------------------------------------------------- | ------------------------------------------------------------------- |
| Preflight says a service is DOWN                  | `make start`; logs in `.local/*.log` (`make app-logs`)              |
| Act 1 finishes instantly with `unchanged`         | Reset did not run or failed; `make demo-reset`                      |
| Watch says `waiting for the workflow` forever     | Trigger API down or MinIO webhook not wired: `make infra-up`, check `.local/trigger-api.log` |
| Vector search returns nothing right after ingest  | Atlas Search indexes sync asynchronously; wait a few seconds; `make demo-inspect` shows index status |
| Agent returns 503                                 | `OPENAI_API_KEY` missing; set it and `make restart-app`             |
| Failed ingest workflows you did not start         | MinIO can replay buffered webhook events (its queue dir) for objects the reset deleted; harmless, rerun the reset |
