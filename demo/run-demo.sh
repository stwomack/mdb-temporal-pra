#!/usr/bin/env bash
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT" || exit 1

KILL_AT="${KILL_AT:-0.3}"
OUTAGE_SECONDS="${OUTAGE_SECONDS:-20}"
WORKER_MODE="${WORKER_MODE:-background}"
SMALL_DOC="${SMALL_DOC:-seed/awesome-temporal.md}"
BIG_DOC="${BIG_DOC:-seed/frankenstein.md}"
OUTAGE_DOC="${OUTAGE_DOC:-docs/LLD.md}"
QUERY_Q="${QUERY_Q:-Which Python samples and libraries are listed for Temporal?}"
AGENT_Q="${AGENT_Q:-Compare what the knowledge base lists for Temporal Python versus TypeScript: samples, libraries and tutorials.}"
BACKFILL_MODEL="${BACKFILL_MODEL:-voyage-3-large}"
OPEN_URLS="${OPEN_URLS:-1}"
TEMPORAL_UI="${TEMPORAL_UI:-http://localhost:8233}"
AGENT_UI="${AGENT_UI:-http://localhost:5173}"
MINIO_UI="${MINIO_UI:-http://localhost:9001}"

FRESH=0
NO_PAUSE=0
START_ACT=0
RESET_MODE="all"

usage() {
  cat <<EOF
Guided demo: Temporal durable execution + MongoDB Atlas for agents.

Usage: ./demo/run-demo.sh [options]

Options:
  --fresh          make stop && make start first (empties the in-memory Temporal dev server history)
  --keep-corpus    reset only the demo documents instead of all data
  --act N          start at act N (0 reset, 1 ingest, 2 idempotency, 3 crash, 4 MongoDB, 5 agent, 6 backfill)
  --no-pause       do not wait for Enter between steps
  -h, --help       show this help

Environment overrides (current value):
  KILL_AT=$KILL_AT                 fraction of chunks embedded before the worker is killed
  OUTAGE_SECONDS=$OUTAGE_SECONDS            how long to show the frozen progress bar
  WORKER_MODE=$WORKER_MODE        background: script restarts the worker; manual: you run 'make worker'
  SMALL_DOC=$SMALL_DOC
  BIG_DOC=$BIG_DOC
  OUTAGE_DOC=$OUTAGE_DOC
  BACKFILL_MODEL=$BACKFILL_MODEL
  OPEN_URLS=$OPEN_URLS                  1 opens browser tabs, 0 only prints URLs
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --fresh) FRESH=1 ;;
    --keep-corpus) RESET_MODE="docs" ;;
    --act) shift; START_ACT="${1:-0}" ;;
    --no-pause) NO_PAUSE=1 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1"; usage; exit 1 ;;
  esac
  shift
done

if [ -t 1 ]; then
  B=$'\033[1m'; DIM=$'\033[2m'; CY=$'\033[36m'; YE=$'\033[33m'; GR=$'\033[32m'; RD=$'\033[31m'; RS=$'\033[0m'
else
  B=""; DIM=""; CY=""; YE=""; GR=""; RD=""; RS=""
fi

PY="uv run python"
BUCKET="$(grep -E '^S3_BUCKET=' .env 2>/dev/null | tail -1 | cut -d= -f2- | tr -d '"' )"
BUCKET="${BUCKET:-temporal-datasources}"
NAMESPACE="$(grep -E '^TEMPORAL_NAMESPACE=' .env 2>/dev/null | tail -1 | cut -d= -f2- | tr -d '"' )"
NAMESPACE="${NAMESPACE:-default}"
mkdir -p .local

act()   { echo; echo "${B}${CY}==== ACT $1: $2 ====${RS}"; }
say()   { echo "${YE}SAY:${RS} $*"; }
show()  { echo "${GR}SHOW:${RS} $*"; }
note()  { echo "${DIM}$*${RS}"; }
fail()  { echo "${RD}$*${RS}"; }
run()   { echo "${DIM}\$ $*${RS}"; "$@"; }
pause() { [ "$NO_PAUSE" = 1 ] && return 0; read -r -p "${DIM}[Enter] ${1:-continue}${RS} " _; }
ask()   { [ "$NO_PAUSE" = 1 ] && return 1; read -r -p "$1 [y/N] " a; [ "$a" = "y" ] || [ "$a" = "Y" ]; }

open_url() {
  echo "   $1"
  [ "$OPEN_URLS" = 1 ] || return 0
  if command -v open >/dev/null 2>&1; then open "$1" >/dev/null 2>&1
  elif command -v xdg-open >/dev/null 2>&1; then xdg-open "$1" >/dev/null 2>&1
  fi
}

sha1() { if command -v shasum >/dev/null 2>&1; then shasum -a 1; else sha1sum; fi; }
doc_id() { printf '%s' "s3://$BUCKET/$1" | sha1 | cut -c1-16; }
wf_url() { echo "$TEMPORAL_UI/namespaces/$NAMESPACE/workflows/ingest-$(doc_id "$1")"; }
key_of() { basename "$1"; }

http_ok() { curl -fsS -o /dev/null --max-time 3 "$1" 2>/dev/null; }
tcp_ok()  { (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null; }
worker_running() { pgrep -f "pipeline.worker" >/dev/null 2>&1; }

seed() {
  run $PY -m pipeline.seed --file "$1" --key "$2" | grep -v "ChunkWorkflow"
}

kill_worker() {
  run pkill -9 -f "pipeline.worker"
  sleep 1
  if worker_running; then fail "worker still running; kill it by hand (Ctrl-C in its terminal)"; else echo "${RD}${B}WORKER KILLED (SIGKILL). No graceful shutdown, no cleanup.${RS}"; fi
}

start_worker() {
  if [ "$WORKER_MODE" = manual ]; then
    echo "Restart the worker in its terminal now:  ${B}make worker${RS}"
    until worker_running; do sleep 1; done
    sleep 4
    echo "worker process is back"
    return
  fi
  : > .local/worker.log
  run make -s _bg NAME=worker CMD="$PY -u -m pipeline.worker"
  for _ in $(seq 1 60); do
    if grep -q "\[worker\] connected" .local/worker.log 2>/dev/null; then
      echo "${GR}worker reconnected:${RS} $(grep "\[worker\] connected" .local/worker.log | tail -1)"
      return
    fi
    sleep 1
  done
  fail "worker did not report 'connected' within 60s; check .local/worker.log"
}

preflight() {
  echo "${B}Preflight${RS}"
  local bad=0
  [ -f .env ] || { fail "  .env missing (cp .env.example .env)"; bad=1; }
  for c in uv make curl pgrep pkill; do command -v "$c" >/dev/null 2>&1 || { fail "  missing command: $c"; bad=1; }; done
  if tcp_ok 7233; then echo "  temporal      :7233 ok"; else fail "  temporal      :7233 DOWN"; bad=1; fi
  if http_ok http://localhost:9000/minio/health/live; then echo "  minio         :9000 ok"; else fail "  minio         :9000 DOWN"; bad=1; fi
  if http_ok http://localhost:8088/health; then echo "  trigger api   :8088 ok"; else fail "  trigger api   :8088 DOWN"; bad=1; fi
  if http_ok http://localhost:8090/health; then echo "  agent api     :8090 ok ($(curl -s --max-time 3 http://localhost:8090/health))"; else fail "  agent api     :8090 DOWN"; bad=1; fi
  if http_ok "$AGENT_UI"; then echo "  agent ui      :5173 ok"; else fail "  agent ui      :5173 DOWN"; bad=1; fi
  if worker_running; then echo "  worker        running"; else fail "  worker        NOT running"; bad=1; fi
  grep -qE '^OPENAI_API_KEY=sk' .env 2>/dev/null || note "  note: OPENAI_API_KEY does not look set; act 5 (agent) will return 503"
  if [ "$bad" = 1 ]; then
    fail "Fix the items above (usually: make start), then rerun."
    exit 1
  fi
}

if [ "$FRESH" = 1 ]; then
  act "-" "fresh stack"
  run make stop
  if tcp_ok 7233; then
    note "Temporal on :7233 was not started by 'make start', so its history was kept. Stop it yourself for an empty Temporal UI."
  fi
  : > .local/worker.log
  run make start
  echo -n "waiting for services"
  for _ in $(seq 1 90); do
    if tcp_ok 7233 && http_ok http://localhost:8088/health && http_ok http://localhost:8090/health && http_ok "$AGENT_UI" && grep -q "\[worker\] connected" .local/worker.log 2>/dev/null; then break; fi
    echo -n "."; sleep 1
  done
  echo
fi

preflight

SMALL_KEY="$(key_of "$SMALL_DOC")"
BIG_KEY="$(key_of "$BIG_DOC")"
OUTAGE_KEY="$OUTAGE_DOC"

if [ "$START_ACT" -le 0 ]; then
  act 0 "reset"
  note "Clears MongoDB chunks/knowledge (indexes kept), empties the MinIO bucket, terminates running workflows,"
  note "so the content-hash check finds nothing and every chunk is embedded again from 0."
  if [ "$RESET_MODE" = docs ]; then
    run $PY -m demo.reset --yes --only "$SMALL_KEY" "$BIG_KEY" "$OUTAGE_KEY"
  else
    run $PY -m demo.reset --yes
  fi
  pause "start the demo"
fi

if [ "$START_ACT" -le 1 ]; then
  act 1 "an upload becomes searchable knowledge"
  say "A file lands in object storage. The S3 event (MinIO webhook here, a Lambda in production) calls start_workflow and that is the whole trigger. Once start_workflow returns, Temporal owns the job."
  say "The IngestWorkflow has three steps: fetch and chunk, embed every chunk with Voyage AI (10 at a time), upsert into Atlas and make sure the vector index exists."
  show "Temporal UI, the workflow list. Then MinIO console if they want to see the bucket."
  open_url "$TEMPORAL_UI/namespaces/$NAMESPACE/workflows"
  note "   MinIO console: $MINIO_UI (minioadmin / minioadmin)"
  pause "upload $SMALL_DOC"
  SINCE="$(date +%s)"
  seed "$SMALL_DOC" "$SMALL_KEY"
  $PY -m demo.watch --key "$SMALL_KEY" --since "$SINCE"
  show "Open the run: one fetch_and_stage_chunks, a fan-out of embed_staged_chunk activities, one index_document."
  open_url "$(wf_url "$SMALL_KEY")"
  say "Every step is an event in history. Nobody wrote a queue, a checkpoint table or a retry loop."
  pause
fi

if [ "$START_ACT" -le 2 ]; then
  act 2 "same file again: nothing to do"
  say "Re-uploading the same bytes starts the workflow again, but the first activity finds the content hash already in MongoDB and returns 'unchanged'. Zero embedding calls, zero Voyage spend."
  say "This replaces the hand-rolled MD5 change-tracking tables customers usually build."
  pause "re-upload $SMALL_DOC"
  SINCE="$(date +%s)"
  seed "$SMALL_DOC" "$SMALL_KEY"
  $PY -m demo.watch --key "$SMALL_KEY" --since "$SINCE"
  show "Refresh the run in the Temporal UI: a single activity, result status 'unchanged'."
  open_url "$(wf_url "$SMALL_KEY")"
  say "This is also why we reset before each demo: without it, every rerun would short-circuit like this."
  pause
fi

if [ "$START_ACT" -le 3 ]; then
  act 3 "crash the worker in the middle of embedding"
  say "Now a real book: Frankenstein, about 416 chunks, so about 42 waves of 10 embedding calls."
  say "I will hard-kill the worker process at about $(awk -v k="$KILL_AT" 'BEGIN{printf "%d", k*100}')% with SIGKILL. No graceful shutdown."
  pause "upload $BIG_DOC"
  SINCE="$(date +%s)"
  seed "$BIG_DOC" "$BIG_KEY"
  $PY -m demo.watch --key "$BIG_KEY" --since "$SINCE" --stop-at "$KILL_AT"
  kill_worker
  say "The worker is gone. The workflow is not. Watch the progress bar: it stops, but nothing resets."
  say "While the worker is down, uploads are still accepted: the trigger only needs the Temporal Service, not a worker."
  SINCE_OUTAGE="$(date +%s)"
  seed "$OUTAGE_DOC" "$OUTAGE_KEY"
  $PY -m demo.watch --key "$BIG_KEY" --since "$SINCE" --for "$OUTAGE_SECONDS"
  show "Temporal UI, Frankenstein run: status Running, Pending Activities show the in-flight embeds."
  open_url "$(wf_url "$BIG_KEY")"
  show "Workflow list: the $OUTAGE_KEY ingest is Running too, waiting for any worker. The event was not lost."
  say "Temporal does not get a callback when a process dies. The embed activity heartbeats with a 30 second heartbeat timeout, so within about 30 seconds of the crash the server times out those attempts and queues attempt 2 (after a 2 second retry backoff)."
  say "Already-embedded chunks are recorded twice: as completed activities in Temporal history and as status 'embedded' rows in MongoDB. Neither is redone."
  pause "restart the worker"
  start_worker
  $PY -m demo.watch --key "$BIG_KEY" --since "$SINCE" --show-start
  say "It resumed from where it stopped, not from chunk 0. The in-flight wave retried; everything before it was skipped."
  show "In the Frankenstein run, find an embed_staged_chunk with attempt 2 and the timeout failure in its history."
  $PY -m demo.watch --key "$OUTAGE_KEY" --since "$SINCE_OUTAGE" --timeout 120
  say "And the document uploaded during the outage finished on its own once a worker came back."
  pause
fi

if [ "$START_ACT" -le 4 ]; then
  act 4 "MongoDB: one database for the pipeline and the agent"
  say "Everything the pipeline needed lives in one Atlas database: staging rows that track per-chunk status, the searchable chunks with their vectors, and the config pointer the agent reads to know which collection is live."
  run $PY -m demo.inspect_atlas --sample "$BIG_KEY"
  say "Text, embedding, source metadata and content hashes sit in the same document. The vector index is defined on that collection with filter fields for doc_id and source_uri, so there is no second vector store to keep in sync."
  pause "run a vector search"
  run $PY -m infra.query_atlas "$QUERY_Q"
  note "If this returns nothing right after ingest, wait a few seconds: Atlas Search indexes sync asynchronously."
  pause
fi

if [ "$START_ACT" -le 5 ]; then
  act 5 "the durable agent"
  say "The agent is an OpenAI Agents SDK agent running as a Temporal workflow. Each model call and each tool call (vector_search, rerank over Atlas and Voyage) is an activity."
  say "So the agent's reasoning is durable and auditable the same way the pipeline is."
  show "Agent UI. Ask: $AGENT_Q"
  open_url "$AGENT_UI"
  note "   Other good questions: 'What training courses does the knowledge base list for Temporal?'"
  note "                        'In Frankenstein, where does Victor first bring the creature to life?' (proves freshness: ingested minutes ago)"
  pause "after the UI answer, open its run in Temporal"
  show "Temporal UI, filter by Workflow Type DeepResearchAgent: model calls and tool calls as activities, with inputs and outputs."
  open_url "$TEMPORAL_UI/namespaces/$NAMESPACE/workflows"
  if ask "Run the agent crash demo (kills the worker mid-research)?"; then
    say "Same crash, but in the middle of the agent's reasoning loop."
    $PY -m demo.agent_run "$AGENT_Q" --stop-at-step "Searching" --id-file .local/agent_wf
    AGENT_WF="$(cat .local/agent_wf 2>/dev/null)"
    kill_worker
    show "Temporal UI, run $AGENT_WF: Running, with the completed model call results already in history."
    open_url "$TEMPORAL_UI/namespaces/$NAMESPACE/workflows/$AGENT_WF"
    say "On restart, the worker replays history. Completed LLM calls are not called again; their results come from history. Only the call that was in flight is retried."
    note "The in-flight activity is retried after its start-to-close timeout (60s for model calls, 30s for tools), so expect up to a minute of wait after restart."
    pause "restart the worker"
    start_worker
    $PY -m demo.agent_run --follow "$AGENT_WF"
  fi
  pause
fi

if [ "$START_ACT" -le 6 ]; then
  act 6 "optional: change embedding model with blue/green backfill"
  if ask "Run the backfill to $BACKFILL_MODEL (re-embeds every chunk one at a time; several minutes)?"; then
    say "A BackfillWorkflow re-embeds the live collection into knowledge_v2 with the new model, in batches, using continue-as-new to keep history bounded."
    run make backfill MODEL="$BACKFILL_MODEL"
    $PY -m demo.watch_backfill --model "$BACKFILL_MODEL"
    run make cutover TO=knowledge_v2
    say "The cutover is a single document update in temporal_config. The agent reads that pointer on every search, so it switched without a restart. The old collection is untouched for rollback."
    run $PY -m infra.query_atlas "$QUERY_Q"
    note "After cutover, new uploads still write to 'knowledge' (repo behavior). Rerun this script to reset the pointer before ingesting again."
  fi
fi

echo
echo "${B}Demo complete.${RS} Rerun ./demo/run-demo.sh to reset and start over."
