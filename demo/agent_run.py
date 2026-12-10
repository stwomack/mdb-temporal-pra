"""Drive the durable research agent from the terminal through the agent API (:8090).

Run from the repo root:
  uv run python -m demo.agent_run "What Python samples does the knowledge base list?"
  uv run python -m demo.agent_run "..." --stop-at-step "Searching the docs" --id-file .local/agent_wf
  uv run python -m demo.agent_run --follow agent-1234abcd

Prints each progress step as the workflow reports it (via the workflow's `progress` query),
then the final answer.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

from pipeline.config import settings


def _call(method: str, path: str, body: dict | None = None) -> dict:
    url = f"http://localhost:{settings.agent_api_port}{path}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read())


def main() -> int:
    parser = argparse.ArgumentParser(description="Start or follow a DeepResearchAgent run.")
    parser.add_argument("query", nargs="?", help="Question to ask (omit with --follow).")
    parser.add_argument("--follow", metavar="WORKFLOW_ID", help="Follow an existing run instead of starting one.")
    parser.add_argument("--stop-at-step", help="Exit as soon as a step containing this text appears.")
    parser.add_argument("--id-file", help="Write the workflow id to this file.")
    parser.add_argument("--timeout", type=float, default=600.0)
    args = parser.parse_args()

    if args.follow:
        wf_id = args.follow
    elif args.query:
        try:
            wf_id = _call("POST", "/research", {"query": args.query})["workflow_id"]
        except urllib.error.HTTPError as exc:
            print(f"agent API error {exc.code}: {exc.read().decode(errors='replace')}")
            return 1
        print(f"started DeepResearchAgent: {wf_id}")
        print(f"  Temporal UI: http://localhost:8233/namespaces/{settings.temporal_namespace}/workflows/{wf_id}")
    else:
        parser.error("give a query or --follow WORKFLOW_ID")

    if args.id_file:
        with open(args.id_file, "w") as fh:
            fh.write(wf_id)

    shown = 0
    t0 = time.time()
    blank_since = None
    while time.time() - t0 < args.timeout:
        try:
            p = _call("GET", f"/research/{wf_id}")
        except Exception as exc:
            if blank_since is None:
                blank_since = time.time()
                print(f"  (progress poll failed: {type(exc).__name__}; a query needs a live worker to answer it, retrying)")
            time.sleep(2)
            continue

        steps = p.get("steps") or []
        if p.get("status") == "RUNNING" and not steps and shown > 0:
            if blank_since is None:
                blank_since = time.time()
                print("  (progress query unanswered: no worker is running to answer it; the workflow is still RUNNING on the server)")
        else:
            blank_since = None

        for s in steps[shown:]:
            print(f"  [{time.time() - t0:5.1f}s] {s}")
            if args.stop_at_step and args.stop_at_step.lower() in s.lower():
                return 0
        shown = max(shown, len(steps))

        if p.get("done") or p.get("status") not in ("RUNNING", None):
            print(f"\nstatus: {p.get('status')}   tool calls: {', '.join(p.get('tool_calls') or []) or 'n/a'}")
            if p.get("answer"):
                print("\nanswer:\n")
                print(p["answer"])
            return 0 if p.get("status") == "COMPLETED" else 1
        time.sleep(1)

    print("timed out")
    return 2


if __name__ == "__main__":
    sys.exit(main())
