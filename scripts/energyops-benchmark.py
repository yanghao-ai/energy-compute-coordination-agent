#!/usr/bin/env python3
"""Prepare, plan, run and analyze model-independent finite capacity/energy experiments."""
import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys

from energyops_bench import experiment, workload
from energyops_runtime import reason


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    preparation = commands.add_parser("prepare", help="freeze local prompts/messages/ShareGPT with a local tokenizer")
    preparation.add_argument("--source", required=True, help="JSON array; inference messages must exclude reference answers")
    preparation.add_argument("--tokenizer", required=True, help="local tokenizer directory; no downloads/custom code")
    preparation.add_argument("--task", required=True)
    preparation.add_argument("--api", choices=("completions", "chat"), default="completions")
    preparation.add_argument("--min-input-tokens", type=int, required=True)
    preparation.add_argument("--max-input-tokens", type=int, required=True)
    preparation.add_argument("--max-tokens", type=int, required=True)
    preparation.add_argument("--context-length", type=int, required=True)
    preparation.add_argument("--output", required=True)
    for name in ("plan", "run"):
        command = commands.add_parser(name)
        command.add_argument("--config", required=True, help="versioned JSON experiment config")
        command.add_argument("--output", required=name == "run", help="new evidence directory (run) or new JSON file (plan)")
        if name == "run":
            command.add_argument("--execute", action="store_true", help="explicitly authorize requests/read-only telemetry")
    analysis = commands.add_parser("analyze", help="verify sealed run evidence and recompute the catalog offline")
    analysis.add_argument("--input", required=True)
    args = parser.parse_args()
    if args.command == "prepare":
        experiment.require(0 < args.min_input_tokens <= args.max_input_tokens and args.max_tokens > 0
                           and args.max_input_tokens + args.max_tokens <= args.context_length, "invalid token lengths")
        source = Path(args.source).read_bytes()
        records = json.loads(source)
        experiment.require(isinstance(records, list), "source must be a JSON array")
        from transformers import AutoTokenizer
        tokenizer_path = Path(args.tokenizer).resolve()
        tokenizer = AutoTokenizer.from_pretrained(tokenizer_path, local_files_only=True, trust_remote_code=False)
        rows, rejected = workload.prepare_records(records, tokenizer, args.min_input_tokens,
                                                  args.max_input_tokens, args.max_tokens,
                                                  args.context_length, args.api)
        hashes = {str(p.relative_to(tokenizer_path)): hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in sorted(tokenizer_path.rglob("*")) if p.is_file() and
                  p.suffix in (".json", ".model", ".txt", ".jinja", ".tiktoken")}
        experiment.require(hashes, "no tokenizer files found")
        output = Path(args.output)
        output.mkdir(mode=0o700, parents=True, exist_ok=False)
        dataset = b"".join(workload.json_bytes(row) for row in rows)
        with (output / "dataset.jsonl").open("xb") as stream:
            os.chmod(stream.name, 0o600)
            stream.write(dataset)
        manifest = {
            "schemaVersion": 1, "task": args.task,
            "source": {"sha256": hashlib.sha256(source).hexdigest(), "records": len(records), "rejected": rejected,
                       "upstreamProvenanceVerified": False, "licenseVerified": False, "localOnly": True},
            "dataset": {"file": "dataset.jsonl", "records": len(rows), "sha256": hashlib.sha256(dataset).hexdigest()},
            "tokenizer": {"path": str(tokenizer_path), "fileSHA256": hashes, "digest": workload.digest(hashes)},
            "inference": {"api": args.api, "maxTokens": args.max_tokens, "contextLength": args.context_length},
            "quality": {"semanticCorrectnessAssessed": False,
                        "mode": "explicit-substring-or-nonempty", "referenceAnswersSentToModel": False}}
        experiment.write_json(output / "manifest.json", manifest)
        result = {"manifest": str((output / "manifest.json").resolve()),
                  "manifestSHA256": hashlib.sha256((output / "manifest.json").read_bytes()).hexdigest(),
                  "records": len(rows), "rejected": rejected}
    elif args.command == "analyze":
        result = experiment.analyze(args.input)
    else:
        if args.command == "run" and not args.execute:
            parser.error("run requires --execute; use plan for offline validation")
        config, records, manifest = experiment.load_config(args.config)
        result = (asyncio.run(experiment.execute(
            config, records, manifest, args.output, enabled=True,
            progress=lambda event: print(json.dumps(event, ensure_ascii=False, allow_nan=False), file=sys.stderr)))
                  if args.command == "run" else experiment.plan(config, records, manifest))
        if args.command == "plan" and args.output:
            experiment.write_json(args.output, result)
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    if args.command == "run":
        if result["version"] == "energyops-capacity-profile-v1":
            maximum = max(layout["layout"]["replicas"] for layout in result["layouts"])
            complete = all(layout["capacity"]["status"] == "bracket-confirmed" for layout in result["layouts"])
            adjacent = all(pair["verified"] for pair in result["adjacentVerifications"]
                           if pair["fromReplicas"] < maximum)
            matrix_complete = result["energyCalibration"].get("matrix", {}).get("complete", True)
            return 0 if complete and adjacent and matrix_complete else 2
        return 0 if all(cell["status"] == "pass" and cell["energyProfileValid"]
                        for layout in result["layouts"] for cell in layout["cells"]) else 2
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
