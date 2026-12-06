"""Prepare a portable path map for the P08 explorer."""
import argparse
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

from ghawtrace.feature_pipeline import write_json
from ghawtrace.p08.query import BATCH_NAMES, COURSE_COVERAGE, Explorer, read_json

SUPPORT_FILES = ("p03_report", "coverage_report", "spark_prototypes")
OPTIONAL_BATCHES = ("p06", "p07")


def batch_paths(cli, args):
    if args.from_config:
        if any(getattr(args, key) is not None for key in (*BATCH_NAMES, *SUPPORT_FILES)):
            cli.error("--from-config already specifies the base batches and their reports")
        base = args.from_config.resolve(strict=True)
        stored = read_json(base)
        paths = {key: base.parent / stored[key] for key in (*BATCH_NAMES, *SUPPORT_FILES, *OPTIONAL_BATCHES)
                 if key in stored}
        return stored["mode"], paths

    missing = [key for key in BATCH_NAMES if getattr(args, key) is None]
    if missing:
        cli.error("missing base batch option(s): " + ", ".join("--" + key for key in missing))
    paths = {name: getattr(args, name) for name in BATCH_NAMES}
    if args.mode == "full":
        paths["p03_report"] = args.p03_report or Path("reports/p03/p03_t02_acceptance.json")
        paths["coverage_report"] = args.coverage_report or COURSE_COVERAGE
    elif args.coverage_report is not None:
        paths["coverage_report"] = args.coverage_report
    if not (args.p04 / "workflow_clusters.parquet").is_file():
        paths["spark_prototypes"] = args.spark_prototypes or Path("reports/p04/p04_prototypes.json")
    return args.mode, paths


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    base = cli.add_mutually_exclusive_group(required=True)
    base.add_argument("--mode", choices=("full", "sample"))
    base.add_argument("--from-config", type=Path, help="reuse an existing base configuration and its inputs")
    cli.add_argument("--output", type=Path, required=True)
    for name in BATCH_NAMES:
        cli.add_argument("--" + name, type=Path)
    cli.add_argument("--p03-report", type=Path)
    cli.add_argument("--coverage-report", type=Path, help="P02 coverage report for the selected P01 export")
    cli.add_argument("--spark-prototypes", type=Path)
    cli.add_argument("--p06", type=Path, help="optional matching P06 fingerprints and redacted evidence export")
    cli.add_argument("--p07", type=Path, help="optional matching P07 model batch (structured or paired)")
    args = cli.parse_args()
    mode, paths = batch_paths(cli, args)
    for name in OPTIONAL_BATCHES:
        if getattr(args, name) is not None:
            paths[name] = getattr(args, name)
    target = args.output.resolve()
    config = {"mode": mode, **{key: os.path.relpath(path.resolve(strict=True), target.parent)
                               for key, path in paths.items()}}
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, prefix=".p08-config-", delete=False) as temp:
        candidate = Path(temp.name)
    try:
        write_json(candidate, config)
        if args.from_config or any(key in config for key in OPTIONAL_BATCHES):
            Explorer(candidate).close()
        candidate.replace(target)
    finally:
        candidate.unlink(missing_ok=True)
    print(json.dumps({"config": str(args.output), "mode": mode}))


if __name__ == "__main__":
    main()
