"""Continue an accepted cluster replay through course logs, both models and the explorer."""

import argparse
import json
from importlib.metadata import version
import platform
from pathlib import Path
import subprocess
import sys
from time import monotonic

from ghawtrace.feature_pipeline import sha256_file, write_json

ROOT = Path(__file__).resolve().parents[2]


def replay(base_config, raw, output, p06_code, p07_code, workers):
    base_config = base_config.resolve(strict=True)
    base = base_config.parent
    config = json.loads(base_config.read_text(encoding="utf-8"))
    if config["mode"] != "full":
        raise ValueError("Expected the full P08 cluster query config")
    checked = json.loads((base / "checked.json").read_text())
    if checked["status"] != "success" or json.loads((base / "replay.json").read_text())["status"] != "success":
        raise ValueError("Expected an accepted P08 base replay")
    paths = {k: (base / config[k]).resolve(strict=True) for k in ("p01", "p03", "scores", "coverage_report")}
    raw = raw.resolve(strict=True)
    output = output.resolve()
    if output.is_relative_to(raw) or output.is_relative_to(base):
        raise ValueError("Choose a fresh output directory outside the source batches")
    output.mkdir(parents=True, exist_ok=False)
    steps = []

    def run(name, code, module, *args):
        start = monotonic()
        with (output / (name + ".stderr.log")).open("w", encoding="utf-8") as log:
            response = subprocess.run([sys.executable, "-m", module, *map(str, args)], cwd=code,
                                      stdout=subprocess.PIPE, stderr=log, text=True)
        if response.returncode:
            raise RuntimeError(f"{name} failed. See {output / (name + '.stderr.log')}")
        result = json.loads(response.stdout)
        write_json(output / (name + ".json"), result)
        steps.append({"stage": name, "seconds": round(monotonic() - start, 3)})
        return result

    common = ("--p01", paths["p01"], "--p03", paths["p03"], "--p05", paths["scores"],
              "--mode", "full", "--replay-dir", base, "--output-root", output / "models")
    baseline = run("baseline", p07_code, "ghawtrace.p07.pipeline", *common)["batch_dir"]
    baseline_receipt = output / "baseline-verified.json"
    run("baseline-check", p07_code, "ghawtrace.p07.verify", baseline, "--output", baseline_receipt)
    logs = run("logs", p06_code, "ghawtrace.p06.full_pipeline", "--batch", paths["p01"],
               "--input-root", raw, "--coverage-report", paths["coverage_report"], "--baseline-report",
               baseline_receipt, "--workers", workers, "--output-root", output / "logs")["batch_dir"]
    joint = run("joint", p07_code, "ghawtrace.p07.pipeline", *common, "--fingerprints", logs)["batch_dir"]
    run("joint-check", p07_code, "ghawtrace.p07.verify", joint, "--output", output / "joint-verified.json")
    run("configure", ROOT, "ghawtrace.p08.configure", "--from-config", base_config,
        "--p06", logs, "--p07", joint, "--output", output / "query.json")
    sources = run("query-check", ROOT, "ghawtrace.p08.query", "--config", output / "query.json")["sources"]
    write_json(output / "receipt.json", {
        "status": "success", "stages": steps, "sources": sources, "workers_p06": workers,
        "python": platform.python_version(), "spark": checked["scores"]["spark_version"],
        "packages": {name: version(name) for name in ("pyarrow", "numpy", "scikit-learn", "duckdb", "plotly", "streamlit")},
        "base_score_rows_by_worker": checked["scores"]["workers"],
        "base_cluster_rows_by_worker": checked["clusters"]["workers"],
        "base_receipts_sha256": {name: sha256_file(base / name) for name in ("replay.json", "checked.json")},
        "p06_outputs": json.loads((Path(logs) / "manifest.json").read_text())["outputs"],
        "p07_outputs": json.loads((Path(joint) / "manifest.json").read_text())["outputs"],
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-config", type=Path, required=True, help="query.json alongside the accepted replay receipts")
    parser.add_argument("--input-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True, help="new directory")
    parser.add_argument("--p06-code", type=Path, default=ROOT)
    parser.add_argument("--p07-code", type=Path, default=ROOT)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    replay(args.base_config, args.input_root, args.output, args.p06_code, args.p07_code, args.workers)
