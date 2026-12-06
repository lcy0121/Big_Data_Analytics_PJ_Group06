"""Reproduce the basic course pipeline from the teacher's unpacked read-only data."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import zipfile

from ghawtrace.feature_pipeline import sha256_file

ROOT = Path(__file__).resolve().parents[2]


class Replay:
    def __init__(self, args, *, existing_record=None):
        self.source = args.source.resolve()
        self.out = args.output.resolve()
        if not all((self.source / name).is_dir() for name in ("runs", "logs")):
            raise ValueError("Expected unpacked runs/ and logs/ in --source")
        protected = [self.source, (self.source / "runs").resolve(), (self.source / "logs").resolve()]
        if any(self.out.is_relative_to(source) for source in protected):
            raise ValueError("Keep outputs outside the teacher inputs")
        if not re.fullmatch(r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9][A-Za-z0-9_.-]*", args.node):
            raise ValueError("Invalid SSH destination")
        self.node = args.node
        self.options = ["-o", "ControlPath=" + str(args.control.resolve())] if args.control else []
        self.env = dict(os.environ, TZ="UTC", OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
        self.remote = None
        if existing_record is not None:
            self.receipt = existing_record
            return
        self.out.mkdir(parents=True, exist_ok=True)
        if any(self.out.iterdir()):
            raise ValueError("Use a fresh output directory for each attempt")
        self.receipt = {"status": "running", "stages": [], "versions": {}, "code_sha256": {}}
        # Two callers may select the same previously empty directory.
        with (self.out / "replay.json").open("x") as stream:
            json.dump(self.receipt, stream)

    def save(self):
        temporary = self.out / ".replay.json.tmp"
        temporary.write_text(json.dumps(self.receipt, indent=2, sort_keys=True) + "\n")
        temporary.replace(self.out / "replay.json")

    def step(self, name, argv):
        start = time.monotonic()
        log = self.out / (name + ".log")
        entry = {"stage": name, "status": "running"}
        self.receipt["stages"].append(entry)
        self.save()
        print(name, flush=True)
        with log.open("w") as stream:
            result = subprocess.run([str(x) for x in argv], cwd=ROOT, env=self.env,
                                    stdout=stream, stderr=subprocess.STDOUT)
        entry.update(seconds=round(time.monotonic() - start, 3), exit_code=result.returncode,
                     status="success" if result.returncode == 0 else "failed")
        self.save()
        if result.returncode:
            raise RuntimeError(f"{name} failed. See {log}")
        return log

    def module(self, name, mod, *args):
        module_path = ROOT.joinpath(*mod.split(".")).with_suffix(".py")
        self.receipt["code_sha256"][str(module_path.relative_to(ROOT))] = sha256_file(module_path)
        return self.step(name, [sys.executable, "-m", mod, *args])

    def ssh(self, name, command):
        return self.step(name, ["ssh", *self.options, self.node, command])

    def transfer(self, name, *files, upload=False):
        # Remote names come only from this driver and the validated mktemp directory.
        remote = self.node + ":" + self.remote + "/"
        sources = [self.out / f for f in files] if upload else [remote + f for f in files]
        self.step(name, ["scp", "-O", *self.options, "-r", *sources, remote if upload else self.out])

    def cluster(self, stage):
        self.ssh("spark-" + stage, f"cd {self.remote} && bash ghawtrace/p08/cluster.sh {stage}")

    def only_batch(self, stage):
        paths = [p for p in (self.out / stage).iterdir() if (p / "manifest.json").is_file()]
        if len(paths) != 1:
            raise ValueError(f"Expected one successful batch in {stage}")
        if json.loads((paths[0] / "manifest.json").read_text())["status"] != "success":
            raise ValueError(f"Unsuccessful batch: {stage}")
        return paths[0]

    def run(self):
        import numpy, pyarrow, sklearn
        self.receipt["versions"] = {"python": sys.version.split()[0], "pyarrow": pyarrow.__version__,
                                    "numpy": numpy.__version__, "sklearn": sklearn.__version__}
        # Only the upstream Spark 2-compatible scripts and this stage's cluster runner go to node1.
        package = ROOT / "ghawtrace"
        files = sorted(p for p in package.rglob("*.py") if p.relative_to(package).parts[0] != "p08")
        for name in ("cluster.sh", "supplementary.sh", "read_scores.py", "read_profile_tables.py"):
            files.append(ROOT / "ghawtrace/p08" / name)
        with zipfile.ZipFile(self.out / "source.zip", "w", zipfile.ZIP_DEFLATED) as bundle:
            for path in files:
                name = str(path.relative_to(ROOT))
                bundle.write(path, name)
                self.receipt["code_sha256"][name] = sha256_file(path)
        for path in sorted((ROOT / "ghawtrace/p08").glob("*.py")):
            self.receipt["code_sha256"][str(path.relative_to(ROOT))] = sha256_file(path)
        self.module("transcode", "ghawtrace.p02.convert_for_spark2", self.source / "runs", self.out / "snappy")
        log = self.ssh("allocate", "mktemp -d /tmp/group06-p08.XXXXXXXX")
        self.remote = log.read_text().strip().splitlines()[-1]
        if not re.fullmatch(r"/tmp/group06-p08\.[a-zA-Z0-9]{8}", self.remote):
            raise ValueError("Unexpected private remote directory")
        self.receipt["remote_directory"] = self.remote
        self.transfer("upload-raw-projection-and-code", "snappy", "source.zip", upload=True)
        self.ssh("unpack", f"cd {self.remote} && /usr/bin/python -m zipfile -e source.zip .")
        self.cluster("clean")
        self.transfer("get-clean", "clean", "clean.json")
        self.module("p01", "ghawtrace.pipeline", "--input-root", self.source, "--output-root", self.out / "p01", "--mode", "full")
        p01 = self.only_batch("p01")
        self.module("coverage", "ghawtrace.p02.coverage", "--batch", p01, "--tar-dir", self.source / "logs", "--output", self.out / "coverage.json")
        clean = self.out / "clean" / "runs_clean"
        self.module("features", "ghawtrace.feature_pipeline", "--runs-input", clean, "--output-root", self.out / "p03")
        p03 = self.only_batch("p03")
        (self.out / "clean.sha256").write_text("".join(f"{sha256_file(p)}  {p.name}\n" for p in sorted(clean.glob("*.parquet"))))
        self.cluster("profile")
        self.transfer("get-distributed-profile", "spark-profile")
        report = self.out / "p03-report.json"
        self.module("compare-profile", "ghawtrace.p03.verify_cluster", "--reference", p03, "--spark-output", self.out / "spark-profile",
                    "--p02-marker", self.out / "clean" / "_SUCCESS", "--clean-sha256", self.out / "clean.sha256", "--report", report)
        self.step("upload-features", ["scp", "-O", *self.options, "-r", p03, self.node + ":" + self.remote + "/features"])
        self.cluster("score")
        self.transfer("get-scores", "scores")
        self.cluster("cluster")
        self.transfer("get-clusters", "clusters-full", "clusters-repeat", "clusters-readback.log", "features-readback.log", "features-source.json")
        extra_log = self.ssh("partition-and-score-readback", f"cd {self.remote} && bash ghawtrace/p08/supplementary.sh")
        supplements = re.findall(r"^P08_SUPPLEMENT \./(supplement\.[A-Za-z0-9]{8})$", extra_log.read_text(), re.M)
        if len(supplements) != 1:
            raise ValueError("Missing supplemental cluster receipt")
        self.transfer("get-partition-and-score-readback", supplements[0])
        (self.out / supplements[0]).rename(self.out / "supplement")
        self.module("local-clusters", "ghawtrace.p04.cluster_pipeline", "--profile-input", p03, "--output-root", self.out / "p04", "--mode", "full")
        self.module("compare-clusters", "ghawtrace.p04.verify_clusters", "--profile-input", p03, "--spark-batch", self.out / "clusters-full",
                    "--repeat-batch", self.out / "clusters-repeat", "--local-batch", self.only_batch("p04"), "--report-dir", self.out / "p04-reports")
        self.module("intervals", "ghawtrace.p05.lifecycle_pipeline", "--p03-batch", p03, "--expect-p03", report,
                    "--output-root", self.out / "lifecycle", "--report", self.out / "t02.json")
        marker = json.loads((self.out / "clean" / "_SUCCESS").read_text())
        reviews = ROOT / "reports/p05"
        self.module("backtest", "ghawtrace.p05.backtest", "--p03-batch", p03, "--expect-p03", report,
                    "--lifecycle-batch", self.only_batch("lifecycle"), "--run-scores", self.out / "scores",
                    "--expect-p02-batch", marker["batch_token"], "--output-root", self.out / "backtest",
                    "--previous-interval-review", reviews / "p05_t03_interval_verdicts_v1.csv",
                    "--previous-interval-key", reviews / "p05_t03_interval_review_key.json",
                    "--interval-verdicts", reviews / "p05_t03_interval_verdicts.csv",
                    "--run-verdicts", reviews / "p05_t03_run_verdicts.csv", "--report", self.out / "t03.json")
        self.module("parameter-evidence", "ghawtrace.p05.parameter_evidence", "--p03-batch", p03, "--output", self.out / "parameters.json")
        self.verify_outputs()

    def verify_outputs(self, name="independent-checks"):
        self.module(name, "ghawtrace.p08.verify_replay", self.out, "--raw-runs", self.source / "runs",
                    "--supplement", self.out / "supplement", "--output", self.out / "checked.json")
        self.receipt["status"] = "success"
        self.save()


def resume_verification(args):
    """Retry just the final independent check after collecting missing readback evidence."""
    root = args.output.resolve()
    # A successful verification must be bound to the same finished production stages.
    with (root / ".verify.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt
            if lock.tell() == 0:
                lock.write(b"0")
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        record = json.loads((root / "replay.json").read_text())
        stages = record["stages"]
        if not (record["status"] == "failed" and stages and
                stages[-1]["stage"].startswith("independent-checks") and
                any(s["stage"] == "parameter-evidence" and s["status"] == "success" for s in stages)):
            raise ValueError("Only a replay that failed final verification can retry this step")
        replay = Replay(args, existing_record=record)
        count = sum(s["stage"].startswith("independent-checks") for s in stages)
        replay.verify_outputs(f"independent-checks-retry-{count}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--node", default="root@10.176.62.226")
    parser.add_argument("--control", type=Path, help="existing SSH multiplex socket, optional")
    parser.add_argument("--retry-verification", action="store_true",
                        help="recheck an existing fully computed batch after a failed final verification")
    args = parser.parse_args()
    if args.retry_verification:
        resume_verification(args)
        return
    replay = Replay(args)
    try:
        replay.run()
    except Exception:
        replay.receipt["status"] = "failed"
        replay.save()
        raise


if __name__ == "__main__":
    main()
