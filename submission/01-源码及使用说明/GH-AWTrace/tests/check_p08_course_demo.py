"""Verify the real paired explorer on the reference course data and a cluster replay."""
import argparse
from pathlib import Path
from tempfile import TemporaryDirectory

from ghawtrace.feature_pipeline import sha256_file, write_json
from .test_p08_advanced_demo import cli, displayed_evidence, open_app, read, read_page, result

DEMO = 33615349231
RUNS = (DEMO, 29189310525, 16963156550, 17621116514)


def batches(config):
    return {key: (config.parent / value).resolve() for key, value in read(config).items() if key in ("p06", "p07")}


def check(reference, replay, output):
    refs, actual = batches(reference), batches(replay)
    compared = {}
    for stage in ("p06", "p07"):
        left, right = (read(folder[stage] / "manifest.json") for folder in (refs, actual))
        assert left["batch_id"] != right["batch_id"] and left["outputs"] == right["outputs"]
        compared[stage] = {}
        for name, spec in left["outputs"].items():
            assert sha256_file(refs[stage] / name) == sha256_file(actual[stage] / name) == spec["sha256"]
            compared[stage][name] = spec
    options = [v for run_id in RUNS for v in ("--run-id", run_id)]
    ref, observed = (result(cli("query", "--config", config, *options, "--evidence-limit", 1))
                     for config in (reference, replay))
    assert ref["sources"]["p02"] != observed["sources"]["p02"]
    assert observed["sources"]["p06"]["source_kind"] == observed["sources"]["p07"]["source_kind"] == "course"
    for old, new in zip(ref["cases"], observed["cases"], strict=True):
        assert all(old[k] == new[k] for k in ("run_id", "weeks", "alarms", "score", "evidence_status",
                                              "attempts", "model_ranking", "log_evidence"))
    hit, quiet, skipped, isolated = observed["cases"]
    rank = hit["model_ranking"]
    assert (rank["structured_rank"], rank["joint_rank"], rank["rank_change"]) == (797, 5, 792)
    assert quiet["evidence_status"] == "no_match" and len(quiet["attempts"]) == 4
    assert skipped["model_ranking"]["status"] == "outside_cohort" and skipped["evidence_status"] == "no_archive"
    assert isolated["alarms"] == 0 and isolated["prototype"]["id"] == -1
    assert hit["log_evidence"]["matching_count"] == 149
    line, = hit["log_evidence"]["lines"]
    assert (line["member"], line["line_no"], line["labels"]) == ("4_agent.txt", 1748, ["internal_retry"])

    with TemporaryDirectory() as temp:
        target = Path(temp) / "mixed.json"
        refused = cli("configure", "--from-config", replay, "--p06", refs["p06"], "--p07", refs["p07"], "--output", target)
        assert refused.returncode and not target.exists() and "P06" in refused.stderr

    app = open_app(replay.resolve())
    read_page(app, DEMO)
    metrics = {m.label: m.value for m in app.metric}
    assert [metrics[k] for k in ("结构化排名", "联合排名", "排名变化")] == ["797", "5", "升 792 位"]
    next(s for s in app.selectbox if s.label == "证据 attempt").set_value(1).run()
    first = displayed_evidence(app)[0]
    assert (first["成员文件"], first["原始行号"], first["脱敏摘录"]) == (line["member"], line["line_no"], line["redacted_excerpt"])
    assert not app.exception and not app.error
    read_page(app, 16963156550)
    assert not displayed_evidence(app) and any("未进入" in m.value for m in app.info)
    read_page(app, 17621116514)
    assert any("没有达到检测阈值" in m.value for m in app.info)
    write_json(output, {
        "status": "success", "task": ["P08-T01", "P08-T02", "P08-T03"],
        "reference_batches": {s: ref["sources"][s]["batch_id"] for s in ("p06", "p07")},
        "cluster_batches": observed["sources"], "matching_outputs": compared,
        "cases": observed["cases"], "wrong_base_rejected": True, "independent_human_review": False,
        "page_checks": ["paired_ranks", "rank_change", "attempt_1_locator_and_excerpt", "no_archive", "no_alarm"],
    })


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("reference", "replay", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    check(args.reference, args.replay, args.output)
