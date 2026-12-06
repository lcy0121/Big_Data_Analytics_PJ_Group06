"""Export the reviewer's cases, redacted excerpts and blank verdicts in one ZIP."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from ghawtrace.feature_pipeline import sha256_file
from .review import checked_table, digest, projected_rows, read_json, read_rows

GUIDE = """请独立判读每个案例。cases.jsonl 列运行与原始行定位，evidence.jsonl 按相同案例及定位顺序给出脱敏摘录。
摘录是按规则脱敏的片段，所在运行的业务上下文可能缺失。无可定位行或证据无法支持判断时填 insufficient_evidence。
在 verdicts.template.jsonl 的副本中逐行填写 verdict 和 locator_numbers，保留已有标识和全部案例。
supported_anomaly 表示证据支持异常，ordinary_context 表示证据支持正常上下文。这两类均须引用本案例从 1 起的定位序号。
insufficient_evidence 允许留空序号数组。请只看本包中的材料，完成后将回填文件、实际判读人姓名及是否独立盲判的确认交给协调人。
"""


def export(review, evidence, output):
    report = read_json(review / "manifest.json")
    identity = {k: v for k, v in report.items() if k not in ("batch_id", "formal_acceptance", "outputs", "coverage")}
    if report["status"] != "awaiting_blind_review" or "p07-review-" + digest(identity) != report["batch_id"]:
        raise ValueError("Expected an intact review batch ready for adjudication")
    manifest = read_json(evidence / "manifest.json")
    if (manifest["batch_id"] != report["p06_batch"] or manifest["status"] != "success" or
            manifest["source_kind"] != report["source_kind"] or
            manifest["outputs"]["log_evidence.parquet"]["sha256"] != report["evidence_sha256"]):
        raise ValueError("P06 evidence differs from the reviewed batch")
    table = checked_table(evidence, manifest, "log_evidence.parquet")
    names = ("cases.jsonl", "verdicts.template.jsonl")
    for name in names:
        if sha256_file(review / "blind" / name) != report["outputs"]["blind/" + name]:
            raise ValueError(f"Blind input changed: {name}")
    cases = read_rows(review / "blind/cases.jsonl")
    if digest([cases, read_rows(review / "private/key.jsonl")]) != report["packet_sha256"]:
        raise ValueError("Blind cases differ from the original sample")
    expected_template = [{"review_batch": report["batch_id"], "case_id": case["case_id"], "run_id": case["run_id"],
                          "verdict": "", "locator_numbers": []} for case in cases]
    if read_rows(review / "blind/verdicts.template.jsonl") != expected_template:
        raise ValueError("Expected the original blank verdict template")
    rows = []
    wanted = {}
    for case in cases:
        excerpts = []
        for number, loc in enumerate(case["locators"], 1):
            key = (case["repo_id"], case["run_id"], loc["attempt"], loc["member"], loc["line_no"])
            item = {"locator_number": number, **loc}
            wanted[key] = item
            excerpts.append(item)
        rows.append({"case_id": case["case_id"], "run_id": case["run_id"], "excerpts": excerpts})
    keys = ("repo_id", "run_id", "attempt", "member", "line_no")
    for line in projected_rows(table, (*keys, "redacted_excerpt")):
        key = tuple(line[k] for k in keys)
        if key in wanted:
            wanted.pop(key)["redacted_excerpt"] = line["redacted_excerpt"]
    if wanted:
        raise ValueError("A blind locator has no matching P06 row")
    files = {name: (review / "blind" / name).read_bytes() for name in names}
    files["evidence.jsonl"] = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode()
    files["判读说明.txt"] = GUIDE.encode()
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        tmp = Path(temp) / "packet.zip"
        with ZipFile(tmp, "w") as archive:
            for name, content in files.items():
                archive.writestr(ZipInfo(name), content, compress_type=ZIP_DEFLATED)
        try:
            output.hardlink_to(tmp)
        except FileExistsError:
            if sha256_file(output) != sha256_file(tmp):
                raise ValueError("Output already holds a different packet") from None
    return {"review_batch": report["batch_id"], "cases": len(rows),
            "excerpt_rows": sum(len(r["excerpts"]) for r in rows), "sha256": sha256_file(output)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("review-dir", "evidence-dir", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(export(args.review_dir, args.evidence_dir, args.output)))
