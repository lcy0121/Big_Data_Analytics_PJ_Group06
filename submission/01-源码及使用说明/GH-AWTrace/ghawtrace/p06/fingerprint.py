"""Extract conservative, line-level fingerprint signals from indexed attempts."""

import argparse
from collections import Counter
from dataclasses import asdict
import json
from pathlib import Path
import re
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from ..inputs import ATTEMPT_INDEX_SCHEMA
from ..pipeline import sha256_file, write_json
from .parse_logs import (
    DEFAULT_LIMITS, PARSE_SCHEMA, PARSER_VERSION, ParseLimits, add_limit_arguments, parse_index,
)


RULE_VERSION = "2"
GROUPS = ("tool_denial", "provider_error", "internal_retry", "incomplete_report")
FEATURE_GROUPS = {
    group: [f"fp_{group}_count", f"fp_{group}_per_100_lines"] for group in GROUPS
}
ATTEMPT_SCHEMA = pa.schema([
    *PARSE_SCHEMA,
    *(field for group in GROUPS for field in (
        pa.field(f"fp_{group}_count", pa.int64()),
        pa.field(f"fp_{group}_per_100_lines", pa.float64()),
    )),
])
EVIDENCE_SCHEMA = pa.schema([
    pa.field("repo_id", pa.int64(), nullable=False),
    pa.field("run_id", pa.int64(), nullable=False),
    pa.field("attempt", pa.int32(), nullable=False),
    pa.field("member", pa.string(), nullable=False),
    pa.field("line_no", pa.int64(), nullable=False),
    pa.field("labels", pa.list_(pa.string()), nullable=False),
    pa.field("redacted_excerpt", pa.string(), nullable=False),
])

ACTIONS_TIMESTAMP = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)Z\s+")
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
FENCE = re.compile(r"^(\x60{3,}|~{3,})(.*)$")
ENGINE = r"\[(?:claude|copilot|codex)-[a-z0-9-]+\]\s+(?:\d{4}-\d\d-\d\dT[\d:.]+Z?\s+)?"
GATEWAY = r"\[[a-z0-9-]*gh-aw-[a-z0-9-]+\]\s+"
ERROR_STATUS = r"(?:429|5(?:00|02|03|04|29))"
TEXT_RULES = (
    ("internal_retry", r"\[info\]\s+Retry attempt \d+/\d+\b",
     "Retry attempt [numbers redacted]"),
    ("internal_retry", ENGINE + r"retry \d+/\d+:\s+[^:]{0,140}\bbefore\b[^:]{0,60}\battempt\b",
     "retry [numbers redacted]: [details redacted] before [details redacted] attempt"),
    ("internal_retry", GATEWAY + r"Retrying request\b",
     "Retrying request [request details redacted]"),
    ("provider_error", GATEWAY + r'HTTP Request:\s+(?:POST|GET)\s+\S+\s+"HTTP/\d(?:\.\d)?\s+('
     + ERROR_STATUS + r')\b', "HTTP Request: [destination redacted] HTTP [error status]"),
    ("tool_denial", r"└\s+Command blocked:\s+\S",
     "Command blocked: [command and reason redacted]"),
    ("tool_denial", ENGINE + r"(?:tool(?: call)? denied|tool(?: call)? rejected by policy)\b",
     "Tool call denied by runtime policy [details redacted]"),
    ("incomplete_report", ENGINE + r"attempt \d+:\s+no output produced\b",
     "attempt [number redacted]: no output produced"),
    ("incomplete_report", ENGINE + r"(?:attempt \d+:\s+)?(?:final report (?:missing|not generated)|no final report(?: produced)?)\b",
     "Final report missing [details redacted]"),
)
TEXT_RULES = tuple((group, re.compile(pattern, re.I), excerpt)
                   for group, pattern, excerpt in TEXT_RULES)
PROVIDER_TYPES = frozenset({
    "rate_limit_error", "overloaded_error", "api_error", "service_unavailable",
    "server_error", "authentication_error",
})
DENIAL_CODES = frozenset({"permission_denied", "tool_denied", "policy_denied"})


def structured_matches(text):
    """Inspect only explicit event metadata, never message or tool argument text."""
    try:
        event = json.loads(text)
    except (ValueError, RecursionError):
        return {}
    if not isinstance(event, dict) or event.get("role") in ("assistant", "user", "system"):
        return {}
    kind = event.get("type")
    if kind == "error":
        error = event.get("error")
        error_type = error.get("type") if isinstance(error, dict) else None
        if isinstance(error_type, str) and error_type in PROVIDER_TYPES:
            return {"provider_error": f"Structured error: type={error_type} [details redacted]"}
    if kind == "tool.execution_complete":
        data = event.get("data")
        if isinstance(data, dict) and data.get("success") is False:
            error = data.get("error")
            code = error.get("code") if isinstance(error, dict) else None
            if isinstance(code, str) and code in DENIAL_CODES:
                return {"tool_denial": f"Tool execution failed: code={code} [details redacted]"}
    return {}


def collect_fingerprint(lines):
    """Collect counts and safe evidence for a fully decoded attempt."""
    eligible_lines = 0
    counts = Counter()
    evidence = []
    fence = None
    current_member = None
    latest_stamp = ""
    for line in lines:
        eligible_lines += 1
        if line.member != current_member:
            current_member, fence = line.member, None
        text = ANSI.sub("", line.text) if "\x1b[" in line.text else line.text
        stamp = ACTIONS_TIMESTAMP.match(text)
        if stamp:
            latest_stamp = max(latest_stamp, stamp[1])
            text = text[stamp.end():]
        text = text.lstrip()
        marker = FENCE.fullmatch(text)
        if fence is not None:
            if marker and marker[1][0] == fence[0] and len(marker[1]) >= len(fence) and not marker[2].strip():
                fence = None
            continue
        if marker and (marker[1][0] == "~" or "\x60" not in marker[2]):
            fence = marker[1]
            continue

        matches = {}
        if text.startswith("{"):
            matches = structured_matches(text)
        elif text.startswith(("[", "└")):
            for group, pattern, excerpt in TEXT_RULES:
                match = pattern.match(text)
                if match and group not in matches:
                    matches[group] = excerpt
                    if group == "provider_error" and match.lastindex:
                        matches[group] = excerpt.replace("[error status]", match[1])
        if matches:
            counts.update(matches.keys())
            labels = [group for group in GROUPS if group in matches]
            evidence.append({
                "member": line.member, "line_no": line.line_no, "labels": labels,
                "redacted_excerpt": " | ".join(matches[group] for group in labels),
            })
    fields = {}
    for group in GROUPS:
        fields[f"fp_{group}_count"] = counts[group]
        fields[f"fp_{group}_per_100_lines"] = (
            100.0 * counts[group] / eligible_lines if eligible_lines else None
        )
    return eligible_lines, {**fields, "_evidence": evidence, "_latest_log_utc": latest_stamp + "Z" if latest_stamp else None}


def export_sample(index, input_root, output, *, limits=DEFAULT_LIMITS):
    index, input_root, output = (p.resolve() for p in (index, input_root, output))
    if not input_root.is_dir():
        raise ValueError("Input root must be an existing P01 input directory")
    if output.is_relative_to(input_root) or output.is_relative_to(index.parent):
        raise ValueError("Output must be outside the P01 input and batch directories")
    if output.exists():
        raise FileExistsError(f"Choose a new output directory: {output}")

    digest = sha256_file(index)
    fingerprints = []
    evidence = []
    rows = pq.read_table(index, schema=ATTEMPT_INDEX_SCHEMA).to_pylist()
    for fingerprint in parse_index(rows, input_root, collect=collect_fingerprint, limits=limits):
        key = {field: fingerprint[field] for field in ("repo_id", "run_id", "attempt")}
        evidence.extend({**key, **line} for line in fingerprint.pop("_evidence", []))
        fingerprint.pop("_latest_log_utc", None)
        fingerprints.append(fingerprint)
    fingerprints.sort(key=lambda row: (row["run_id"], row["attempt"]))
    evidence.sort(key=lambda row: (row["run_id"], row["attempt"], row["member"], row["line_no"]))

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".p06-t02-", dir=output.parent) as temporary:
        staging = Path(temporary)
        outputs = {}
        for name, schema, records in (
            ("attempt_fingerprint.parquet", ATTEMPT_SCHEMA, fingerprints),
            ("log_evidence.parquet", EVIDENCE_SCHEMA, evidence),
        ):
            path = staging / name
            pq.write_table(pa.Table.from_pylist(records, schema=schema), path)
            outputs[name] = {"rows": len(records), "bytes": path.stat().st_size,
                             "sha256": sha256_file(path)}
        manifest = {
            "status": "success", "stage": "p06-t02",
            "attempt_index_sha256": digest, "parser_version": PARSER_VERSION,
            "rule_version": RULE_VERSION, "parse_limits": asdict(limits),
            "feature_groups": FEATURE_GROUPS, "outputs": outputs,
            "parse_status_counts": dict(Counter(row["parse_status"] for row in fingerprints)),
            "signal_counts": {
                group: sum(row.get(f"fp_{group}_count", 0) for row in fingerprints) for group in GROUPS
            },
        }
        write_json(staging / "manifest.json", manifest)
        staging.rename(output)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--attempt-index", type=Path, required=True)
    parser.add_argument("--input-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    add_limit_arguments(parser)
    args = parser.parse_args()
    limits = ParseLimits(args.max_line_bytes, args.max_attempt_bytes, args.max_members)
    manifest = export_sample(args.attempt_index, args.input_root, args.output_dir, limits=limits)
    print(json.dumps(manifest, sort_keys=True))


if __name__ == "__main__":
    main()
