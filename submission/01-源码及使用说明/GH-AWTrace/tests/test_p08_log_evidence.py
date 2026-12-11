"""P06 archive coverage, immutable packets and bounded display of redacted evidence."""
from datetime import datetime, timezone
from importlib.util import find_spec
import json
from pathlib import Path
import tempfile
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from ghawtrace.feature_pipeline import sha256_file
from ghawtrace.p08 import log_evidence as evidence

if find_spec("duckdb"):
    import duckdb


UTC = timezone.utc
T0 = datetime(2026, 8, 1, tzinfo=UTC)
T1 = datetime(2026, 8, 2, tzinfo=UTC)
T2 = datetime(2026, 8, 3, tzinfo=UTC)
FP_SCHEMA = pa.schema([
    ("repo_id", pa.int64()), ("run_id", pa.int64()), ("archive_count", pa.int32()),
    ("parsed_attempts", pa.int32()), ("eligible_lines", pa.int64()), ("available_at_utc", pa.timestamp("us", tz="UTC")),
    ("fp_retries", pa.float64()),
])
LINE_SCHEMA = pa.schema([
    ("repo_id", pa.int64()), ("run_id", pa.int64()), ("attempt", pa.int32()),
    ("member", pa.string()), ("line_no", pa.int64()), ("labels", pa.list_(pa.string())),
    ("redacted_excerpt", pa.string()), ("text", pa.string()),
])


def fingerprint(run=100, *, archives=2, parsed=2, eligible=40, signal=.25, seen=T1):
    return {"repo_id": 11, "run_id": run, "archive_count": archives, "parsed_attempts": parsed,
            "eligible_lines": eligible, "available_at_utc": seen, "fp_retries": signal}


def line(row=1, *, run=100, attempt=1, repo=11):
    return {"repo_id": repo, "run_id": run, "attempt": attempt, "member": "build/step.txt", "line_no": row,
            "labels": ["retries"], "text": "unredacted diagnostic source column",
            "redacted_excerpt": "upstream-scrubbed line"}


@unittest.skipUnless(find_spec("duckdb"), "requires P08 DuckDB")
class LogEvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        self.db = duckdb.connect(config={"threads": 2})
        self.addCleanup(self.db.close)
        self.db.execute("SET TimeZone='UTC'")
        self.db.execute("CREATE TABLE attempts(repo_id BIGINT,run_id BIGINT,attempt INTEGER,archive_bytes INTEGER)")
        self.db.executemany("INSERT INTO attempts VALUES (?,?,?,?)", [(11, 100, 1, 10), (11, 100, 2, 10),
                             (22, 101, 1, 0), (11, 102, 1, 10)])
        self.db.execute("CREATE TABLE scores(repo_id BIGINT,run_id BIGINT,created_at_utc TIMESTAMPTZ,score_at_utc TIMESTAMPTZ)")
        self.db.executemany("INSERT INTO scores VALUES (?,?,?,?)", [(11, 100, T0, T1), (22, 101, T0, None), (11, 102, T0, None)])
        self.sources = {"p01": "index", "p02": "clean", "p01_artifact_sha256": {"attempt_index.parquet": "1"*64}}

    def packet(self, fingerprints=None, lines=None, line_schema=LINE_SCHEMA, **overrides):
        sources = {}
        for name, rows, schema in [(evidence.FINGERPRINT_FILE, fingerprints if fingerprints is not None else [fingerprint()], FP_SCHEMA),
                                   (evidence.EVIDENCE_FILE, lines if lines is not None else [line()], line_schema)]:
            path = self.folder/name
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
            sources[name] = {"sha256": sha256_file(path), "bytes": path.stat().st_size, "rows": len(rows)}
        manifest = {"status": "success", "source_kind": "fixture", "feature_groups": {"retries": ["fp_retries"]},
                    "batch_id": "p06-1", "p01_batch": "index", "p02_batch": "clean",
                    "attempt_index_sha256": "1"*64, "outputs": sources, **overrides}
        (self.folder/"manifest.json").write_text(json.dumps(manifest))
        return manifest

    def attach(self):
        return evidence.attach(self.db, self.folder, self.sources)

    def get(self, run=100, **options):
        repo = 22 if run == 101 else 11
        results = self.db.execute("SELECT attempt FROM attempts WHERE repo_id=? AND run_id=? AND archive_bytes>0",
                                  [repo, run]).fetchall()
        return evidence.for_run(self.db, repo, run, [{"attempt": n} for n, in results], **options)

    def test_paged_attempt_locator_and_projected_redacted_column_only(self):
        original = "脱" * 600
        self.packet(lines=[line(3, attempt=2), {**line(2, attempt=2), "redacted_excerpt": original,
                                                "labels": ["retries", "free text outside signal dictionary"]}, line(1)])
        src = self.attach()
        self.assertEqual(src["manifest_sha256"], sha256_file(self.folder/"manifest.json"))
        result = self.get(attempt=2, limit=1)
        self.assertEqual((result["status"], result["positive_signals"], result["visibility_at_score"]),
                         ("evidence_available", ["fp_retries"], "visible"))
        self.assertEqual((result["evidence_count"], result["matching_count"], result["lines"][0]["line_no"]), (3, 2, 2))
        row = result["lines"][0]
        self.assertEqual((row["redacted_excerpt"], row["excerpt_truncated"], row["labels"]),
                         (original[:evidence.MAX_EXCERPT], True, ["retries"]))
        self.assertNotIn("unredacted diagnostic source column", json.dumps(result))
        self.assertEqual(self.get(attempt=2, offset=1, limit=1)["lines"][0]["line_no"], 3)
        self.assertEqual(self.get(101)["status"], "no_archive")
        self.assertEqual(self.get(102)["status"], "missing_fingerprint")
        with self.assertRaises(ValueError):
            self.get(attempt=4)

    def test_locator_without_excerpt_or_repo_stays_locatable(self):
        fields = ("run_id", "line_no", "member", "attempt", "text")
        minimal = pa.schema([LINE_SCHEMA.field(f) for f in fields])
        self.packet(line_schema=minimal)
        self.attach()
        row = self.get()["lines"][0]
        self.assertEqual(row["attempt"], 1)
        self.assertIsNone(row["redacted_excerpt"])
        self.assertEqual(row["labels"], [])
        self.assertNotIn("text", row)

    def test_statuses_and_visibility(self):
        scenarios = [
            (fingerprint(parsed=0, eligible=0, signal=None, seen=None), [], "unparsed", "unavailable"),
            (fingerprint(eligible=0, signal=None), [], "no_eligible_lines", "unavailable"),
            (fingerprint(signal=0), [], "no_match", "visible"),
            (fingerprint(parsed=1, signal=0), [], "partial_no_match", "visible"),
            (fingerprint(), [], "hit_without_evidence", "visible"),
            (fingerprint(signal=0), [line()], "context_only", "visible"),
            (fingerprint(eligible=0, signal=None), [line()], "context_without_usable_fingerprint", "unavailable"),
            (None, [line()], "evidence_without_fingerprint", "unavailable"),
            (fingerprint(seen=T2), [line()], "evidence_available", "after_score"),
        ]
        for fp, lines, status, visible in scenarios:
            with self.subTest(status=status):
                self.packet(fingerprints=[] if fp is None else [fp], lines=lines)
                self.attach()
                result = self.get()
                self.assertEqual((result["status"], result["visibility_at_score"]), (status, visible))
                self.db.execute("DROP TABLE p06_run_info")
                self.db.execute("DROP TABLE p06_evidence")
        self.packet(fingerprints=[fingerprint(run=102, archives=1, parsed=1)], lines=[])
        self.attach()
        self.assertEqual(self.get(102)["visibility_at_score"], "no_score_time")

    def test_provenance_and_artifact_corruption(self):
        for changed in ({"p02_batch": "stale"}, {"p01_batch": "other"}, {"attempt_index_sha256": "0"*64},
                        {"status": "incomplete"}, {"source_kind": "not declared"}):
            self.packet(**changed)
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                self.attach()
        manifest = self.packet()
        manifest["outputs"][evidence.FINGERPRINT_FILE]["rows"] += 1
        (self.folder/"manifest.json").write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "行数"):
            self.attach()
        self.packet()
        with (self.folder/evidence.FINGERPRINT_FILE).open("ab") as file:
            file.write(b"x")
        with self.assertRaisesRegex(ValueError, "与解析时的记录不同"):
            self.attach()

    def test_invalid_locations_are_rejected(self):
        for lines in ([line(0)], [line(), line()], [line(attempt=3)], [line(repo=22)], [line(repo=None)],
                      [line(run=101, repo=22)], [{**line(), "member": "x\x00y"}], [{**line(), "labels": [None]}]):
            self.packet(lines=lines)
            self.db.execute("BEGIN")
            with self.subTest(lines=lines), self.assertRaises(ValueError):
                self.attach()
            self.db.execute("ROLLBACK")

    def test_fingerprint_counts_and_types_are_bound_to_the_index(self):
        for rows in ([fingerprint(),fingerprint()], [fingerprint(archives=1)], [fingerprint(parsed=3)],
                     [fingerprint(parsed=0, eligible=1)], [fingerprint(eligible=0, signal=0)],
                     [fingerprint(signal=-1)], [fingerprint(signal=float("nan"))], [fingerprint(seen=None)]):
            self.packet(fingerprints=rows)
            self.db.execute("BEGIN")
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.attach()
            self.db.execute("ROLLBACK")

    def test_no_arbitrary_attached_files_or_mutable_parquet_views(self):
        self.packet()
        path = self.folder/evidence.FINGERPRINT_FILE
        with tempfile.TemporaryDirectory() as outside:
            moved = Path(outside)/"unrelated.parquet"
            path.rename(moved)
            path.symlink_to(moved)
            with self.assertRaisesRegex(ValueError, "缺少日志文件"):
                self.attach()
            path.unlink()
        self.packet()
        self.attach()
        # A live Explorer continues to read exactly the checked snapshot.
        (self.folder/evidence.EVIDENCE_FILE).write_bytes(b"changed")
        self.assertEqual(self.get()["lines"][0]["redacted_excerpt"], "upstream-scrubbed line")
