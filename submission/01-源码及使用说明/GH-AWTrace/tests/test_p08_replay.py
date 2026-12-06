from argparse import Namespace
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from ghawtrace.p08.replay import Replay


class ReplayDirectoryTests(TestCase):
    def test_competing_callers_cannot_claim_the_same_empty_directory(self):
        with TemporaryDirectory() as path:
            root = Path(path)
            for name in ("runs", "logs", "output"):
                (root / name).mkdir()
            source = root / "input"
            source.mkdir()
            for name in ("runs", "logs"):
                (source / name).symlink_to(root / name)
            args = Namespace(source=source, output=root / "output", node="node1", control=None)
            receipt = root / "output/replay.json"
            with patch.object(Path, "iterdir", return_value=iter(())):
                Replay(args)
                first = receipt.read_bytes()
                with self.assertRaises(FileExistsError):
                    Replay(args)
            self.assertEqual(receipt.read_bytes(), first)
            self.assertEqual(json.loads(first)["status"], "running")

    def test_refuses_output_inside_the_actual_raw_shard_directory(self):
        with TemporaryDirectory() as path:
            root = Path(path)
            source = root / "source"
            source.mkdir()
            (source / "logs").mkdir()
            shards = root / "teacher-runs"
            shards.mkdir()
            (source / "runs").symlink_to(shards)
            target = shards / "output"
            with self.assertRaisesRegex(ValueError, "outside"):
                Replay(Namespace(source=source, output=target, node="node1", control=None))
            self.assertFalse(target.exists())
