from __future__ import annotations

import copy
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parent))
import recoverable_pair_transaction as pair_transaction  # noqa: E402


VALIDATION_ROOT = Path(__file__).resolve().parent
HARD_EXIT = 73
PHASES = (
    "prepared-journal-write",
    "prepared",
    "partial-new",
    "committing-journal-write",
    "committing",
    "partial-backup",
    "first-backup",
    "first-install",
    "second-install",
    "committed-journal-write",
    "committed",
    "cleanup",
)
FORWARD_PHASES = {"second-install", "committed-journal-write", "committed", "cleanup"}
NO_JOURNAL_PHASES = {"prepared-journal-write"}


CHILD = r'''
import hashlib
import json
import os
import sys
from pathlib import Path

validation_root = Path(sys.argv[1])
kind = sys.argv[2]
root = Path(sys.argv[3])
phase = sys.argv[4]
sys.path.insert(0, str(validation_root))
import recoverable_pair_transaction as transaction

real_write_journal = transaction._write_journal
real_write_file = transaction._write_file
real_copy = transaction._copy_exact
real_replace = transaction._replace
real_unlink = transaction._unlink

def write_journal(tx_root, path, journal):
    real_write_journal(tx_root, path, journal)
    if phase == journal.get("phase"):
        os._exit(73)

write_calls = 0
def write_file(path, payload):
    global write_calls
    write_calls += 1
    if phase == "partial-new" and write_calls == 1:
        with path.open("xb") as handle:
            handle.write(payload[:max(1, len(payload) // 2)])
            handle.flush()
            os.fsync(handle.fileno())
        os._exit(73)
    real_write_file(path, payload)

copy_calls = 0
def copy_exact(source, destination, staging, expected):
    global copy_calls
    copy_calls += 1
    if phase == "partial-backup" and copy_calls == 1:
        payload = source.read_bytes()
        with staging.open("xb") as handle:
            handle.write(payload[:max(1, len(payload) // 2)])
            handle.flush()
            os.fsync(handle.fileno())
        os._exit(73)
    real_copy(source, destination, staging, expected)
    if phase == "first-backup" and copy_calls == 1:
        os._exit(73)

journal_replace_calls = 0
def replace(source, destination):
    global journal_replace_calls
    source = Path(source)
    destination = Path(destination)
    if source.name.endswith(".writing"):
        journal_replace_calls += 1
        expected_call = {
            "prepared-journal-write": 1,
            "committing-journal-write": 2,
            "committed-journal-write": 3,
        }.get(phase)
        if expected_call == journal_replace_calls:
            os._exit(73)
    real_replace(source, destination)
    if source.name.endswith(".pair-new"):
        if phase == "first-install" and destination.resolve() == first.resolve():
            os._exit(73)
        if phase == "second-install" and destination.resolve() == second.resolve():
            os._exit(73)

cleanup_killed = False
def unlink(path):
    global cleanup_killed
    real_unlink(path)
    if phase == "cleanup" and not cleanup_killed and Path(path).name.endswith(".pair-old"):
        cleanup_killed = True
        os._exit(73)

transaction._write_journal = write_journal
transaction._write_file = write_file
transaction._copy_exact = copy_exact
transaction._replace = replace
transaction._unlink = unlink

if kind == "canonicalizer":
    import post_publish_history_canonicalizer as caller
    first = root / "validation/reports/post_publish_history_canonicalization.json"
    second = root / "public/data/history/index.json"
    caller._atomic_publish_pair(
        root,
        second,
        b"new-canonical-index\n",
        first,
        b"new-canonical-report\n",
        transaction.file_fingerprint(second),
    )
elif kind == "assessment":
    import assess_full_trade_dataset as caller
    first = root / "validation/reports/full_trade_assessment_manifest.json"
    second = root / "validation/staging/trades-all.assessed.json"
    result = {
        "status": "passed",
        "candidate": {"fixture": "new-assessment-output"},
        "manifest": {"schemaVersion": "fixture", "status": "complete"},
    }
    caller.write_outputs_if_passed(result, second, first, root=root)
elif kind == "publisher":
    import publish_assessed_trade_dataset as caller
    first = root / "validation/reports/publish_assessed_trade_dataset.json"
    second = root / "src/data/trades-all.json"
    paths = caller.PublishPaths(
        root=root,
        source=root / "unused-source.json",
        index=root / "unused-index.json",
        plan=root / "unused-plan.json",
        candidate=root / "unused-candidate.json",
        manifest=root / "unused-manifest.json",
        destination=second,
        report=first,
    )
    caller._atomic_publish_pair(
        paths,
        b"new-published-dataset\n",
        {"schemaVersion": "fixture", "status": "passed", "published": True},
    )
else:
    raise AssertionError(kind)
'''


RECOVERY_CHILD = r'''
import os
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
import recoverable_pair_transaction as transaction

root = Path(sys.argv[2])
journal = Path(sys.argv[3])
first = Path(sys.argv[4])
second = Path(sys.argv[5])
phase = sys.argv[6]
real_copy = transaction._copy_exact
real_unlink = transaction._unlink

copy_calls = 0
def copy_exact(source, destination, staging, expected):
    global copy_calls
    copy_calls += 1
    if copy_calls == 1 and phase == "rollback-partial-copy":
        payload = Path(source).read_bytes()
        with Path(staging).open("xb") as handle:
            handle.write(payload[:max(1, len(payload) // 2)])
            handle.flush()
            os.fsync(handle.fileno())
        os._exit(74)
    real_copy(source, destination, staging, expected)
    if copy_calls == 1 and phase == "rollback-install":
        os._exit(74)

def unlink(path):
    real_unlink(path)
    path = Path(path)
    if phase == "rollback-cleanup" and path.name.endswith(".pair-old"):
        os._exit(74)
    if phase == "rollback-journal" and path.resolve() == journal.resolve():
        os._exit(74)

transaction._copy_exact = copy_exact
transaction._unlink = unlink
transaction.recover_pair(
    root=root,
    journal_path=journal,
    first_path=first,
    second_path=second,
)
'''


class RecoverablePairTransactionTests(unittest.TestCase):
    def _paths(self, root: Path, kind: str) -> tuple[Path, Path, Path]:
        if kind == "canonicalizer":
            return (
                root / "validation/reports/post_publish_history_canonicalization.json",
                root / "public/data/history/index.json",
                root / "validation/reports/.post-publish-history-canonicalization.transaction.json",
            )
        if kind == "assessment":
            return (
                root / "validation/reports/full_trade_assessment_manifest.json",
                root / "validation/staging/trades-all.assessed.json",
                root / "validation/reports/.full-trade-assessment.transaction.json",
            )
        if kind == "publisher":
            return (
                root / "validation/reports/publish_assessed_trade_dataset.json",
                root / "src/data/trades-all.json",
                root / "validation/reports/.assessed-trade-frontend-publish.transaction.json",
            )
        raise AssertionError(kind)

    def _new_pair(self, kind: str, first: Path, second: Path) -> tuple[bytes, bytes]:
        if kind == "canonicalizer":
            return b"new-canonical-report\n", b"new-canonical-index\n"
        if kind == "publisher":
            report = {"schemaVersion": "fixture", "status": "passed", "published": True}
            return (
                (json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8"),
                b"new-published-dataset\n",
            )
        candidate = {"fixture": "new-assessment-output"}
        output = (json.dumps(candidate, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")
        manifest = {"schemaVersion": "fixture", "status": "complete"}
        manifest["output"] = str(second.resolve())
        manifest["outputSha256"] = hashlib.sha256(output).hexdigest()
        manifest["outputByteLength"] = len(output)
        return (
            (json.dumps(manifest, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8"),
            output,
        )

    def _exercise(self, kind: str) -> None:
        for phase in PHASES:
            with self.subTest(kind=kind, phase=phase), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                first, second, journal = self._paths(root, kind)
                first.parent.mkdir(parents=True, exist_ok=True)
                second.parent.mkdir(parents=True, exist_ok=True)
                old_pair = (f"old-{kind}-first\n".encode(), f"old-{kind}-second\n".encode())
                first.write_bytes(old_pair[0])
                second.write_bytes(old_pair[1])
                new_pair = self._new_pair(kind, first, second)

                completed = subprocess.run(
                    [
                        sys.executable,
                        "-c",
                        CHILD,
                        str(VALIDATION_ROOT),
                        kind,
                        str(root),
                        phase,
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(
                    completed.returncode,
                    HARD_EXIT,
                    f"child did not hit {kind}/{phase}: {completed.stdout}\n{completed.stderr}",
                )
                recovered = pair_transaction.recover_pair(
                    root=root,
                    journal_path=journal,
                    first_path=first,
                    second_path=second,
                )
                expected = new_pair if phase in FORWARD_PHASES else old_pair
                self.assertEqual((first.read_bytes(), second.read_bytes()), expected)
                expected_recovery = (
                    "forward"
                    if phase in FORWARD_PHASES
                    else "none"
                    if phase in NO_JOURNAL_PHASES
                    else "rollback"
                )
                self.assertEqual(recovered, expected_recovery)
                self.assertFalse(journal.exists())
                self.assertFalse(
                    journal.with_name(f".{journal.name}.writing").exists()
                )
                leftovers = [path for path in root.rglob("*") if ".pair-" in path.name]
                self.assertEqual(leftovers, [])

    def test_canonicalizer_pair_survives_hard_exit_at_every_phase(self) -> None:
        self._exercise("canonicalizer")

    def test_assessment_pair_survives_hard_exit_at_every_phase(self) -> None:
        self._exercise("assessment")

    def test_publisher_pair_survives_hard_exit_at_every_phase(self) -> None:
        self._exercise("publisher")

    def test_expected_current_mismatch_writes_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = root / "first.json"
            second = root / "second.json"
            journal = root / ".pair.transaction.json"
            first.write_bytes(b"old-first")
            second.write_bytes(b"old-second")
            with self.assertRaisesRegex(
                pair_transaction.PairTransactionError,
                "authorized current bytes",
            ):
                pair_transaction.publish_pair(
                    root=root,
                    journal_path=journal,
                    first_path=first,
                    first_payload=b"new-first",
                    second_path=second,
                    second_payload=b"new-second",
                    transaction_name="fixture",
                    second_expected_current={"byteLength": 1, "sha256": "0" * 64},
                )
            self.assertEqual(first.read_bytes(), b"old-first")
            self.assertEqual(second.read_bytes(), b"old-second")
            self.assertFalse(journal.exists())
            self.assertEqual([path for path in root.iterdir() if ".pair-" in path.name], [])

    def test_rollback_recovery_is_restartable_after_its_own_hard_exit(self) -> None:
        phases = (
            "rollback-partial-copy",
            "rollback-install",
            "rollback-cleanup",
            "rollback-journal",
        )
        for phase in phases:
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                first, second, journal = self._paths(root, "canonicalizer")
                first.parent.mkdir(parents=True, exist_ok=True)
                second.parent.mkdir(parents=True, exist_ok=True)
                old_pair = (b"old-first\n", b"old-second\n")
                first.write_bytes(old_pair[0])
                second.write_bytes(old_pair[1])
                interrupted = subprocess.run(
                    [
                        sys.executable,
                        "-c",
                        CHILD,
                        str(VALIDATION_ROOT),
                        "canonicalizer",
                        str(root),
                        "first-install",
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(interrupted.returncode, HARD_EXIT)
                recovery = subprocess.run(
                    [
                        sys.executable,
                        "-c",
                        RECOVERY_CHILD,
                        str(VALIDATION_ROOT),
                        str(root),
                        str(journal),
                        str(first),
                        str(second),
                        phase,
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(
                    recovery.returncode,
                    74,
                    f"recovery did not hit {phase}: {recovery.stdout}\n{recovery.stderr}",
                )
                pair_transaction.recover_pair(
                    root=root,
                    journal_path=journal,
                    first_path=first,
                    second_path=second,
                )
                self.assertEqual((first.read_bytes(), second.read_bytes()), old_pair)
                self.assertFalse(journal.exists())
                self.assertFalse(
                    journal.with_name(f".{journal.name}.writing").exists()
                )
                self.assertEqual(
                    [path for path in root.rglob("*") if ".pair-" in path.name],
                    [],
                )

    def test_escape_and_reparse_redirection_fail_before_any_write(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            parent = Path(temporary)
            root = parent / "root"
            outside = parent / "outside"
            root.mkdir()
            outside.mkdir()
            second = root / "second.json"
            second.write_bytes(b"old-second")
            escaped = outside / "first.json"
            with self.assertRaisesRegex(
                pair_transaction.PairTransactionError,
                "escapes transaction root",
            ):
                pair_transaction.publish_pair(
                    root=root,
                    journal_path=root / ".pair.transaction.json",
                    first_path=escaped,
                    first_payload=b"new-first",
                    second_path=second,
                    second_payload=b"new-second",
                    transaction_name="escape-fixture",
                )
            self.assertFalse(escaped.exists())
            self.assertEqual(second.read_bytes(), b"old-second")

            link = root / "redirect"
            try:
                link.symlink_to(outside, target_is_directory=True)
            except OSError:
                return
            outside_target = outside / "redirected.json"
            with self.assertRaisesRegex(
                pair_transaction.PairTransactionError,
                "reparse point",
            ):
                pair_transaction.publish_pair(
                    root=root,
                    journal_path=root / ".pair.transaction.json",
                    first_path=link / "redirected.json",
                    first_payload=b"new-first",
                    second_path=second,
                    second_payload=b"new-second",
                    transaction_name="reparse-fixture",
                )
            self.assertFalse(outside_target.exists())
            self.assertEqual(second.read_bytes(), b"old-second")


if __name__ == "__main__":
    unittest.main()
