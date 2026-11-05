from __future__ import annotations

import copy
import hashlib
import json
import os
import unittest
from contextlib import ExitStack, contextmanager
from pathlib import Path
from unittest.mock import patch

from validation import bootstrap_full_history as bootstrap
from validation import test_bootstrap_full_history as legacy


class BootstrapStablePublishTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fixture = legacy.BootstrapTransactionTests(
            methodName="test_apply_publishes_complete_sha_bound_1m_and_index"
        )
        self.fixture.setUp()
        self.root = self.fixture.root
        self.staged = self.root / "stage/ACE/1m.json"
        self.rows = [
            {
                "time": minute * 60,
                "open": 1,
                "high": 2,
                "low": 1,
                "close": 1.5,
                "volume": 3,
            }
            for minute in (1, 2, 3)
        ]
        legacy.write_json(self.staged, self.rows)
        legacy.write_json(
            self.fixture.plan_path, self.fixture.plan(self.staged)
        )
        self.formal_history = self.root / "public/data/history/ACE/1m.json"
        self.index_before = self.fixture.index_path.read_bytes()

    def tearDown(self) -> None:
        self.fixture.tearDown()

    def assert_no_formal_publish(self) -> None:
        self.assertFalse(self.formal_history.exists())
        self.assertEqual(self.fixture.index_path.read_bytes(), self.index_before)
        self.assertFalse(self.fixture.report_path.exists())

    def patched(self) -> ExitStack:
        stack = ExitStack()
        stack.enter_context(self.fixture.patched())
        stack.enter_context(patch.multiple(
            bootstrap,
            ROOT=self.root,
            TRADES_PATH=self.fixture.trades_path,
            INDEX_PATH=self.fixture.index_path,
            JOURNAL_PATH=self.fixture.journal_path,
        ))
        return stack

    def test_publish_copy_is_never_a_hardlink(self) -> None:
        with self.patched(), patch.object(
            bootstrap.os,
            "link",
            side_effect=AssertionError("bootstrap publish must never hardlink"),
        ) as link:
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        link.assert_not_called()
        self.assertFalse(self.formal_history.samefile(self.staged))
        self.assertEqual(json.loads(self.formal_history.read_text()), self.rows)

    def test_explicit_authorized_plan_sha_is_checked_on_the_stable_read_bytes(self) -> None:
        with (
            self.patched(),
            self.assertRaisesRegex(
                bootstrap.ApplyPlanError,
                "explicitly authorized SHA-256",
            ),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path,
                self.fixture.report_path,
                expected_plan_sha256="0" * 64,
            )
        self.assert_no_formal_publish()

    def test_source_replacement_during_private_copy_writes_no_formal_bytes(self) -> None:
        attacker = self.staged.with_name("attacker.json")
        legacy.write_json(attacker, [self.rows[0]])
        original_open = bootstrap._stable_open_regular
        raced = False

        @contextmanager
        def racing_open(path_value, root, label):
            nonlocal raced
            with original_open(path_value, root, label) as opened:
                yield opened
                if not raced and label.startswith("bootstrap copy source"):
                    raced = True
                    os.replace(attacker, self.staged)

        with (
            self.patched(),
            patch.object(bootstrap, "_stable_open_regular", racing_open),
            self.assertRaisesRegex(
                bootstrap.ApplyPlanError, "stable-copy contract failed"
            ),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        self.assertTrue(raced)
        self.assert_no_formal_publish()

    def test_staged_symlink_or_reparse_leaf_is_rejected_before_formal_write(self) -> None:
        target = self.staged.with_name("real-history.json")
        self.staged.replace(target)
        try:
            os.symlink(target, self.staged)
        except OSError as error:
            self.skipTest(f"symlink creation is unavailable: {error}")
        with (
            self.patched(),
            self.assertRaisesRegex(
                bootstrap.ApplyPlanError, "symlink/reparse|stable-copy contract"
            ),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        self.assert_no_formal_publish()

    def test_private_temp_tamper_at_commit_boundary_writes_no_formal_bytes(self) -> None:
        original_commit = bootstrap.commit_apply_files

        def tamper(replacements, *args, **kwargs):
            Path(replacements[0][1]).write_bytes(b"[]")
            return original_commit(replacements, *args, **kwargs)

        with (
            self.patched(),
            patch.object(bootstrap, "commit_apply_files", side_effect=tamper),
            self.assertRaisesRegex(
                (bootstrap.ApplyPlanError, ValueError), "SHA-256 drifted"
            ),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        self.assert_no_formal_publish()
        self.assertFalse(self.fixture.journal_path.exists())

    def test_malicious_journal_cannot_target_an_unrelated_workspace_file(self) -> None:
        with self.patched():
            plan_snapshot = bootstrap._stable_read_json(
                self.fixture.plan_path, self.root, "test plan"
            )
            index_snapshot = bootstrap._stable_read_json(
                self.fixture.index_path, self.root, "test index"
            )
            permission = bootstrap._build_apply_permission(
                plan_snapshot.value,
                plan_snapshot.file,
                index_snapshot.file,
                self.fixture.report_path,
                None,
                self.fixture.journal_path,
            )
            private_root = Path(permission["privateRoot"])
            destinations = [
                *[Path(item) for item in permission["historyDestinations"]],
                self.fixture.index_path,
                self.fixture.report_path,
            ]
            empty_sha = hashlib.sha256(b"[]").hexdigest()
            files = []
            for ordinal, destination in enumerate(destinations):
                existed = destination == self.fixture.index_path
                files.append({
                    "destination": str(destination),
                    "temporary": str(private_root / f"temporary-{ordinal}.json"),
                    "backup": (
                        str(private_root / f"backup-{ordinal}.json")
                        if existed else None
                    ),
                    "existed": existed,
                    "beforeSha256": (
                        index_snapshot.file.sha256 if existed else None
                    ),
                    "beforeBytes": (
                        index_snapshot.file.byte_length if existed else None
                    ),
                    "stagedSha256": empty_sha,
                    "stagedBytes": 2,
                    "backupSha256": (
                        index_snapshot.file.sha256 if existed else None
                    ),
                    "backupBytes": (
                        index_snapshot.file.byte_length if existed else None
                    ),
                })
            protected = self.fixture.trades_path
            protected_before = protected.read_bytes()
            files[0]["destination"] = str(protected)
            legacy.write_json(self.fixture.journal_path, {
                "schemaVersion": bootstrap.APPLY_TRANSACTION_SCHEMA,
                "status": "prepared",
                "permission": permission,
                "files": files,
            })
            with self.assertRaisesRegex(
                bootstrap.ApplyPlanError, "destination set drifted"
            ):
                bootstrap.recover_apply_transaction(self.fixture.journal_path)
            self.assertEqual(protected.read_bytes(), protected_before)
            self.assertEqual(self.fixture.index_path.read_bytes(), self.index_before)

    def test_rolled_back_cleanup_state_resumes_after_hardkill(self) -> None:
        original_replace = bootstrap.os.replace
        original_write = bootstrap.write_json_atomic
        killed_replace = False

        def fail_after_first_formal_replace(source, destination):
            nonlocal killed_replace
            if (
                not killed_replace
                and bootstrap._absolute_lexical_path(destination)
                == bootstrap._absolute_lexical_path(self.fixture.index_path)
            ):
                killed_replace = True
                raise OSError("injected formal replace failure")
            return original_replace(source, destination)

        def hardkill_after_rollback_marker(path, value):
            original_write(path, value)
            if isinstance(value, dict) and value.get("status") == "rolled-back-cleanup":
                raise KeyboardInterrupt("injected cleanup hardkill")

        with (
            self.patched(),
            patch.object(bootstrap.os, "replace", side_effect=fail_after_first_formal_replace),
            patch.object(
                bootstrap,
                "write_json_atomic",
                side_effect=hardkill_after_rollback_marker,
            ),
            self.assertRaises(KeyboardInterrupt),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        journal = json.loads(self.fixture.journal_path.read_text())
        self.assertEqual(journal["status"], "rolled-back-cleanup")
        self.assert_no_formal_publish()
        with self.patched():
            bootstrap.recover_apply_transaction(self.fixture.journal_path)
        self.assertFalse(self.fixture.journal_path.exists())
        self.assert_no_formal_publish()

    def test_committed_cleanup_state_resumes_and_adopts_exact_publish(self) -> None:
        with (
            self.patched(),
            patch.object(
                bootstrap,
                "_cleanup_transaction_artifacts",
                side_effect=KeyboardInterrupt("injected committed cleanup hardkill"),
            ),
            self.assertRaises(KeyboardInterrupt),
        ):
            bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        journal = json.loads(self.fixture.journal_path.read_text())
        self.assertEqual(journal["status"], "committed-cleanup")
        committed_index = self.fixture.index_path.read_bytes()
        committed_history = self.formal_history.read_bytes()
        with self.patched():
            adopted = bootstrap.apply_plan(
                self.fixture.plan_path, self.fixture.report_path
            )
        self.assertEqual(adopted["status"], "complete")
        self.assertEqual(
            adopted["publishCommit"]["status"], "committed"
        )
        self.assertEqual(self.fixture.index_path.read_bytes(), committed_index)
        self.assertEqual(self.formal_history.read_bytes(), committed_history)
        self.assertFalse(self.fixture.journal_path.exists())


if __name__ == "__main__":
    unittest.main()
