import unittest
from contextlib import contextmanager
from types import SimpleNamespace

from scripts.inflearn_server import COMMANDS, InflearnJob


class Server(unittest.TestCase):
    def setUp(self):
        self.order = []
        self.allowed = True

    def admit(self, *_):
        return self.allowed

    @contextmanager
    def guard(self, name, *_):
        yield SimpleNamespace(credentials={}, verify=lambda: name != "freshness")

    def pressure(self, mode, *_):
        self.order.append(mode)
        return True

    def practice_receipt(self, *_):
        self.order.append("practice")
        return True

    def deltas(self, *_):
        return {"new": 1, "missing": 2}

    def publication_receipt(self, *_):
        return "registered"

    def execute(self, name, env, seconds):
        self.order.append(name)
        self.assertGreater(seconds, 0)
        self.assertEqual(env["PRODUCER_SOURCE"], "server")
        self.assertEqual(env["CH_OUTBOX_REPLAY_LIMIT"], "0")
        return True

    def run_job(self, mode):
        return InflearnJob(self, self.execute)(
            SimpleNamespace(mode=mode), "run", lambda *_: None, 6000
        )

    def test_independent_stages(self):
        result = self.run_job("collect")
        self.assertEqual(
            self.order,
            [
                "collect",
                "new",
                "update",
                "practice",
                "translate",
                "public",
                "freshness",
            ],
        )
        self.assertTrue(result["source_verified"])
        self.assertFalse(result["public_verified"])
        self.assertEqual(result["missing"], 2)

    def test_paused_and_translation_only(self):
        self.allowed = False
        self.assertEqual(self.run_job("collect")["reason"], "paused")
        self.allowed = True
        self.run_job("translations")
        self.assertEqual(self.order, ["translations", "translate"])

    def test_readers_is_inventory_only(self):
        self.assertEqual(
            COMMANDS["readers"],
            ("inflearn-refresh-public-views", "--check-readers-only"),
        )
        self.assertEqual(
            self.run_job("readers"), {"reason": "processed", "readers_verified": True}
        )
        self.assertEqual(self.order, ["readers"])

    def test_collect_requires_separate_proofs(self):
        self.execute = lambda name, *_: name != "update"
        stopped = self.run_job("collect")
        self.assertEqual(stopped, {"reason": "reconcile_required"})

        self.execute = lambda *_: True
        self.practice_receipt = lambda *_: False
        partial = self.run_job("collect")
        self.assertTrue(partial["source_verified"])
        self.assertFalse(partial["practice_verified"])
        self.assertNotIn("translation_verified", partial)
        self.assertNotIn("public_verified", partial)

    def test_publication_receipt_is_only_used_for_freshness(self):
        refresh = "018f0000-0000-7000-8000-000000000010"
        calls = []

        def execute(name, env, _):
            calls.append((name, env.get("PUBLIC_REFRESH_RUN_UUID")))
            return True

        self.execute = execute
        self.publication_receipt = lambda *_: None
        pending = self.run_job("collect")
        self.assertTrue(pending["translation_verified"])
        self.assertNotIn("public_verified", pending)
        self.assertEqual(calls, [("new", None), ("update", None), ("translate", None)])

        calls.clear()
        self.publication_receipt = lambda *_: refresh
        result = self.run_job("collect")
        self.assertEqual(
            calls, [("new", None), ("update", None), ("translate", None), ("freshness", refresh)]
        )
        self.assertEqual(COMMANDS["freshness"], ("inflearn-verify-public-freshness",))
        # A zero exit does not replace independent owner readback.
        self.assertFalse(result["public_verified"])

    def test_replay_resume_and_drift(self):
        import hashlib
        import json
        import subprocess
        import tempfile
        from pathlib import Path

        from scripts.inflearn_server import replay_retained

        with tempfile.TemporaryDirectory() as folder:
            binary = Path(folder) / "observe"
            subprocess.run(
                ["go", "build", "-o", binary, "./cmd/inflearn-observe"], check=True
            )
            src = Path(folder) / "source"

            def row(title, day):
                return (
                    json.dumps(
                        {
                            "At": f"2026-12-{day:02}T00:00:00Z",
                            "Outcome": "observed",
                            "Targets": ["ru"],
                            "Course": {
                                "CourseID": 3,
                                "Locale": "ko",
                                "OnlineInfo": {
                                    "data": {"status": "PUBLISH", "title": title}
                                },
                                "MetaInfo": {"data": {}},
                            },
                        }
                    )
                    + "\n"
                )

            src.write_text(row("A", 1) * 2 + row("B", 2))
            args = (
                folder,
                src,
                hashlib.sha256(src.read_bytes()).hexdigest(),
                "019a0000-0000-7000-8000-000000000001",
            )
            first = replay_retained(*args, binary=binary, limit=1)
            self.assertFalse(first["complete"])
            self.assertEqual(first["new"], 1)
            second = replay_retained(*args, binary=binary)
            self.assertTrue(second["complete"])
            self.assertEqual((second["changed"], second["duplicates"]), (1, 1))
            self.assertEqual(replay_retained(*args, binary=binary)["received"], 0)
            src.write_text(row("C", 3))
            with self.assertRaisesRegex(ValueError, "capture mismatch"):
                replay_retained(*args, binary=binary)
