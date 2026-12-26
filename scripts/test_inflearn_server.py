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

    def test_unconfirmed_translation_keeps_writer_pending(self):
        for mode in ("translations", "collect"):
            for failure in ("exit", "unconfirmed", "missing_readback"):
                with self.subTest(mode=mode, failure=failure):
                    self.order.clear()

                    @contextmanager
                    def guard(name, *_):
                        ok = failure != "missing_readback" or name != "translate"
                        yield SimpleNamespace(credentials={}, verify=lambda: ok)

                    def execute(name, *_):
                        self.order.append(name)
                        if name != "translate":
                            return True
                        return {"exit": False, "unconfirmed": "pending", "missing_readback": True}[failure]

                    self.guard = guard
                    self.execute = execute
                    result = self.run_job(mode)
                    self.assertEqual(result["reason"], "reconcile_required")
                    self.assertIs(result["translation_verified"], False)
                    self.assertEqual(self.order.count("translate"), 1)
                    self.assertNotIn("public", self.order)
                    self.assertNotIn("freshness", self.order)
                    self.assertNotIn("public_verified", result)
                    if mode == "collect":
                        self.assertIs(result["source_verified"], True)
                        self.assertIs(result["practice_verified"], True)
                        self.assertEqual(result["missing"], 2)

    def test_only_explicit_admission_and_capacity_allow_execution(self):
        for mode in ("collect", "translations", "readers"):
            with self.subTest(mode=mode):
                self.order.clear()
                self.admit = lambda *_: "pending"
                self.assertEqual(self.run_job(mode), {"reason": "paused"})
                self.assertEqual(self.order, [])
        self.admit = lambda *_: True
        for mode in ("collect", "translations"):
            with self.subTest(pressure=mode):
                self.order.clear()
                self.pressure = lambda *_: "unconfirmed"
                self.assertEqual(self.run_job(mode), {"reason": "verification_failed"})
                self.assertEqual(self.order, [])
        self.pressure = lambda mode, *_: "pending" if mode == "public" else True
        self.assertNotIn("public_verified", self.run_job("collect"))
        self.assertNotIn("freshness", self.order)

    def test_non_boolean_execution_cannot_confirm_a_stage(self):
        @contextmanager
        def guard(*_):
            yield SimpleNamespace(credentials={}, verify=lambda: True)

        self.guard = guard
        for name in ("new", "update", "readers", "freshness"):
            with self.subTest(stage=name):
                self.execute = lambda stage, *_: "pending" if stage == name else True
                result = self.run_job("readers" if name == "readers" else "collect")
                if name in ("new", "update"):
                    self.assertEqual(result["reason"], "reconcile_required")
                    self.assertNotIn("source_verified", result)
                else:
                    key = "readers_verified" if name == "readers" else "public_verified"
                    self.assertIs(result[key], False)

    def test_owner_receipt_is_scoped_to_the_freshness_check(self):
        seen = []

        @contextmanager
        def guard(*_):
            yield SimpleNamespace(
                credentials={"PUBLIC_REFRESH_RUN_UUID": "unrelated"},
                verify=lambda: True,
            )

        def execute(name, env, _):
            seen.append((name, env.get("PUBLIC_REFRESH_RUN_UUID")))
            return True

        self.guard = guard
        self.execute = execute
        self.publication_receipt = lambda *_: "018f0000-0000-7000-8000-000000000010"
        self.assertIs(self.run_job("collect")["public_verified"], True)
        self.assertEqual(
            seen,
            [("new", None), ("update", None), ("translate", None),
             ("freshness", "018f0000-0000-7000-8000-000000000010")],
        )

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
