"""Regression tests for the monthly audit sampling feature.

Covers the acceptance contract from the task brief:

* submit window + action manifest + quota and read back roster / risk
  coverage / anomaly estimate / backfill disposition;
* fixed-window reruns are byte-for-byte the same roster;
* one action id never occupies two samples (manifest dedupe + backfill);
* withdraw/restore strata keep guaranteed seats even inside a concentrated
  publish flood (and tiny risk strata are audited in full);
* the stratified weighted estimate stays within 3 percentage points of the
  full-manifest reconciliation rate;
* late cutoff withdrawal records are admitted by 补录 backfill and persist
  across process restarts;
* HTTP/CLI contracts and the P95 <= 250 ms read latency budget.
"""
from http.client import HTTPConnection
import json
import math
import random
import subprocess
import sys
import threading
import time
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import audit_sampling as audit
from service.domain import workflow
from service.errors import ServiceError
from service.http_api import ApiServer

WORKSPACE = Path(__file__).resolve().parents[1]


def build_month_actions(seed=7, withdraw=200, restore=200, publish=3600):
    """Narrative-shaped month: dense publish flood plus earlier risk actions.

    Risk strata carry much higher anomaly rates than the publish stream, so a
    head-of-list or unstratified draw both misses the risk actions and reports
    a biased low anomaly rate.
    """
    rnd = random.Random(seed)
    actions = []
    sequence = 0
    spec = (
        (audit.RISK_WITHDRAW, withdraw, 0.50),
        (audit.RISK_RESTORE, restore, 0.40),
        (audit.STRATUM_PUBLISH, publish, 0.02),
    )
    for kind, count, anomaly_probability in spec:
        for _ in range(count):
            sequence += 1
            day = rnd.randint(1, 28)
            if kind == audit.STRATUM_PUBLISH:
                # The busy batch is concentrated on two late-month days.
                day = rnd.choice((20, 20, 21))
            timestamp = f"2026-11-{day:02d}T{rnd.randint(0, 23):02d}:{rnd.randint(0, 59):02d}:00Z"
            actions.append({
                "id": f"ACT-{sequence:05d}",
                "type": kind,
                "timestamp": timestamp,
                "anomaly": rnd.random() < anomaly_probability,
                "plot": "cedar-9",
                "order": f"monthly action {sequence}",
            })
    rnd.shuffle(actions)
    return actions


def full_anomaly_rate(actions):
    return sum(1 for action in actions if action.get("anomaly")) / len(actions)


class SamplingCoreTests(unittest.TestCase):
    def test_allocation_hits_exact_quota_and_respects_caps_and_floors(self):
        seats = audit.allocate_seats(
            {"withdraw": 150, "restore": 150, "publish": 3700}, 200)
        self.assertEqual(sum(seats.values()), 200)
        self.assertEqual(seats["withdraw"], 20)
        self.assertEqual(seats["restore"], 20)
        self.assertEqual(seats["publish"], 160)

    def test_allocation_censuses_tiny_risk_strata(self):
        seats = audit.allocate_seats({"withdraw": 7, "restore": 3, "publish": 3990}, 200)
        self.assertEqual(seats["withdraw"], 7)
        self.assertEqual(seats["restore"], 3)
        self.assertEqual(sum(seats.values()), 200)
        self.assertLessEqual(seats["publish"], 3990)

    def test_allocation_never_exceeds_population(self):
        seats = audit.allocate_seats({"withdraw": 2, "publish": 5}, 100)
        self.assertEqual(sum(seats.values()), 7)
        self.assertEqual(seats, {"withdraw": 2, "publish": 5})

    def test_systematic_pick_is_deterministic_unique_and_spread(self):
        records = [audit.ActionRecord(f"a{i}", "publish", None, float(i), i, {"id": f"a{i}"})
                   for i in range(100)]
        first = audit.systematic_pick(records, 20, "seed|window|publish")
        second = audit.systematic_pick(records, 20, "seed|window|publish")
        self.assertEqual([r.action_id for r in first], [r.action_id for r in second])
        self.assertEqual(len({r.action_id for r in first}), 20)
        positions = sorted(r.order_index for r in first)
        # Even spacing across the whole order: first and last picks span the range.
        self.assertLessEqual(positions[0], 8)
        self.assertGreaterEqual(positions[-1], 91)

    def test_classifier_accepts_chinese_and_service_action_names(self):
        cases = {
            "撤回": audit.RISK_WITHDRAW,
            "withdrawal-batch": audit.RISK_WITHDRAW,
            "flag-evidence": audit.RISK_WITHDRAW,
            "恢复": audit.RISK_RESTORE,
            "restore-plot-map": audit.RISK_RESTORE,
            "批量发布": audit.STRATUM_PUBLISH,
            "publish-plot-map": audit.STRATUM_PUBLISH,
            "route-cemetery-access": audit.STRATUM_OTHER,
        }
        for text, expected in cases.items():
            self.assertEqual(audit.classify_stratum(text), expected, text)

    def test_anomaly_parser_handles_common_vocabulary(self):
        for truthy in (True, 1, 1.0, "true", "YES", "异常", "不合格", "failed", "rejected"):
            self.assertIs(audit.parse_anomaly(truthy), True, truthy)
        for falsy in (False, 0, "false", "ok", "正常", "合格", "passed", "无异常"):
            self.assertIs(audit.parse_anomaly(falsy), False, falsy)
        self.assertIsNone(audit.parse_anomaly("maybe"))
        self.assertIsNone(audit.parse_anomaly(None))

    def test_window_resolution_accepts_month_strings_and_objects(self):
        key, ref = audit.resolve_window({"window": "2026-11", "team": "图则班"})
        self.assertEqual(key, "2026-11")
        self.assertTrue(ref["start"].startswith("2026-11-01"))
        self.assertTrue(ref["end"].startswith("2026-11-30T23:59:59"))
        key_cn, ref_cn = audit.resolve_window({"window": "2026年12月"})
        self.assertEqual(key_cn, "2026年12月")
        self.assertTrue(ref_cn["start"].startswith("2026-12-01"))
        key_obj, ref_obj = audit.resolve_window({
            "window": {"start": "2026-11-01T00:00:00Z", "end": "2026-11-30T23:59:59Z",
                       "key": "nov-fixed"}})
        self.assertEqual(key_obj, "nov-fixed")
        self.assertEqual(ref_obj["cutoff"], "2026-11-30T23:59:59Z")


class AuditSamplingWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "audit.sqlite3"
        self.app = Application(self.path, workflow.configure, workflow.ACTIONS)
        self.actions = build_month_actions()
        self.full_rate = full_anomaly_rate(self.actions)
        self.payload = {
            "window": {"key": "2026-11",
                       "start": "2026-11-01T00:00:00Z",
                       "end": "2026-11-30T23:59:59Z"},
            "team": "图则班",
            "quota": 200,
            "actions": self.actions,
        }

    def submit(self, payload=None, action="audit-sample"):
        result, replayed = self.app.dispatch(action, payload or self.payload)
        self.assertFalse(replayed)
        return result

    def test_monthly_plan_returns_four_readback_sections(self):
        plan = self.submit()
        self.assertEqual(plan["window_key"], "2026-11")
        self.assertEqual(plan["team"], "图则班")
        self.assertEqual(plan["quota"], 200)
        self.assertEqual(plan["population"], 4000)
        self.assertEqual(plan["base_sample_count"], 200)
        self.assertEqual(plan["sampled_count"], 200)
        self.assertEqual(len(plan["sample"]), 200)
        self.assertEqual(len(plan["sample_ids"]), 200)
        self.assertEqual(len(set(plan["sample_ids"])), 200)
        # The four required read-back sections are present under canonical and
        # Chinese contract keys.
        for key in ("sample", "coverage", "anomaly_rate_estimate", "backfill"):
            self.assertIn(key, plan)
        self.assertIn("本班入样名单", plan)
        self.assertIn("风险动作覆盖", plan)
        self.assertIn("异常率估计", plan)
        self.assertIn("补录处置", plan)

    def test_fixed_window_rerun_keeps_roster_identical(self):
        first = self.submit()
        first_ids = list(first["sample_ids"])
        second = self.submit()
        self.assertTrue(second["rerun"])
        self.assertEqual(second["sample_ids"], first_ids)
        # Roster item order and content survive a rerun.
        self.assertEqual([item["id"] for item in second["sample"]],
                         [item["id"] for item in first["sample"]])
        third, _ = self.app.dispatch("audit-sampling", dict(self.payload))
        self.assertTrue(third["rerun"])
        self.assertEqual(third["sample_ids"], first_ids)

    def test_restart_reopens_same_fixed_roster(self):
        first = self.submit()
        reopened = Application(self.path, workflow.configure, workflow.ACTIONS)
        read, _ = reopened.dispatch("audit-sample-read",
                                    {"window_key": "2026-11", "team": "图则班"})
        self.assertEqual(read["sample_ids"], first["sample_ids"])
        self.assertEqual(read["anomaly_rate"], first["anomaly_rate"])

    def test_risk_strata_are_covered_despite_publish_flood(self):
        plan = self.submit()
        coverage = plan["coverage"]
        self.assertGreaterEqual(coverage["withdraw"]["sampled"], 20)
        self.assertGreaterEqual(coverage["restore"]["sampled"], 20)
        self.assertTrue(coverage["withdraw"]["covered"])
        self.assertTrue(coverage["restore"]["covered"])
        self.assertEqual(coverage["uncovered_risk_strata"], [])
        sampled_types = {item["stratum"] for item in plan["sample"]}
        self.assertIn(audit.RISK_WITHDRAW, sampled_types)
        self.assertIn(audit.RISK_RESTORE, sampled_types)
        # Every sampled risk action carries its stratum label and roster slot.
        risk_items = [item for item in plan["sample"] if item["risk_action"]]
        self.assertEqual(len(risk_items), 40)
        self.assertTrue(all(item["roster_index"] >= 1 for item in risk_items))

    def test_tiny_risk_stratum_is_fully_audited_inside_flood(self):
        actions = [{"id": f"P{i:05d}", "type": "publish",
                    "timestamp": f"2026-11-20T00:{i % 60:02d}:00Z", "anomaly": False}
                   for i in range(3990)]
        actions += [{"id": f"W{i:02d}", "type": "withdraw",
                     "timestamp": f"2026-11-0{i + 1}T08:00:00Z", "anomaly": True}
                    for i in range(6)]
        actions += [{"id": f"R{i:02d}", "type": "restore",
                     "timestamp": f"2026-11-0{i + 2}T09:00:00Z", "anomaly": True}
                    for i in range(4)]
        plan = self.submit({"window": "flood-window", "quota": 200, "actions": actions})
        self.assertEqual(plan["coverage"]["withdraw"]["sampled"], 6)
        self.assertEqual(plan["coverage"]["restore"]["sampled"], 4)
        self.assertTrue(all(f"W{i:02d}" in plan["sample_ids"] for i in range(6)))
        self.assertTrue(all(f"R{i:02d}" in plan["sample_ids"] for i in range(4)))
        self.assertEqual(len(plan["sample_ids"]), 200)

    def test_weighted_estimate_matches_full_reconciliation_within_3pp(self):
        plan = self.submit()
        estimate = plan["anomaly_rate_estimate"]
        self.assertIsNotNone(estimate)
        error_pp = abs(estimate - self.full_rate) * 100
        self.assertLessEqual(error_pp, 3.0,
                             f"estimate {estimate:.4f} vs full {self.full_rate:.4f}")
        # The estimator is the stratified weighted expansion, not the raw
        # oversampled proportion.
        detail = plan["estimate"]
        self.assertEqual(detail["method"], "stratified-weighted-expansion")
        self.assertEqual(detail["sample_size"], 200)
        weights_sum = sum(stratum["population_weight"] for stratum in detail["strata"])
        self.assertAlmostEqual(weights_sum, 1.0, places=6)
        # The full-manifest reconciliation figure is also read back.
        self.assertAlmostEqual(plan["full_check_rate"], self.full_rate, places=12)

    def test_duplicate_action_ids_in_manifest_occupy_one_sample(self):
        actions = build_month_actions()
        actions.append(dict(actions[0]))  # exact duplicate of an existing action
        plan = self.submit({"window": "dup-window", "quota": 200, "actions": actions})
        self.assertEqual(len(plan["sample_ids"]), len(set(plan["sample_ids"])))
        self.assertEqual(plan["population"], 4000)  # duplicate collapsed

    def test_late_withdrawal_records_are_backfilled_into_roster(self):
        first = self.submit()
        base_ids = list(first["sample_ids"])
        late = [
            {"id": f"LATE-W-{i}", "type": "withdraw",
             "timestamp": "2026-11-30T21:30:00Z", "anomaly": True,
             "arrived_after_cutoff": True}
            for i in range(5)
        ]
        backfilled, replayed = self.app.dispatch("audit-backfill", {
            "window": {"key": "2026-11"}, "team": "图则班", "actions": late})
        self.assertFalse(replayed)
        self.assertEqual(backfilled["backfill_count"], 5)
        for record in late:
            self.assertIn(record["id"], backfilled["sample_ids"])
            item = next(item for item in backfilled["sample"] if item["id"] == record["id"])
            self.assertEqual(item["phase"], "backfill")
            self.assertTrue(item["risk_action"])
        # The fixed base roster is untouched and remains the roster prefix.
        self.assertEqual(backfilled["base_sample_ids"], base_ids)
        self.assertEqual(backfilled["sample_ids"][:200], base_ids)
        disposition = backfilled["backfill"]
        self.assertEqual(disposition["status"], "applied")
        self.assertEqual(disposition["late_admitted"], 5)
        self.assertIn("补录", disposition["disposition"])

        # Re-posting the same late batch counts every id as duplicate and does
        # not create second samples.
        again, _ = self.app.dispatch("audit-backfill", {
            "window_key": "2026-11", "team": "图则班", "actions": late})
        event = again["backfill"]["events"][-1]
        self.assertEqual(event["admitted"], 0)
        self.assertEqual(event["duplicates"], 5)
        self.assertEqual(len(again["sample_ids"]), len(set(again["sample_ids"])))
        self.assertEqual(again["sampled_count"], 205)

        # Explicit read-back returns the amended roster.
        read, _ = self.app.dispatch("audit-sample-read", {"window_key": "2026-11"})
        self.assertEqual(read["sampled_count"], 205)
        self.assertTrue(all(r["id"] in read["sample_ids"] for r in late))

    def test_late_records_survive_application_restart(self):
        self.submit()
        late = [{"id": "LATE-PERSIST-1", "type": "withdraw",
                 "timestamp": "2026-11-30T22:00:00Z", "anomaly": True}]
        self.app.dispatch("audit-backfill", {"window_key": "2026-11", "actions": late})
        reopened = Application(self.path, workflow.configure, workflow.ACTIONS)
        read, _ = reopened.dispatch("audit-sample-read", {"window_key": "2026-11"})
        self.assertIn("LATE-PERSIST-1", read["sample_ids"])
        self.assertEqual(read["backfill_count"], 1)

    def test_expanded_manifest_resubmission_treats_new_ids_as_late(self):
        small = [{"id": f"BASE-{i:03d}", "type": "publish", "timestamp": i,
                  "anomaly": False} for i in range(100)]
        first, _ = self.app.dispatch("audit-sample",
                                     {"window": "resubmit-window", "quota": 20,
                                      "actions": small})
        expanded = small + [{"id": "LATE-RESUBMIT-W", "type": "withdraw",
                             "timestamp": 999, "anomaly": True}]
        second, _ = self.app.dispatch("audit-sample",
                                      {"window": "resubmit-window", "quota": 20,
                                       "actions": expanded})
        self.assertTrue(second["amended"])
        self.assertEqual(second["base_sample_ids"], first["base_sample_ids"])
        self.assertIn("LATE-RESUBMIT-W", second["sample_ids"])
        self.assertEqual(second["sampled_count"], 21)

    def test_conflicting_manifest_for_fixed_window_is_conflict(self):
        self.submit()
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch("audit-sample", {
                "window": "2026-11", "team": "图则班", "quota": 200,
                "actions": [{"id": "unrelated-1", "type": "publish"}]})
        self.assertEqual(caught.exception.status, 409)
        self.assertEqual(caught.exception.code, "audit_window_exists")

    def test_alias_names_and_chinese_field_contract_all_work(self):
        payload = {
            "window": "2026年12月",
            "team": "测绘一班",
            "名额": 4,
            "动作清单": [
                {"动作id": "cn-w1", "动作类型": "撤回", "时间": "2026-12-02 09:00:00",
                 "是否异常": True},
                {"动作id": "cn-r1", "动作类型": "恢复", "时间": "2026-12-03 09:00:00",
                 "异常": False},
                {"动作id": "cn-p1", "动作类型": "批量发布", "时间": "2026-12-04 09:00:00",
                 "异常标记": True},
                {"动作id": "cn-p2", "动作类型": "发布", "时间": "2026-12-04 10:00:00",
                 "异常": False},
            ],
        }
        for action_name in ("audit-sampling", "create-audit-sample", "submit-audit-sample"):
            plan, _ = self.app.dispatch(action_name, payload)
            self.assertEqual(plan["team"], "测绘一班")
            self.assertEqual(plan["window_key"], "2026年12月")
            self.assertEqual(plan["sampled_count"], 4)
            strata = {item["id"]: item["stratum"] for item in plan["sample"]}
            self.assertEqual(strata["cn-w1"], "withdraw")
            self.assertEqual(strata["cn-r1"], "restore")
        read, _ = self.app.dispatch("get-audit-sample", {"window": "2026年12月",
                                                       "team": "测绘一班"})
        self.assertEqual(read["sampled_count"], 4)
        listed, _ = self.app.dispatch("audit-sample-list", {})
        self.assertGreaterEqual(listed["count"], 1)

    def test_validation_and_missing_plan_errors(self):
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch("audit-sample", {"window": "bad-quota", "quota": 0,
                                              "actions": self.actions[:10]})
        self.assertEqual(caught.exception.status, 422)
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch("audit-sample", {"window": "bad-actions", "quota": 10,
                                               "actions": "not-a-list"})
        self.assertEqual(caught.exception.status, 422)
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch("audit-sample-read", {"window": "never-created"})
        self.assertEqual(caught.exception.status, 404)
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch("audit-backfill", {"window": "never-created",
                                                "actions": [{"id": "x", "type": "withdraw"}]})
        self.assertEqual(caught.exception.status, 404)


class AuditSamplingHttpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = TemporaryDirectory()
        cls.addClassCleanup(cls.directory.cleanup)
        cls.app = Application(Path(cls.directory.name) / "http-audit.sqlite3",
                              workflow.configure, workflow.ACTIONS)
        cls.server = ApiServer(("127.0.0.1", 0), cls.app)
        cls.addClassCleanup(cls.server.server_close)
        cls.worker = threading.Thread(target=cls.server.serve_forever,
                                      kwargs={"poll_interval": 0.02}, daemon=True)
        cls.worker.start()
        cls.addClassCleanup(cls.worker.join, 2)
        cls.addClassCleanup(cls.server.shutdown)
        cls.port = cls.server.server_address[1]
        cls.actions = build_month_actions()
        cls.payload = {
            "window": {"key": "2026-11",
                       "start": "2026-11-01T00:00:00Z",
                       "end": "2026-11-30T23:59:59Z"},
            "team": "图则班", "quota": 200, "actions": cls.actions,
        }
        cls.body = json.dumps(cls.payload).encode("utf-8")

    def request(self, method, path, body=None, raw=None, headers=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        self.addCleanup(conn.close)
        request_headers = dict(headers or {})
        if raw is not None:
            payload = raw
            request_headers.setdefault("Content-Type", "application/json")
        elif body is not None:
            payload = json.dumps(body).encode("utf-8")
            request_headers.setdefault("Content-Type", "application/json")
        else:
            payload = None
        conn.request(method, path, payload, request_headers)
        response = conn.getresponse()
        data = response.read()
        return response.status, json.loads(data)

    def test_action_endpoint_large_payload_and_contract(self):
        # The 4000-row manifest is ~350 KiB here, above the generic 256 KiB cap.
        self.assertGreater(len(self.body), 256 * 1024)
        status, envelope = self.request("POST", "/v1/actions/audit-sample", raw=self.body)
        self.assertEqual(status, 200)
        self.assertIn("result", envelope)
        plan = envelope["result"]
        self.assertEqual(plan["base_sample_count"], 200)
        self.assertEqual(len(set(plan["sample_ids"])), 200)
        self.assertLessEqual(
            abs(plan["anomaly_rate"] - full_anomaly_rate(self.actions)) * 100, 3.0)

    def test_rest_collection_and_item_routes(self):
        status, plan = self.request("POST", "/v1/audit-samples", body=self.payload)
        self.assertEqual(status, 200)
        self.assertTrue(plan.get("rerun"))  # created by the action-endpoint test order? no:
        # Test ordering is not guaranteed; accept either create or rerun but
        # require the identical fixed roster.
        status_get, read = self.request("GET", "/v1/audit-samples?window=2026-11")
        self.assertEqual(status_get, 200)
        self.assertEqual(read["sample_ids"], plan["sample_ids"])
        status_item, item = self.request("GET", "/v1/audit-samples/2026-11")
        self.assertEqual(status_item, 200)
        self.assertEqual(item["sample_ids"], plan["sample_ids"])
        status_list, listing = self.request("GET", "/v1/audit-samples")
        self.assertEqual(status_list, 200)
        self.assertGreaterEqual(listing["count"], 1)

    def test_rest_backfill_route(self):
        late = [{"id": f"HTTP-LATE-{i}", "type": "withdraw",
                 "timestamp": "2026-11-30T23:00:00Z", "anomaly": True}
                for i in range(3)]
        status, plan = self.request(
            "POST", "/v1/audit-samples/2026-11/backfill",
            body={"team": "图则班", "actions": late})
        self.assertEqual(status, 200)
        for record in late:
            self.assertIn(record["id"], plan["sample_ids"])

    def test_unknown_audit_route_still_404(self):
        status, body = self.request("POST", "/v1/audit-samples/nope/whatever", body={})
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["code"], "not_found")

    def test_read_p95_under_250_milliseconds(self):
        # Ensure the plan exists.
        self.request("POST", "/v1/actions/audit-sample-read",
                     body={"window_key": "2026-11"})
        latencies = []
        for _ in range(30):
            started = time.perf_counter()
            status, _ = self.request("POST", "/v1/actions/audit-sample-read",
                                    body={"window_key": "2026-11"})
            self.assertEqual(status, 200)
            latencies.append((time.perf_counter() - started) * 1000)
        latencies.sort()
        p95 = latencies[min(len(latencies) - 1, math.ceil(0.95 * len(latencies)) - 1)]
        self.assertLess(p95, 250.0, f"P95 read latency {p95:.1f}ms exceeds 250ms")


class AuditSamplingCliTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.db = Path(self.directory.name) / "cli-audit.sqlite3"
        self.payload_path = Path(self.directory.name) / "month.json"
        self.payload_path.write_text(json.dumps({
            "window": "2026-11", "team": "图则班", "quota": 200,
            "actions": build_month_actions(seed=11),
        }), encoding="utf-8")

    def run_cli(self, *arguments, input_text=None):
        return subprocess.run(
            [sys.executable, "-m", "service", "--db", str(self.db), *arguments],
            cwd=str(WORKSPACE), check=False, capture_output=True, text=True,
            timeout=30, input=input_text)

    def test_cli_submit_rerun_read_and_backfill(self):
        first = self.run_cli("audit-sample", "--input", str(self.payload_path))
        self.assertEqual(first.returncode, 0, first.stderr)
        envelope = json.loads(first.stdout)
        plan = envelope["result"]
        self.assertEqual(plan["base_sample_count"], 200)
        self.assertLessEqual(
            abs(plan["anomaly_rate"] -
                full_anomaly_rate(json.loads(self.payload_path.read_text())["actions"])) * 100,
            3.0)
        ids = plan["sample_ids"]

        second = self.run_cli("audit-sample", "--input", str(self.payload_path))
        self.assertEqual(second.returncode, 0, second.stderr)
        rerun_plan = json.loads(second.stdout)["result"]
        self.assertTrue(rerun_plan["rerun"])
        self.assertEqual(rerun_plan["sample_ids"], ids)

        read = self.run_cli("audit-sample-read", "--json",
                            json.dumps({"window": "2026-11", "team": "图则班"}))
        self.assertEqual(read.returncode, 0, read.stderr)
        self.assertEqual(json.loads(read.stdout)["result"]["sample_ids"], ids)

        late_json = json.dumps({"window_key": "2026-11",
                                "actions": [{"id": "CLI-LATE-1", "type": "withdraw",
                                             "timestamp": "2026-11-30T23:59:00Z",
                                             "anomaly": True}]})
        backfill = self.run_cli("audit-backfill", "--json", late_json)
        self.assertEqual(backfill.returncode, 0, backfill.stderr)
        backfill_plan = json.loads(backfill.stdout)["result"]
        self.assertIn("CLI-LATE-1", backfill_plan["sample_ids"])

    def test_cli_rejects_unknown_audit_action_name_guard(self):
        # The new subcommands are registered alongside the existing actions.
        listing = subprocess.run(
            [sys.executable, "-m", "service", "actions"], cwd=str(WORKSPACE),
            check=True, capture_output=True, text=True, timeout=30)
        actions = json.loads(listing.stdout)["actions"]
        self.assertIn("audit-sample", actions)
        self.assertIn("audit-backfill", actions)
        self.assertIn("audit-sample-read", actions)


if __name__ == "__main__":
    unittest.main()
