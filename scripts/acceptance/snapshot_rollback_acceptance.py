#!/usr/bin/env python3
"""End-to-end acceptance for Permify relationship-data snapshots and rollback.

Scenario mirrors the task acceptance: three mistaken changes are reverted to a
previously captured point in time, authorization results match that time, and
every rollback leaves an audit record. A compatibility gate is exercised too.

Only the Python standard library is used.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from typing import Any

SCHEMA_GOOD = """
entity user {}

entity document {
    relation admin @user
    relation editor @user
    relation viewer @user

    permission view = editor or viewer or admin
    permission edit = editor or admin
}
"""

SCHEMA_REDUCED = """
entity user {}

entity document {
    relation viewer @user

    permission view = viewer
}
"""

MATRIX = [
    ("doc1", "view", "alice"),
    ("doc1", "edit", "alice"),
    ("doc1", "view", "bob"),
    ("doc1", "edit", "bob"),
    ("doc2", "view", "bob"),
    ("doc2", "edit", "alice"),
    ("doc2", "view", "alice"),
]


def as_int(value: Any) -> int:
    """protojson renders uint64 fields as decimal strings."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, int):
        return value
    return int(str(value))

INITIAL_TUPLES = [
    ("document", "doc1", "editor", "user", "alice"),
    ("document", "doc1", "viewer", "user", "bob"),
    ("document", "doc2", "viewer", "user", "bob"),
]


class Client:
    def __init__(self, base_url: str, tenant: str):
        self.base_url = base_url.rstrip("/")
        self.tenant = tenant
        # The acceptance harness always talks to a local Permify instance;
        # bypass any ambient HTTP(S) proxy that would otherwise hijack loopback.
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        expected_status: tuple[int, ...] | None = None,
    ) -> tuple[int, Any]:
        url = f"{self.base_url}{path}"
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with self.opener.open(req, timeout=30) as resp:
                raw = resp.read().decode("utf-8")
                status = resp.status
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            status = exc.code
        try:
            parsed = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            parsed = {"_raw": raw}
        if expected_status is not None and status not in expected_status:
            raise AssertionError(
                f"{method} {path} expected status {expected_status}, got {status}: {raw[:800]}"
            )
        return status, parsed

    def wait_health(self, timeout_s: float = 60.0) -> None:
        deadline = time.time() + timeout_s
        last = ""
        while time.time() < deadline:
            try:
                with self.opener.open(f"{self.base_url}/healthz", timeout=5) as resp:
                    if resp.status == 200:
                        return
            except Exception as exc:  # noqa: BLE001
                last = str(exc)
            time.sleep(0.5)
        raise RuntimeError(f"server did not become healthy: {last}")

    def write_schema(self, dsl: str) -> str:
        _, resp = self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/schemas/write",
            {"schema": dsl},
            expected_status=(200,),
        )
        version = resp.get("schema_version")
        if not version:
            raise AssertionError(f"schema write missing version: {resp}")
        return version

    def write_tuples(self, tuples: list[tuple[str, str, str, str, str]]) -> None:
        payload = {
            "metadata": {"schema_version": ""},
            "tuples": [
                {
                    "entity": {"type": et, "id": eid},
                    "relation": rel,
                    "subject": {"type": st, "id": sid},
                }
                for et, eid, rel, st, sid in tuples
            ],
            "attributes": [],
        }
        self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/data/write",
            payload,
            expected_status=(200,),
        )

    def delete_tuple(
        self,
        entity_type: str,
        entity_id: str,
        relation: str,
        subject_type: str,
        subject_id: str,
    ) -> None:
        payload = {
            "tuple_filter": {
                "entity": {"type": entity_type, "ids": [entity_id]},
                "relation": relation,
                "subject": {"type": subject_type, "ids": [subject_id]},
            },
            "attribute_filter": {},
        }
        self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/data/delete",
            payload,
            expected_status=(200,),
        )

    def check(self, entity_id: str, permission: str, subject_id: str) -> str:
        _, resp = self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/permissions/check",
            {
                "metadata": {"depth": 20},
                "entity": {"type": "document", "id": entity_id},
                "permission": permission,
                "subject": {"type": "user", "id": subject_id},
            },
            expected_status=(200,),
        )
        can = resp.get("can")
        if can not in ("CHECK_RESULT_ALLOWED", "CHECK_RESULT_DENIED"):
            raise AssertionError(f"unexpected check response: {resp}")
        return can

    def matrix(self) -> dict[tuple[str, str, str], str]:
        return {key: self.check(*key) for key in MATRIX}

    def create_snapshot(self, name: str, actor: str, request_id: str) -> dict[str, Any]:
        _, resp = self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/snapshots",
            {
                "name": name,
                "description": "e2e acceptance snapshot",
                "actor": actor,
                "request_id": request_id,
            },
            expected_status=(200,),
        )
        snap = resp.get("snapshot")
        if not snap or not snap.get("id"):
            raise AssertionError(f"create snapshot response missing snapshot: {resp}")
        return snap

    def validate(self, snapshot_id: str) -> dict[str, Any]:
        _, resp = self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/snapshots/{snapshot_id}/validate",
            {},
            expected_status=(200,),
        )
        report = resp.get("report")
        if report is None:
            raise AssertionError(f"validate response missing report: {resp}")
        return report

    def rollback(
        self,
        snapshot_id: str,
        actor: str,
        reason: str,
        request_id: str,
        safety: bool = True,
    ) -> dict[str, Any]:
        _, resp = self.request(
            "POST",
            f"/v1/tenants/{self.tenant}/snapshots/{snapshot_id}/rollback",
            {
                "actor": actor,
                "reason": reason,
                "request_id": request_id,
                "create_safety_snapshot": safety,
            },
            expected_status=(200,),
        )
        return resp

    def list_audit(self, event_type: str | None = None) -> list[dict[str, Any]]:
        path = f"/v1/tenants/{self.tenant}/audit-events?page_size=100"
        if event_type:
            path += f"&event_type={event_type}"
        _, resp = self.request("GET", path)
        return resp.get("audit_events", [])

    def list_snapshots(self) -> list[dict[str, Any]]:
        _, resp = self.request("GET", f"/v1/tenants/{self.tenant}/snapshots?page_size=100")
        return resp.get("snapshots", [])


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:3496")
    parser.add_argument("--tenant", default="t1")
    args = parser.parse_args()

    client = Client(args.base_url, args.tenant)
    failures: list[str] = []

    def check(condition: bool, message: str) -> None:
        print(("  PASS " if condition else "  FAIL ") + message)
        if not condition:
            failures.append(message)

    print(f"[1] waiting for health at {args.base_url}")
    client.wait_health()
    print("  healthy")

    print("[2] write schema and known-good data (T0)")
    client.write_schema(SCHEMA_GOOD)
    client.write_tuples(INITIAL_TUPLES)

    print("[3] record authorization matrix at T0")
    before = client.matrix()
    for key, value in before.items():
        print(f"    {key} -> {value}")
    check(before[("doc1", "edit", "alice")] == "CHECK_RESULT_ALLOWED", "T0: alice can edit doc1")
    check(before[("doc1", "edit", "bob")] == "CHECK_RESULT_DENIED", "T0: bob cannot edit doc1")
    check(before[("doc2", "edit", "alice")] == "CHECK_RESULT_DENIED", "T0: alice cannot edit doc2")

    print("[4] create T0 snapshot")
    good = client.create_snapshot("known-good-t0", "e2e-acceptance", "req-t0")
    snap_id = good["id"]
    check(as_int(good.get("tuple_count")) == 3, f"snapshot captures 3 tuples (got {good.get('tuple_count')})")
    check(bool(good.get("checksum")), "snapshot has payload checksum")
    print(f"    snapshot_id={snap_id}")

    print("[5] apply three mistaken changes")
    client.write_tuples([("document", "doc2", "editor", "user", "alice")])
    client.delete_tuple("document", "doc1", "editor", "user", "alice")
    client.write_tuples([("document", "doc1", "editor", "user", "bob")])

    print("[6] authorization results after mistakes must diverge")
    after_mistakes = client.matrix()
    check(
        after_mistakes[("doc2", "edit", "alice")] == "CHECK_RESULT_ALLOWED",
        "mistake 1: alice can now edit doc2",
    )
    check(
        after_mistakes[("doc1", "edit", "alice")] == "CHECK_RESULT_DENIED",
        "mistake 2: alice lost edit on doc1",
    )
    check(
        after_mistakes[("doc1", "edit", "bob")] == "CHECK_RESULT_ALLOWED",
        "mistake 3: bob can now edit doc1",
    )

    print("[7] pre-rollback compatibility validation")
    report = client.validate(snap_id)
    check(report.get("compatible") is True, f"snapshot compatible with current schema (issues={report.get('issues')})")

    print("[8] roll back to the T0 snapshot")
    rollback = client.rollback(snap_id, "e2e-acceptance", "revert three mistaken edits", "req-rollback-1")
    check(as_int(rollback.get("restored_tuples")) == 3, f"rollback restored 3 tuples (got {rollback.get('restored_tuples')})")
    check(bool(rollback.get("audit_event_id")), "rollback response carries audit_event_id")
    check(bool(rollback.get("safety_snapshot_id")), "rollback created an automatic safety snapshot")
    check(bool(rollback.get("new_snap_token")), "rollback returned a new head snap token")
    audit_id = rollback.get("audit_event_id")
    safety_id = rollback.get("safety_snapshot_id")

    print("[9] authorization results after rollback must equal T0 exactly")
    restored = client.matrix()
    for key in MATRIX:
        check(restored[key] == before[key], f"check {key}: T0={before[key]} after={restored[key]}")

    print("[10] audit trail verification")
    events = client.list_audit()
    rollback_events = [
        e
        for e in events
        if e.get("event_type") == "snapshot.rollback"
        and e.get("snapshot_id") == snap_id
        and e.get("status") == "success"
    ]
    check(len(rollback_events) >= 1, "audit contains a successful snapshot.rollback event")
    if rollback_events:
        ev = rollback_events[-1]
        check(ev.get("id") == audit_id, "audit event id matches rollback response")
        check(ev.get("actor") == "e2e-acceptance", f"audit actor recorded (got {ev.get('actor')})")
        check(ev.get("request_id") == "req-rollback-1", "audit request_id recorded")
        check(ev.get("safety_snapshot_id") == safety_id, "audit references the safety snapshot")
        detail = ev.get("detail", "")
        check('"restored_tuples":3' in detail, f"audit detail records counts: {detail[:200]}")
        check(bool(ev.get("created_at")), "audit event has created_at timestamp")
    created_events = [
        e for e in events if e.get("event_type") == "snapshot.created" and e.get("snapshot_id") == snap_id
    ]
    check(len(created_events) >= 1, "audit contains snapshot.created event")

    snaps = client.list_snapshots()
    safety = next((s for s in snaps if s.get("id") == safety_id), None)
    check(safety is not None and safety.get("kind") == "pre_rollback", "safety snapshot listed as pre_rollback")

    print("[11] compatibility gate blocks incompatible rollback and audits rejection")
    client.write_schema(SCHEMA_REDUCED)
    bad_report = client.validate(snap_id)
    check(bad_report.get("compatible") is False, "reduced schema makes the T0 snapshot incompatible")
    error_status, _ = client.request(
        "POST",
        f"/v1/tenants/{args.tenant}/snapshots/{snap_id}/rollback",
        {"actor": "e2e-acceptance", "reason": "should be blocked", "request_id": "req-blocked"},
    )
    check(error_status >= 400, f"incompatible rollback rejected with HTTP {error_status}")
    rejected = client.list_audit(event_type="snapshot.rollback_rejected")
    check(
        any(e.get("snapshot_id") == snap_id and e.get("status") == "rejected" for e in rejected),
        "rejected rollback recorded in audit trail",
    )

    print("[12] restore compatible schema and roll back again")
    client.write_schema(SCHEMA_GOOD)
    rollback2 = client.rollback(snap_id, "e2e-acceptance", "recover after schema restored", "req-rollback-2")
    check(rollback2.get("audit_event_id") != audit_id, "second rollback produced a fresh audit event")
    final_matrix = client.matrix()
    for key in MATRIX:
        check(final_matrix[key] == before[key], f"final check {key}: T0={before[key]} now={final_matrix[key]}")

    print()
    if failures:
        print(f"ACCEPTANCE FAILED: {len(failures)} assertion(s) failed")
        for message in failures:
            print(f"  - {message}")
        return 1
    print("ACCEPTANCE PASSED: 3 mistaken edits reverted to the exact T0 point;")
    print("authorization results match T0 for all probes; rollback audit trail verified.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
