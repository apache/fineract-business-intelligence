# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from __future__ import annotations

import json
import logging
import math
import os
import random
import urllib.error
import urllib.request
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

log = logging.getLogger(__name__)

DEFAULT_FLUSH_LIMIT = 50
DEFAULT_CLAIM_LEASE_SECONDS = 900
_LEASE_MARGIN_SECONDS = 60


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_WEBHOOK_OPENER = urllib.request.build_opener(_NoRedirectHandler)


@dataclass(frozen=True)
class AlertConfig:
    webhook_url: str = ""
    webhook_timeout_seconds: float = 10.0
    webhook_headers: dict[str, str] | None = None
    environment: str = "production"
    freshness_slo_seconds: int = 900
    dead_letter_threshold: int = 10
    dead_letter_window_minutes: int = 15
    tombstone_max_hours: int = 24
    retention_days: int = 90
    max_attempts: int = 10
    claim_lease_seconds: int = DEFAULT_CLAIM_LEASE_SECONDS
    group_threshold: int = 5
    group_sample_size: int = 5

    def __post_init__(self) -> None:
        if self.webhook_headers is not None:
            if not isinstance(self.webhook_headers, dict):
                raise ValueError("webhook_headers must be a dictionary")
            if not all(isinstance(k, str) and isinstance(v, str) for k, v in self.webhook_headers.items()):
                raise ValueError("webhook_headers must contain only string keys and string values")
        if self.webhook_timeout_seconds <= 0:
            raise ValueError("webhook_timeout_seconds must be positive")
        if self.retention_days < 0:
            raise ValueError("retention_days must be non-negative")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.claim_lease_seconds < 1:
            raise ValueError("claim_lease_seconds must be at least 1")
        if self.claim_lease_seconds < 2 * self.webhook_timeout_seconds:
            raise ValueError(
                f"claim_lease_seconds ({self.claim_lease_seconds}) must be at least "
                f"2× webhook_timeout_seconds ({self.webhook_timeout_seconds}). "
                "urllib's timeout is per socket operation, not an absolute wall-clock "
                "bound, so a generous margin is required."
            )
        if self.group_threshold < 1:
            raise ValueError("group_threshold must be at least 1")
        if self.group_sample_size < 1:
            raise ValueError("group_sample_size must be at least 1")

    @classmethod
    def from_env(cls) -> AlertConfig:
        headers_raw = os.getenv("FBI_ALERT_WEBHOOK_HEADERS")
        if headers_raw is not None and headers_raw.strip() != "":
            try:
                headers = json.loads(headers_raw)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON in FBI_ALERT_WEBHOOK_HEADERS: {exc}") from exc
            if not isinstance(headers, dict):
                raise ValueError("FBI_ALERT_WEBHOOK_HEADERS must be a dictionary")
            if not all(isinstance(k, str) and isinstance(v, str) for k, v in headers.items()):
                raise ValueError("FBI_ALERT_WEBHOOK_HEADERS must contain only string keys and string values")
        else:
            headers = {}

        timeout = float(os.getenv("FBI_ALERT_WEBHOOK_TIMEOUT_SECONDS", "10"))
        lease_raw = os.getenv("FBI_ALERT_CLAIM_LEASE_SECONDS")
        if lease_raw is not None and lease_raw.strip() != "":
            claim_lease_seconds = int(lease_raw)
        else:
            claim_lease_seconds = max(
                DEFAULT_CLAIM_LEASE_SECONDS,
                math.ceil(DEFAULT_FLUSH_LIMIT * timeout * 1.5) + _LEASE_MARGIN_SECONDS,
            )

        return cls(
            webhook_url=os.getenv("FBI_ALERT_WEBHOOK_URL", ""),
            webhook_timeout_seconds=timeout,
            webhook_headers=headers,
            environment=os.getenv("FBI_ALERT_ENVIRONMENT", "production"),
            freshness_slo_seconds=int(os.getenv("FBI_FRESHNESS_SLO_SECONDS", "900")),
            dead_letter_threshold=int(os.getenv("FBI_ALERT_DEAD_LETTER_THRESHOLD", "10")),
            dead_letter_window_minutes=int(os.getenv("FBI_ALERT_DEAD_LETTER_WINDOW_MINUTES", "15")),
            tombstone_max_hours=int(os.getenv("FBI_ALERT_TOMBSTONE_MAX_HOURS", "24")),
            retention_days=int(os.getenv("FBI_ALERT_RETENTION_DAYS", "90")),
            max_attempts=int(os.getenv("FBI_ALERT_MAX_ATTEMPTS", "10")),
            claim_lease_seconds=claim_lease_seconds,
            group_threshold=int(os.getenv("FBI_ALERT_GROUP_THRESHOLD", "5")),
            group_sample_size=int(os.getenv("FBI_ALERT_GROUP_SAMPLE_SIZE", "5")),
        )


@dataclass(frozen=True)
class DetectedAlert:
    alert_key: str
    alert_type: str
    severity: str
    details: dict[str, Any]


def build_freshness_alerts(breaches: list[dict[str, Any]], slo_seconds: int = 900) -> list[DetectedAlert]:
    return [
        DetectedAlert(
            alert_key=f"freshness:{b['source_id']}:{b['table_name']}",
            alert_type="FRESHNESS",
            severity="CRITICAL",
            details={
                "source_id": b["source_id"],
                "table_name": b["table_name"],
                "engine": b.get("engine"),
                "age_seconds": b.get("age_seconds"),
                "slo_seconds": slo_seconds,
                "last_applied_at": str(b.get("last_applied_at")) if b.get("last_applied_at") else None,
            },
        )
        for b in breaches
    ]


def detect_freshness_breaches(conn: Any, slo_seconds: int = 900) -> list[DetectedAlert]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT o.source_id, o.table_name, o.engine, f.last_applied_at,
               EXTRACT(EPOCH FROM (NOW() - f.last_applied_at))::bigint AS age_seconds
        FROM meta.ingestion_ownership o
        JOIN meta.source_registry r USING (source_id)
        LEFT JOIN meta.v_table_freshness f
          ON f.source_id = o.source_id AND f.table_name = o.table_name AND f.target = 'prod'
        WHERE r.lifecycle_state = 'ACTIVE'
          AND o.engine IN ('PYTHON', 'KAFKA')
          AND o.cutover_state <> 'PAUSED'
          AND COALESCE((r.labels ->> 'synthetic')::boolean, false) = false
          AND (f.last_applied_at IS NULL OR f.last_applied_at < NOW() - make_interval(secs => %s))
        ORDER BY age_seconds DESC NULLS FIRST
        """,
        (slo_seconds,),
    )
    rows = cur.fetchall()
    breaches = [
        {
            "source_id": r[0],
            "table_name": r[1],
            "engine": r[2],
            "last_applied_at": r[3],
            "age_seconds": r[4],
        }
        for r in rows
    ]
    return build_freshness_alerts(breaches, slo_seconds=slo_seconds)


def detect_dead_letter_spikes(conn: Any, threshold: int, window_minutes: int) -> list[DetectedAlert]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT table_name, SUM(events_dead_lettered) AS dead_letter_count
        FROM meta.ingestion_audit
        WHERE minute_bucket >= NOW() - make_interval(mins => %s)
        GROUP BY table_name
        HAVING SUM(events_dead_lettered) > %s
        ORDER BY dead_letter_count DESC
        """,
        (window_minutes, threshold),
    )
    rows = cur.fetchall()
    return [
        DetectedAlert(
            alert_key=f"dead_letter:{r[0]}",
            alert_type="DEAD_LETTER",
            severity="CRITICAL",
            details={
                "table_name": r[0],
                "dead_letter_count": int(r[1]),
                "window_minutes": window_minutes,
                "threshold": threshold,
            },
        )
        for r in rows
    ]


def detect_failed_connectors(conn: Any) -> list[DetectedAlert]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT source_id, connector_name, connect_cluster, desired_state, observed_state,
               task_states, observed_at
        FROM meta.connector_state
        WHERE desired_state = 'RUNNING'
          AND (
            observed_state = 'FAILED'
            OR task_states @> '["FAILED"]'::jsonb
          )
        ORDER BY observed_at DESC
        """
    )
    rows = cur.fetchall()
    alerts: list[DetectedAlert] = []
    for r in rows:
        tasks = r[5] if isinstance(r[5], list) else (json.loads(r[5]) if isinstance(r[5], str) else [])
        alerts.append(
            DetectedAlert(
                alert_key=f"connector:{r[0]}",
                alert_type="CONNECTOR_FAILED",
                severity="CRITICAL",
                details={
                    "source_id": r[0],
                    "connector_name": r[1],
                    "cluster": r[2],
                    "desired_state": r[3],
                    "observed_state": r[4],
                    "task_states": tasks,
                },
            )
        )
    return alerts


def detect_stuck_tombstones(conn: Any, max_hours: int) -> list[DetectedAlert]:
    cur = conn.cursor()
    cur.execute(
        """
        SELECT source_id, tenant_id, updated_at,
               EXTRACT(EPOCH FROM (NOW() - updated_at))::bigint AS age_seconds
        FROM meta.source_registry
        WHERE lifecycle_state = 'RETIRED'
          AND COALESCE((labels ->> 'forget_after_cleanup')::boolean, false) = true
          AND updated_at < NOW() - make_interval(hours => %s)
        ORDER BY updated_at ASC
        """,
        (max_hours,),
    )
    rows = cur.fetchall()
    alerts: list[DetectedAlert] = []
    for r in rows:
        stuck_hours = round(r[3] / 3600, 1) if r[3] is not None else None
        alerts.append(
            DetectedAlert(
                alert_key=f"tombstone:{r[0]}",
                alert_type="TOMBSTONE_STUCK",
                severity="WARNING",
                details={
                    "source_id": r[0],
                    "tenant_id": r[1],
                    "stuck_hours": stuck_hours,
                    "threshold_hours": max_hours,
                    "updated_at": str(r[2]) if r[2] else None,
                },
            )
        )
    return alerts


def _insert_outbox_event(
    cur: Any,
    alert_key: str,
    alert_type: str,
    event_type: str,
    severity: str,
    payload: dict[str, Any],
) -> None:
    cur.execute(
        """
        INSERT INTO meta.alert_outbox (
            event_id, alert_key, alert_type, event_type, severity, payload, status, next_attempt_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, 'PENDING', NOW())
        """,
        (payload["event_id"], alert_key, alert_type, event_type, severity, json.dumps(payload)),
    )


def _enqueue_outbox_events(
    cur: Any,
    event_type: str,
    alerts: list[DetectedAlert],
    config: AlertConfig,
    now_iso: str,
) -> int:
    by_type: dict[str, list[DetectedAlert]] = {}
    for alert in alerts:
        by_type.setdefault(alert.alert_type, []).append(alert)

    enqueued = 0
    for alert_type, items in by_type.items():
        if len(items) <= config.group_threshold:
            for item in items:
                event_id = str(uuid4())
                payload = {
                    "event_id": event_id,
                    "event_type": event_type,
                    "alert_key": item.alert_key,
                    "alert_type": alert_type,
                    "severity": item.severity,
                    "environment": config.environment,
                    "timestamp": now_iso,
                    "details": item.details,
                }
                _insert_outbox_event(cur, item.alert_key, alert_type, event_type, item.severity, payload)
                enqueued += 1
        else:
            event_id = str(uuid4())
            group_key = f"group:{alert_type}"
            severity = "CRITICAL" if any(i.severity == "CRITICAL" for i in items) else "WARNING"
            sample = [
                {
                    "alert_key": item.alert_key,
                    **{k: item.details[k] for k in ("source_id", "table_name", "connector_name") if k in item.details},
                }
                for item in items[: config.group_sample_size]
            ]
            payload = {
                "event_id": event_id,
                "event_type": event_type,
                "alert_key": group_key,
                "alert_type": alert_type,
                "severity": severity,
                "grouped": True,
                "environment": config.environment,
                "timestamp": now_iso,
                "details": {
                    "total_count": len(items),
                    "sample_count": len(sample),
                    "sample": sample,
                },
            }
            _insert_outbox_event(cur, group_key, alert_type, event_type, severity, payload)
            enqueued += 1
    return enqueued


def evaluate_alerts(conn: Any, config: AlertConfig) -> dict[str, int]:
    try:
        cur = conn.cursor()
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('meta.alert_state'))")

        active_alerts: dict[str, DetectedAlert] = {}
        for detector_alerts in (
            detect_freshness_breaches(conn, slo_seconds=config.freshness_slo_seconds),
            detect_dead_letter_spikes(conn, config.dead_letter_threshold, config.dead_letter_window_minutes),
            detect_failed_connectors(conn),
            detect_stuck_tombstones(conn, config.tombstone_max_hours),
        ):
            for a in detector_alerts:
                active_alerts[a.alert_key] = a

        cur.execute("SELECT alert_key, alert_type, status, severity, details FROM meta.alert_state ORDER BY alert_key")
        existing_rows = cur.fetchall()
        existing_states: dict[str, dict[str, Any]] = {
            r[0]: {
                "alert_type": r[1],
                "status": r[2],
                "severity": r[3],
                "details": r[4] if isinstance(r[4], dict) else (json.loads(r[4]) if r[4] else {}),
            }
            for r in existing_rows
        }

        now_iso = datetime.now(UTC).isoformat()
        newly_firing: list[DetectedAlert] = []
        suppressed_firing = 0
        newly_resolved: list[DetectedAlert] = []

        for key, alert in active_alerts.items():
            existing = existing_states.get(key)
            if not existing or existing["status"] == "RESOLVED":
                cur.execute(
                    """
                    INSERT INTO meta.alert_state (
                        alert_key, alert_type, status, severity, first_fired_at, last_fired_at,
                        resolved_at, details, updated_at
                    )
                    VALUES (%s, %s, 'FIRING', %s, NOW(), NOW(), NULL, %s, NOW())
                    ON CONFLICT (alert_key) DO UPDATE SET
                        status = 'FIRING',
                        severity = EXCLUDED.severity,
                        first_fired_at = NOW(),
                        last_fired_at = NOW(),
                        resolved_at = NULL,
                        details = EXCLUDED.details,
                        updated_at = NOW()
                    """,
                    (key, alert.alert_type, alert.severity, json.dumps(alert.details)),
                )
                newly_firing.append(alert)
            else:
                cur.execute(
                    """
                    UPDATE meta.alert_state
                    SET last_fired_at = NOW(), details = %s, updated_at = NOW()
                    WHERE alert_key = %s
                    """,
                    (json.dumps(alert.details), key),
                )
                suppressed_firing += 1

        for key, state in existing_states.items():
            if state["status"] == "FIRING" and key not in active_alerts:
                cur.execute(
                    """
                    UPDATE meta.alert_state
                    SET status = 'RESOLVED', resolved_at = NOW(), updated_at = NOW()
                    WHERE alert_key = %s
                    """,
                    (key,),
                )
                newly_resolved.append(
                    DetectedAlert(
                        alert_key=key,
                        alert_type=state["alert_type"],
                        severity=state["severity"],
                        details=state.get("details") or {},
                    )
                )

        outbox_events = _enqueue_outbox_events(cur, "ALERT_FIRING", newly_firing, config, now_iso)
        outbox_events += _enqueue_outbox_events(cur, "ALERT_RESOLVED", newly_resolved, config, now_iso)

        conn.commit()
        return {
            "active_count": len(active_alerts),
            "new_firing": len(newly_firing),
            "suppressed_firing": suppressed_firing,
            "resolved": len(newly_resolved),
            "outbox_events": outbox_events,
        }
    except Exception:
        conn.rollback()
        raise


def compute_backoff_seconds(attempts: int) -> int:
    base = 60 * (2 ** min(max(attempts, 0), 6))
    return min(max(int(base * random.uniform(0.8, 1.2)), 1), 3600)


def _sanitize_delivery_error(exc: Exception) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        return f"HTTPError: {exc.code}"
    if isinstance(exc, urllib.error.URLError):
        reason = getattr(exc, "reason", None)
        reason_name = type(reason).__name__ if isinstance(reason, Exception) else type(exc).__name__
        return f"URLError: {reason_name}"
    if isinstance(exc, TimeoutError):
        return "TimeoutError"
    return type(exc).__name__


def _classify_http_status(status_code: int) -> tuple[bool, str | None]:
    if 200 <= status_code < 300:
        return False, None
    if 300 <= status_code < 400:
        return True, f"HTTPError: {status_code}"
    if 400 <= status_code < 500 and status_code not in (408, 429):
        return True, f"HTTPError: {status_code}"
    return False, f"HTTPError: {status_code}"


def _deliver_webhook(payload: dict[str, Any], config: AlertConfig) -> tuple[bool, str | None]:
    headers: dict[str, str] = {
        "Content-Type": "application/json",
        "User-Agent": "Apache-Fineract-BI-Alerts/1.0",
    }
    if config.webhook_headers:
        headers.update(config.webhook_headers)

    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(config.webhook_url, data=data, headers=headers, method="POST")

    try:
        with _WEBHOOK_OPENER.open(req, timeout=config.webhook_timeout_seconds) as resp:
            status_code = getattr(resp, "status", 200)
            return _classify_http_status(status_code)
    except urllib.error.HTTPError as exc:
        with suppress(Exception):
            exc.close()
        return _classify_http_status(exc.code)
    except Exception as exc:
        return False, _sanitize_delivery_error(exc)


def flush_outbox(conn: Any, config: AlertConfig, limit: int = DEFAULT_FLUSH_LIMIT) -> dict[str, Any]:
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if not config.webhook_url:
        return {"dispatched": 0, "failed": 0, "abandoned": 0, "reclaimed": 0, "status": "disabled"}

    # webhook_timeout_seconds is per socket operation, not an absolute wall-clock
    # bound, so batch_size * timeout is a heuristic lower bound on delivery time.
    safety_margin = min(_LEASE_MARGIN_SECONDS, config.claim_lease_seconds * 0.25)
    usable_seconds = config.claim_lease_seconds - safety_margin
    max_safe_batch = int(usable_seconds // config.webhook_timeout_seconds)
    if max_safe_batch < 1:
        raise ValueError(
            f"claim_lease_seconds ({config.claim_lease_seconds}) is too short relative to "
            f"webhook_timeout_seconds ({config.webhook_timeout_seconds}) to safely deliver "
            f"even one event (usable window {usable_seconds:.0f}s after {safety_margin:.0f}s margin)"
        )
    effective_limit = min(limit, max_safe_batch)
    if effective_limit < limit:
        log.warning(
            "Clamping flush_outbox batch limit from %s to %s so delivery fits within claim_lease_seconds=%s "
            "(webhook_timeout_seconds=%s, usable_window=%.0fs). Note: urllib's timeout is per socket "
            "operation, not a total request deadline, so this is a heuristic safety bound.",
            limit,
            effective_limit,
            config.claim_lease_seconds,
            config.webhook_timeout_seconds,
            usable_seconds,
        )

    try:
        cur = conn.cursor()
        cur.execute(
            """
            WITH expired AS (
                SELECT event_id
                FROM meta.alert_outbox
                WHERE status = 'CLAIMED'
                  AND claimed_at < NOW() - make_interval(secs => %s)
                FOR UPDATE SKIP LOCKED
            )
            UPDATE meta.alert_outbox o
            SET status = CASE WHEN o.attempts + 1 >= %s THEN 'ABANDONED' ELSE 'PENDING' END,
                attempts = o.attempts + 1,
                claimed_at = NULL,
                last_attempt_at = NOW(),
                next_attempt_at = CASE WHEN o.attempts + 1 >= %s THEN o.next_attempt_at ELSE NOW() END,
                last_error = 'ClaimLeaseExpired'
            FROM expired e
            WHERE o.event_id = e.event_id
            RETURNING o.event_id, o.status
            """,
            (config.claim_lease_seconds, config.max_attempts, config.max_attempts),
        )
        reclaimed_rows = cur.fetchall()
        reclaimed = len(reclaimed_rows)
        reclaimed_abandoned = sum(1 for _, st in reclaimed_rows if st == "ABANDONED")

        cur.execute(
            """
            WITH batch AS (
                SELECT event_id
                FROM meta.alert_outbox
                WHERE status = 'PENDING'
                  AND next_attempt_at <= NOW()
                ORDER BY
                    CASE severity WHEN 'CRITICAL' THEN 0 ELSE 1 END,
                    attempts ASC,
                    created_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED
            )
            UPDATE meta.alert_outbox o
            SET status = 'CLAIMED',
                claimed_at = clock_timestamp()
            FROM batch b
            WHERE o.event_id = b.event_id
            RETURNING o.event_id, o.payload, o.attempts, o.claimed_at
            """,
            (effective_limit,),
        )
        claimed_rows = cur.fetchall()
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    if not claimed_rows:
        return {
            "dispatched": 0,
            "failed": 0,
            "abandoned": reclaimed_abandoned,
            "reclaimed": reclaimed,
            "status": "idle",
        }

    outcomes: list[tuple[Any, Any, int, bool, str | None]] = []
    for event_id, payload_raw, attempts, claimed_at in claimed_rows:
        payload = payload_raw if isinstance(payload_raw, dict) else json.loads(payload_raw)
        is_permanent, delivery_error = _deliver_webhook(payload, config)
        outcomes.append((event_id, claimed_at, attempts, is_permanent, delivery_error))

    dispatched = 0
    failed = 0
    abandoned = reclaimed_abandoned

    try:
        cur = conn.cursor()
        for event_id, claimed_at, attempts, is_permanent, delivery_error in outcomes:
            if delivery_error is None:
                cur.execute(
                    """
                    UPDATE meta.alert_outbox
                    SET status = 'SENT',
                        sent_at = NOW(),
                        claimed_at = NULL,
                        attempts = attempts + 1,
                        last_attempt_at = NOW(),
                        last_error = NULL
                    WHERE event_id = %s
                      AND status = 'CLAIMED'
                      AND claimed_at = %s
                    """,
                    (event_id, claimed_at),
                )
                if cur.rowcount == 1:
                    dispatched += 1
            elif is_permanent or (attempts + 1 >= config.max_attempts):
                cur.execute(
                    """
                    UPDATE meta.alert_outbox
                    SET status = 'ABANDONED',
                        claimed_at = NULL,
                        attempts = attempts + 1,
                        last_attempt_at = NOW(),
                        last_error = %s
                    WHERE event_id = %s
                      AND status = 'CLAIMED'
                      AND claimed_at = %s
                    """,
                    (delivery_error, event_id, claimed_at),
                )
                if cur.rowcount == 1:
                    failed += 1
                    abandoned += 1
            else:
                backoff = compute_backoff_seconds(attempts)
                cur.execute(
                    """
                    UPDATE meta.alert_outbox
                    SET status = 'PENDING',
                        claimed_at = NULL,
                        attempts = attempts + 1,
                        last_attempt_at = NOW(),
                        next_attempt_at = NOW() + make_interval(secs => %s),
                        last_error = %s
                    WHERE event_id = %s
                      AND status = 'CLAIMED'
                      AND claimed_at = %s
                    """,
                    (backoff, delivery_error, event_id, claimed_at),
                )
                if cur.rowcount == 1:
                    failed += 1

        conn.commit()
        return {
            "dispatched": dispatched,
            "failed": failed,
            "abandoned": abandoned,
            "reclaimed": reclaimed,
            "status": "processed",
        }
    except Exception:
        conn.rollback()
        raise


def purge_alert_history(
    conn: Any,
    retention_days: int | None = None,
    config: AlertConfig | None = None,
) -> dict[str, Any]:
    if retention_days is not None:
        effective_days = retention_days
    elif config is not None:
        effective_days = config.retention_days
    else:
        effective_days = int(os.getenv("FBI_ALERT_RETENTION_DAYS", "90"))

    if effective_days < 0:
        raise ValueError("retention_days must be non-negative")

    try:
        cur = conn.cursor()
        cur.execute("SELECT meta.purge_alert_history(%s)", (effective_days,))
        row = cur.fetchone()
        conn.commit()
        res = row[0] if row else {}
        return res if isinstance(res, dict) else json.loads(res)
    except Exception:
        conn.rollback()
        raise
