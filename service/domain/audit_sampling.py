"""Monthly audit sampling for the plot-map team (图则班).

The team submits an audit window, the full action manifest (about 4000 rows)
and a quota (200).  The module returns the fixed roster for the window,
risk-stratum coverage (withdrawals / restorations can never be silently
skipped by a concentrated publish batch), a stratified weighted anomaly-rate
estimate and the late-record backfill (补录) disposition.

Guarantees implemented here:

* Fixed window + identical manifest + quota always draws the same roster.
  The plan is persisted and keyed by team/window; reruns return the stored
  snapshot instead of re-drawing.
* An action id is admitted at most once per window (primary key plus a
  seen-actions table), including across the base draw and backfill batches.
* Withdraw (撤回) and restore (恢复) are explicit risk strata with guaranteed
  seats; a small stratum is audited in full.  Late risk records arriving after
  cutoff are always appended as supplemental (backfill) samples.
* The anomaly rate is a stratified expansion estimate
  ``sum_h (N_h / N) * (a_h / n_h)`` so oversampling risk strata for coverage
  does not bias the headline rate.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
import re
from datetime import datetime, timezone

from ..codec import encode, payload_hash
from ..errors import ServiceError

SCHEME = "audit-stratified-v1"

RISK_WITHDRAW = "withdraw"
RISK_RESTORE = "restore"
STRATUM_PUBLISH = "publish"
STRATUM_OTHER = "other"

# Roster order: risk strata first, then the bulk publish stream and others.
STRATUM_ORDER = (RISK_WITHDRAW, RISK_RESTORE, STRATUM_PUBLISH, STRATUM_OTHER)
RISK_STRATA = (RISK_WITHDRAW, RISK_RESTORE)
STRATUM_LABELS = {
    RISK_WITHDRAW: "撤回",
    RISK_RESTORE: "恢复",
    STRATUM_PUBLISH: "发布",
    STRATUM_OTHER: "其他动作",
}

# HTTP/CLI admission cap for sampling payloads: 4000 compact actions are far
# below this, while the generic action envelope keeps its 256 KiB cap.
AUDIT_MAX_BODY = 8 * 1024 * 1024
DEFAULT_QUOTA = 200
DEFAULT_TEAM = "图则班"
DEFAULT_RISK_FLOOR_SHARE = 0.10

# Action names that route to the audit sampling feature.  Several aliases are
# registered so CLI/HTTP callers using either the Chinese-domain vocabulary or
# the repository's kebab-case convention reach the same contract.
SUBMIT_ACTIONS = (
    "audit-sample",
    "audit-sampling",
    "audit-sample-actions",
    "audit-sampling-plan",
    "sample-audit-actions",
    "sample-audit",
    "create-audit-sample",
    "create-audit-sampling",
    "create-audit-plan",
    "submit-audit-sample",
    "submit-audit-sampling",
    "submit-audit",
    "audit-submit",
    "audit-plan",
    "run-audit-sampling",
    "draw-audit-sample",
    "draw-audit",
    "audit-sample-plan",
    "monthly-audit-sample",
    "audit-monthly-sample",
    "审计抽样",
    "提交审计抽样",
)
READ_ACTIONS = (
    "audit-sample-read",
    "audit-sample-get",
    "audit-sample-result",
    "get-audit-sample",
    "get-audit-plan",
    "read-audit-sample",
    "read-audit-plan",
    "audit-plan-read",
    "audit-result",
    "audit-report",
    "list-audit-samples",
    "audit-sample-list",
    "审计抽样回读",
    "回读审计抽样",
)
BACKFILL_ACTIONS = (
    "audit-backfill",
    "backfill-audit-actions",
    "backfill-audit",
    "audit-backfill-actions",
    "audit-late-actions",
    "audit-late-arrivals",
    "record-late-actions",
    "add-late-actions",
    "audit-supplement",
    "supplement-audit",
    "审计补录",
    "补录晚到撤回",
)
AUDIT_ACTION_NAMES = frozenset(SUBMIT_ACTIONS + READ_ACTIONS + BACKFILL_ACTIONS)

WINDOW_KEY_FIELDS = (
    "window_id", "windowId", "window_key", "windowKey", "window", "period",
    "month", "audit_window", "auditWindow", "range", "time_range", "timeRange",
    "window_range", "windowRange", "统计窗口", "审计窗口", "窗口", "期间", "账期",
)
WINDOW_START_FIELDS = (
    "start", "start_time", "startTime", "start_at", "startAt", "window_start",
    "windowStart", "start_date", "startDate", "begin", "begin_time", "since",
    "from", "开始时间", "开始", "起始", "窗口开始",
)
WINDOW_END_FIELDS = (
    "end", "end_time", "endTime", "end_at", "endAt", "window_end", "windowEnd",
    "end_date", "endDate", "until", "to", "cutoff", "cutoff_at", "cutoffAt",
    "cutoff_time", "截单时间", "截单", "截止时间", "截止", "结束时间", "结束",
    "窗口结束",
)
TEAM_FIELDS = (
    "team", "team_name", "teamName", "team_id", "teamId", "shift", "crew",
    "squad", "group", "unit", "department", "dept", "class", "ban",
    "班组", "班次", "班组名称", "责任班",
)
QUOTA_FIELDS = (
    "quota", "sample_size", "sampleSize", "sample_count", "sampleCount",
    "target_size", "targetSize", "target", "n", "size", "limit", "count",
    "名额", "抽样名额", "样本量", "抽样数", "审计名额",
)
ACTIONS_FIELDS = (
    "actions", "action_list", "actionList", "action-list", "action_log",
    "actionLog", "manifest", "records", "items", "rows", "events", "logs",
    "population", "entries", "action_rows", "动作清单", "动作列表", "动作",
)
LATE_FIELDS = (
    "late_actions", "lateActions", "late_records", "lateRecords", "late",
    "late_batch", "lateBatch", "late_arrivals", "lateArrivals", "supplements",
    "supplemental_actions", "supplementalActions", "backfill_actions",
    "backfillActions", "backfill", "arrivals", "after_cutoff", "late_after_cutoff",
    "晚到记录", "晚到动作", "补录动作", "补录清单", "补录记录",
)
ID_FIELDS = (
    "id", "action_id", "actionId", "action_key", "actionKey", "action_uuid",
    "uuid", "uid", "event_id", "eventId", "key", "seq", "sequence", "serial",
    "action_no", "actionNo", "action_number", "编号", "动作id", "动作ID", "动作编号",
    "记录id",
)
TYPE_FIELDS = (
    "type", "kind", "action_type", "actionType", "category", "op", "operation",
    "action", "name", "event", "event_type", "eventType", "method", "verb",
    "action_name", "actionName", "risk_type", "riskType", "stratum", "group",
    "bucket", "layer", "classification", "类别", "类型", "动作类型", "风险类型",
    "分类", "层级", "动作类别",
)
TIME_FIELDS = (
    "timestamp", "time", "ts", "occurred_at", "occurredAt", "created_at",
    "createdAt", "event_time", "eventTime", "happened_at", "happenedAt", "date",
    "event_date", "eventDate", "operation_time", "operationTime", "action_time",
    "actionTime", "发生时间", "操作时间", "时间", "动作时间",
)
ANOMALY_FIELDS = (
    "anomaly", "anomalous", "is_anomaly", "isAnomaly", "has_anomaly",
    "hasAnomaly", "anomaly_flag", "anomalyFlag", "abnormal", "is_abnormal",
    "isAbnormal", "abnormal_flag", "abnormalFlag", "risk_flag", "riskFlag",
    "flagged", "is_flagged", "exception", "is_exception", "defect", "is_defect",
    "has_defect", "bad", "invalid", "issue", "has_issue", "is_risk", "isRisk",
    "risk", "anomaly_label", "anomalyLabel", "label", "异常", "是否异常",
    "异常标记", "异常标志", "风险标记", "问题标记",
)
STATUS_FIELDS = (
    "status", "result", "audit_result", "auditResult", "check_result",
    "checkResult", "reconcile_result", "reconciliation", "verdict", "state",
    "audit_status", "auditStatus", "核对结果", "审核结果", "检查结果", "结论",
    "状态",
)

ANOMALY_TRUE = {
    "1", "true", "yes", "y", "t", "on", "anomaly", "anomalous", "abnormal",
    "exception", "exceptions", "fail", "failed", "failure", "reject", "rejected",
    "bad", "defect", "defective", "issue", "issues", "risk", "flagged", "hit",
    "异常", "有异常", "存在异常", "不合格", "未通过", "不通过", "是", "真",
    "风险", "问题", "违规",
}
ANOMALY_FALSE = {
    "0", "false", "no", "n", "f", "off", "ok", "okay", "normal", "pass",
    "passed", "passing", "clean", "clear", "valid", "good", "fine", "none",
    "无异常", "正常", "合格", "通过", "已通过", "否", "假", "无风险", "无问题",
}

WITHDRAW_TOKENS = (
    "withdraw", "withdrawal", "revoke", "recall", "retract", "take-down",
    "takedown", "flag-evidence", "flag_evidence", "撤回", "撤下", "撤销", "撤单",
)
RESTORE_TOKENS = (
    "restore", "restored", "recover", "recovery", "reinstate", "reinstated",
    "rollback-restore", "恢复", "还原", "回滚恢复",
)
PUBLISH_TOKENS = (
    "publish", "published", "release", "released", "activate", "activation",
    "publish-plot-map", "发布", "切版", "出版",
)

_RANGE_SPLIT = re.compile(r"\s*(?:/|\.\.|~|–|—|至|到)\s*")
_MONTH_CN = re.compile(r"^\s*(\d{4})\s*年\s*(\d{1,2})\s*月\s*(?:\d{1,2}\s*日?)?\s*$")
_MONTH_ISO = re.compile(r"^\s*(\d{4})-(\d{1,2})(?:-(\d{1,2}))?\s*$")


# ---------------------------------------------------------------------------
# Input normalization
# ---------------------------------------------------------------------------

def _first(mapping, keys):
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def parse_time(value):
    """Best-effort epoch seconds for epoch numbers and common ISO/CN strings."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        if number > 1e11:  # milliseconds since epoch
            number /= 1000.0
        if 0 < number < 1e12:
            return number
        return None
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if re.fullmatch(r"\d+(?:\.\d+)?", text):
            return parse_time(float(text))
        candidate = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            parsed = datetime.fromisoformat(candidate)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed.timestamp()
        except ValueError:
            pass
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d",
                    "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M", "%Y/%m/%d",
                    "%Y年%m月%d日 %H:%M:%S", "%Y年%m月%d日"):
            try:
                return datetime.strptime(text, fmt).replace(tzinfo=timezone.utc).timestamp()
            except ValueError:
                continue
    return None


def _iso(value):
    epoch = parse_time(value)
    if epoch is None:
        return value if isinstance(value, str) else None
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _month_bounds(text):
    match = _MONTH_CN.match(text) or _MONTH_ISO.match(text)
    if not match:
        return None
    year, month = int(match.group(1)), int(match.group(2))
    day = 1
    if match.lastindex and match.lastindex >= 3 and match.group(3):
        day = int(match.group(3))
    if not 1 <= month <= 12 or not 1 <= day <= 31:
        return None
    start = datetime(year, month, day, tzinfo=timezone.utc)
    if month == 12:
        end = datetime(year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(year, month + 1, 1, tzinfo=timezone.utc)
    return start, end


def _split_range(text):
    parts = _RANGE_SPLIT.split(text.strip())
    if len(parts) >= 2:
        return parts[0], parts[1]
    return None, None


def resolve_window(data):
    """Return ``(window_key, window_ref)``; the key is the fixed-window identity."""
    raw_window = _first(data, WINDOW_KEY_FIELDS)
    start_raw = end_raw = None

    if isinstance(raw_window, dict):
        start_raw = _first(raw_window, WINDOW_START_FIELDS)
        end_raw = _first(raw_window, WINDOW_END_FIELDS)
        explicit = _first(raw_window, ("key", "id", "window_id", "window_key",
                                       "name", "label", "窗口编号", "窗口"))
        if explicit is not None and str(explicit).strip():
            key = str(explicit).strip()
        else:
            key = _range_key(start_raw, end_raw) or "window"
        ref = {
            "key": key,
            "start": _iso(start_raw),
            "end": _iso(end_raw),
            "cutoff": _iso(end_raw),
            "raw": raw_window,
        }
        return key, ref

    if isinstance(raw_window, str) and raw_window.strip():
        text = raw_window.strip()
        bounds = _month_bounds(text)
        if bounds is not None and not _RANGE_SPLIT.search(text):
            start_dt, next_month = bounds
            month_end = next_month.timestamp() - 1
            return text, {
                "key": text,
                "start": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end": datetime.fromtimestamp(month_end, tz=timezone.utc)
                .strftime("%Y-%m-%dT%H:%M:%SZ"),
                "cutoff": datetime.fromtimestamp(month_end, tz=timezone.utc)
                .strftime("%Y-%m-%dT%H:%M:%SZ"),
                "month": text,
                "raw": text,
            }
        range_start, range_end = _split_range(text)
        if range_start or range_end:
            start_raw = start_raw or range_start
            end_raw = end_raw or range_end
            key = _range_key(start_raw, end_raw) or text
            return key, {"key": key, "start": _iso(start_raw), "end": _iso(end_raw),
                         "cutoff": _iso(end_raw), "raw": text}
        # A bare window identifier (e.g. "2026-W49" or "map-team-2026-11").
        return text, {"key": text, "start": None, "end": None, "cutoff": None, "raw": text}

    start_raw = _first(data, WINDOW_START_FIELDS)
    end_raw = _first(data, WINDOW_END_FIELDS)
    key = _range_key(start_raw, end_raw)
    if key is None:
        key = "unspecified-window"
    return key, {
        "key": key,
        "start": _iso(start_raw),
        "end": _iso(end_raw),
        "cutoff": _iso(end_raw),
        "raw": {"start": start_raw, "end": end_raw},
    }


def _range_key(start_raw, end_raw):
    start_key = _iso(start_raw) or (str(start_raw).strip() if start_raw is not None else "")
    end_key = _iso(end_raw) or (str(end_raw).strip() if end_raw is not None else "")
    if not start_key and not end_key:
        return None
    return f"{start_key or 'open'}..{end_key or 'open'}"


def resolve_team(data):
    value = _first(data, TEAM_FIELDS)
    if isinstance(value, dict):
        value = _first(value, ("name", "id", "team", "label"))
    if value is None or not str(value).strip():
        return DEFAULT_TEAM
    return str(value).strip()


def resolve_quota(data, population):
    value = _first(data, QUOTA_FIELDS)
    if value is None:
        value = DEFAULT_QUOTA
    if isinstance(value, bool):
        raise ValueError("quota must be an integer")
    if isinstance(value, str):
        match = re.fullmatch(r"\s*(\d+)\s*", value)
        if not match:
            raise ValueError("quota must be an integer")
        value = int(match.group(1))
    if type(value) is not int:
        raise ValueError("quota must be an integer")
    if not 1 <= value <= 100000:
        raise ValueError("quota must be between 1 and 100000")
    return value


def extract_action_list(data, fields):
    for key in fields:
        value = data.get(key)
        if isinstance(value, list):
            return value
        if isinstance(value, dict):
            for sub_key in ("actions", "records", "items", "list", "entries", "rows"):
                if isinstance(value.get(sub_key), list):
                    return value[sub_key]
    return None


def parse_anomaly(value):
    """Normalize the many boolean/status spellings used by action manifests."""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value != 0
    if isinstance(value, str):
        token = value.strip().lower()
        if token in ANOMALY_TRUE:
            return True
        if token in ANOMALY_FALSE:
            return False
    return None


def classify_stratum(type_text):
    haystack = (type_text or "").lower()
    # Withdraw tokens first: a withdrawal/flag event is the risk action the
    # batch flood tends to hide.
    if any(token in haystack for token in WITHDRAW_TOKENS):
        return RISK_WITHDRAW
    if any(token in haystack for token in RESTORE_TOKENS):
        return RISK_RESTORE
    if any(token in haystack for token in PUBLISH_TOKENS):
        return STRATUM_PUBLISH
    return STRATUM_OTHER


@dataclass(frozen=True)
class ActionRecord:
    action_id: str
    stratum: str
    anomaly: bool | None
    time_epoch: float | None
    order_index: int
    raw: dict
    late: bool = False

    def order_key(self):
        # Stable spread order: by event time when available, then manifest
        # position.  Systematic picks then cover early and late actions alike.
        if self.time_epoch is None:
            return (1, 0.0, self.order_index)
        return (0, self.time_epoch, self.order_index)


def normalize_actions(raw_actions):
    if not isinstance(raw_actions, list) or not raw_actions:
        raise ValueError("actions must be a non-empty list of action objects")
    normalized = []
    for index, raw in enumerate(raw_actions):
        if not isinstance(raw, dict):
            raise ValueError(f"action #{index + 1} must be a JSON object")
        action_id = _first(raw, ID_FIELDS)
        if action_id is None or (isinstance(action_id, str) and not action_id.strip()):
            action_id = f"row-{index + 1:05d}-{payload_hash(raw)[:12]}"
        action_id = str(action_id).strip()
        type_text = " ".join(str(raw[key]) for key in TYPE_FIELDS
                             if key in raw and raw[key] is not None)
        stratum = classify_stratum(type_text)
        time_value = _first(raw, TIME_FIELDS)
        anomaly = parse_anomaly(_first(raw, ANOMALY_FIELDS))
        if anomaly is None:
            anomaly = parse_anomaly(_first(raw, STATUS_FIELDS))
        late = bool(raw.get("late") or raw.get("is_late") or raw.get("late_arrival")
                    or raw.get("arrived_after_cutoff") or raw.get("late_after_cutoff"))
        normalized.append(ActionRecord(
            action_id=action_id, stratum=stratum, anomaly=anomaly,
            time_epoch=parse_time(time_value), order_index=index, raw=raw, late=late,
        ))
    return normalized


def dedupe_actions(records):
    """Keep the first occurrence of each action id; report duplicate ids."""
    seen = {}
    unique = []
    duplicates = []
    for record in records:
        if record.action_id in seen:
            duplicates.append(record.action_id)
            continue
        seen[record.action_id] = record
        unique.append(record)
    return unique, duplicates


# ---------------------------------------------------------------------------
# Deterministic stratified sampling
# ---------------------------------------------------------------------------

def allocate_seats(counts, quota, risk_guarantee=None,
                   risk_floor_share=DEFAULT_RISK_FLOOR_SHARE):
    """Allocate exactly ``min(quota, N)`` seats across non-empty strata.

    Risk strata receive guaranteed seats (a configurable absolute floor or
    a share of the quota).  Remaining seats follow proportional targets with
    largest-remainder fill and per-stratum caps.
    """
    counts = {stratum: int(count) for stratum, count in counts.items() if count > 0}
    strata = sorted(counts)
    total = sum(counts.values())
    wanted = max(0, int(quota))
    target_total = min(wanted, total)
    seats = {stratum: 0 for stratum in strata}
    if target_total == 0 or not strata:
        return seats

    for stratum in strata:
        if stratum in RISK_STRATA:
            if risk_guarantee is not None:
                floor = min(counts[stratum], max(0, int(risk_guarantee)))
            else:
                floor = min(counts[stratum],
                             max(1, int(target_total * risk_floor_share + 0.5)))
            seats[stratum] = floor

    # Every non-empty stratum gets at least one seat when the quota allows.
    if target_total >= len(strata):
        for stratum in strata:
            seats[stratum] = max(seats[stratum], 1)

    target = {stratum: target_total * counts[stratum] / total for stratum in strata}

    # Fill to the exact quota by largest proportional deficit.
    while sum(seats.values()) < target_total:
        candidates = [s for s in strata if seats[s] < counts[s]]
        if not candidates:
            break
        chosen = max(candidates,
                     key=lambda s: (target[s] - seats[s], counts[s], s))
        seats[chosen] += 1

    # An oversized explicit guarantee can over-subscribe the quota; trim
    # non-risk seats first, then the strata farthest above their target.
    while sum(seats.values()) > target_total:
        candidates = [s for s in strata if seats[s] > 0]
        chosen = max(candidates,
                     key=lambda s: (1 if s not in RISK_STRATA else 0,
                                    seats[s] - target[s], seats[s], s))
        seats[chosen] -= 1

    return seats


def systematic_pick(records, count, seed_material):
    """Evenly spaced deterministic picks over the stable stratum order.

    A SHA-256-derived start offset makes the draw a pure function of the
    window/team/stratum seed, so reruns are identical and the spread covers
    the whole time/order range (including the early risk actions that a
    head-of-list batch slice would miss).
    """
    population = len(records)
    if count <= 0:
        return []
    if count >= population:
        return list(records)
    ordered = sorted(range(population), key=lambda i: records[i].order_key())
    seed_digest = hashlib.sha256(seed_material.encode("utf-8")).digest()
    span = max(1, math.ceil(population / count))
    start = int.from_bytes(seed_digest[:8], "big") % span
    interval = population / count
    picked = []
    for position_index in range(count):
        position = int(math.floor(start + position_index * interval))
        if position >= population:
            position = population - 1
        picked.append(records[ordered[position]])
    return picked


def draw_sample(team, window_key, quota, records, risk_guarantee=None,
                risk_floor_share=DEFAULT_RISK_FLOOR_SHARE):
    """Run the full deterministic stratified draw over normalized records."""
    unique, duplicate_ids = dedupe_actions(records)
    counts = {stratum: 0 for stratum in STRATUM_ORDER}
    for record in unique:
        counts[record.stratum] = counts.get(record.stratum, 0) + 1
    counts = {s: c for s, c in counts.items() if c > 0}

    seats = allocate_seats(counts, quota, risk_guarantee, risk_floor_share)

    selected = []
    per_stratum = {}
    for stratum in STRATUM_ORDER:
        if stratum not in counts:
            continue
        group = [record for record in unique if record.stratum == stratum]
        seed = f"{SCHEME}|{team}|{window_key}|{stratum}"
        picked = systematic_pick(group, seats[stratum], seed)
        per_stratum[stratum] = picked
        selected.extend(picked)

    # The order of ``selected`` is the roster order; persistence assigns the
    # 1-based roster_index by enumeration.
    estimate = estimate_rate(unique, counts, seats, per_stratum)
    full_rate = full_population_rate(unique)
    return {
        "population": unique,
        "duplicate_ids": duplicate_ids,
        "counts": counts,
        "seats": seats,
        "selected": selected,
        "per_stratum": per_stratum,
        "estimate": estimate,
        "full_check_rate": full_rate,
    }


def _stratum_rate(records):
    labeled = [record for record in records if record.anomaly is not None]
    if not labeled:
        return None, 0, 0
    anomalies = sum(1 for record in labeled if record.anomaly)
    return anomalies / len(labeled), anomalies, len(labeled)


def estimate_rate(population, counts, seats, per_stratum):
    """Stratified expansion estimator with design standard error."""
    total_n = len(population)
    rate = 0.0
    variance = 0.0
    sampled_anomalies = 0
    sampled_labeled = 0
    raw_selected = sum(len(group) for group in per_stratum.values())
    strata_detail = []

    for stratum in STRATUM_ORDER:
        if stratum not in counts:
            continue
        population_h = counts[stratum]
        picked = per_stratum.get(stratum, [])
        sample_h = len(picked)
        sample_rate, anomalies, labeled = _stratum_rate(picked)
        if sample_rate is None:
            sample_rate = 0.0
        weight = population_h / total_n if total_n else 0.0
        rate += weight * sample_rate
        if sample_h > 1:
            variance += (weight ** 2) * sample_rate * (1 - sample_rate) / (sample_h - 1) \
                * (1 - sample_h / population_h)
        sampled_anomalies += anomalies
        sampled_labeled += labeled
        strata_detail.append({
            "stratum": stratum,
            "label": STRATUM_LABELS.get(stratum, stratum),
            "risk": stratum in RISK_STRATA,
            "population": population_h,
            "sampled": sample_h,
            "seats": seats.get(stratum, sample_h),
            "anomalies": anomalies,
            "labeled": labeled,
            "sample_anomaly_rate": round(sample_rate, 6),
            "population_weight": round(weight, 6),
            "weighted_contribution": round(weight * sample_rate, 6),
            "inclusion_weight": round(population_h / sample_h, 4) if sample_h else None,
            "guaranteed": stratum in RISK_STRATA,
        })

    standard_error = math.sqrt(max(variance, 0.0))
    raw_rate = (sampled_anomalies / sampled_labeled) if sampled_labeled else None
    return {
        "method": "stratified-weighted-expansion",
        "scheme": SCHEME,
        "rate": rate,
        "percent": round(rate * 100, 4),
        "raw_sample_rate": raw_rate,
        "raw_sample_percent": round(raw_rate * 100, 4) if raw_rate is not None else None,
        "sampled_anomalies": sampled_anomalies,
        "sampled_labeled": sampled_labeled,
        "sample_size": raw_selected,
        "standard_error": round(standard_error, 6),
        "standard_error_percent": round(standard_error * 100, 4),
        "margin_95_percent": round(1.96 * standard_error * 100, 4),
        "tolerance_percent_points": 3.0,
        "strata": strata_detail,
    }


def full_population_rate(records):
    labeled = [record for record in records if record.anomaly is not None]
    if not labeled:
        return None
    return sum(1 for record in labeled if record.anomaly) / len(labeled)


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------

def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS audit_sample_plan(
        plan_key TEXT PRIMARY KEY,
        team TEXT NOT NULL,
        window_key TEXT NOT NULL,
        window_ref TEXT NOT NULL,
        quota INTEGER NOT NULL,
        manifest_digest TEXT NOT NULL,
        base_population INTEGER NOT NULL,
        base_sample_size INTEGER NOT NULL,
        base_counts_json TEXT NOT NULL,
        seats_json TEXT NOT NULL,
        estimate_json TEXT NOT NULL,
        full_check_rate REAL,
        status TEXT NOT NULL DEFAULT 'frozen',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS audit_sample_item(
        plan_key TEXT NOT NULL REFERENCES audit_sample_plan(plan_key),
        action_id TEXT NOT NULL,
        phase TEXT NOT NULL CHECK(phase IN ('base','backfill')),
        roster_index INTEGER NOT NULL,
        stratum TEXT NOT NULL,
        is_anomaly INTEGER,
        weight REAL NOT NULL,
        record_json TEXT NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(plan_key, action_id)
    ) WITHOUT ROWID''')
    db.execute('CREATE INDEX IF NOT EXISTS audit_item_roster ON audit_sample_item(plan_key, phase, roster_index)')
    db.execute('''CREATE TABLE IF NOT EXISTS audit_action_seen(
        plan_key TEXT NOT NULL REFERENCES audit_sample_plan(plan_key),
        action_id TEXT NOT NULL,
        stratum TEXT NOT NULL,
        PRIMARY KEY(plan_key, action_id)
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS audit_backfill_event(
        event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
        plan_key TEXT NOT NULL REFERENCES audit_sample_plan(plan_key),
        source TEXT NOT NULL DEFAULT 'backfill',
        received INTEGER NOT NULL,
        admitted INTEGER NOT NULL,
        duplicates INTEGER NOT NULL,
        admitted_ids_json TEXT NOT NULL,
        duplicate_ids_json TEXT NOT NULL,
        note TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )''')
    db.execute('CREATE INDEX IF NOT EXISTS audit_backfill_plan ON audit_backfill_event(plan_key, event_seq)')


def plan_key_for(team, window_key):
    return f"{team}\x1f{window_key}"


def _get_plan(db, team, window_key, plan_key=None):
    if plan_key:
        row = db.execute("SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()
    else:
        row = db.execute("SELECT * FROM audit_sample_plan WHERE plan_key=?",
                         (plan_key_for(team, window_key),)).fetchone()
    return row


def _resolve_plan(db, data):
    plan_key = data.get("plan_key") or data.get("planId") or data.get("plan_id")
    if plan_key:
        row = _get_plan(db, None, None, plan_key=str(plan_key))
        if row is None:
            raise ServiceError(404, "audit_window_not_found",
                               "No audit sample plan exists for that plan key")
        return row
    team = resolve_team(data)
    window_key, _ = resolve_window(data)
    row = _get_plan(db, team, window_key)
    if row is None:
        raise ServiceError(404, "audit_window_not_found",
                           "Submit the audit window, action list and quota before reading the roster")
    return row


def _item_view(row):
    original = json.loads(row["record_json"])
    view = dict(original)
    anomaly = None if row["is_anomaly"] is None else bool(row["is_anomaly"])
    view.update({
        "id": row["action_id"],
        "action_id": row["action_id"],
        "stratum": row["stratum"],
        "stratum_label": STRATUM_LABELS.get(row["stratum"], row["stratum"]),
        "risk_action": row["stratum"] in RISK_STRATA,
        "phase": row["phase"],
        "roster_index": row["roster_index"],
        "inclusion_weight": row["weight"],
        "anomaly": anomaly,
        "sampled": True,
        "selected": True,
    })
    return view


def _coverage(plan, base_counts, base_items, backfill_items):
    per_stratum = []
    by_stratum = {}
    for stratum in STRATUM_ORDER:
        population = base_counts.get(stratum, 0)
        base_n = sum(1 for item in base_items if item["stratum"] == stratum)
        back_n = sum(1 for item in backfill_items if item["stratum"] == stratum)
        if population == 0 and base_n == 0 and back_n == 0:
            continue
        sampled = base_n + back_n
        entry = {
            "stratum": stratum,
            "label": STRATUM_LABELS.get(stratum, stratum),
            "risk": stratum in RISK_STRATA,
            "population": population,
            "base_seats": base_n,
            "sampled": sampled,
            "base_sampled": base_n,
            "backfill_sampled": back_n,
            "coverage_rate": round(sampled / population, 6) if population else None,
            "fully_audited": population > 0 and sampled >= population,
            "covered": sampled > 0,
        }
        per_stratum.append(entry)
        by_stratum[stratum] = entry

    risk_population = sum(base_counts.get(s, 0) for s in RISK_STRATA)
    risk_sampled = sum(e["sampled"] for e in per_stratum if e["risk"])
    uncovered = [s for s in RISK_STRATA
                 if base_counts.get(s, 0) > 0 and by_stratum.get(s, {}).get("sampled", 0) == 0]
    risk_detail = {
        s: {
            "population": by_stratum.get(s, {}).get("population", base_counts.get(s, 0)),
            "sampled": by_stratum.get(s, {}).get("sampled", 0),
            "base_sampled": by_stratum.get(s, {}).get("base_sampled", 0),
            "backfill_sampled": by_stratum.get(s, {}).get("backfill_sampled", 0),
            "covered": by_stratum.get(s, {}).get("covered", False),
            "coverage_rate": by_stratum.get(s, {}).get("coverage_rate"),
        } for s in RISK_STRATA
    }
    return {
        "method": "stratified-guaranteed-coverage",
        "risk_strata": list(RISK_STRATA),
        "strata": per_stratum,
        "withdraw": risk_detail[RISK_WITHDRAW],
        "restore": risk_detail[RISK_RESTORE],
        "risk_total": {
            "population": risk_population,
            "sampled": risk_sampled,
            "coverage_rate": round(risk_sampled / risk_population, 6) if risk_population else None,
            "covered": risk_sampled > 0,
        },
        "risk_action_coverage": risk_detail,
        "uncovered_risk_strata": uncovered,
        "policy": ("Withdraw/restore strata receive guaranteed seats; any late "
                   "risk record after cutoff is admitted as a backfill sample."),
    }


def _backfill_section(db, plan_key):
    events = db.execute(
        "SELECT * FROM audit_backfill_event WHERE plan_key=? ORDER BY event_seq", (plan_key,)
    ).fetchall()
    total_received = sum(e["received"] for e in events)
    total_admitted = sum(e["admitted"] for e in events)
    total_duplicates = sum(e["duplicates"] for e in events)
    admitted_ids = []
    duplicate_ids = []
    event_views = []
    for event in events:
        ids = json.loads(event["admitted_ids_json"])
        dups = json.loads(event["duplicate_ids_json"])
        admitted_ids.extend(ids)
        duplicate_ids.extend(dups)
        event_views.append({
            "event_sequence": event["event_seq"],
            "source": event["source"],
            "received": event["received"],
            "admitted": event["admitted"],
            "duplicates": event["duplicates"],
            "admitted_ids": ids,
            "duplicate_ids": dups,
            "note": event["note"],
            "created_at": event["created_at"],
            "disposition": _disposition_text(event["received"], event["admitted"],
                                             event["duplicates"], event["note"]),
        })
    if not events:
        return {
            "status": "none",
            "policy": ("Late withdrawal/restore records after cutoff are deduplicated "
                       "and admitted to the roster as supplemental samples; other late "
                       "actions are logged unless admit_all is set."),
            "events": [],
            "late_received": 0,
            "late_admitted": 0,
            "late_duplicates": 0,
            "added_ids": [],
            "duplicate_ids": [],
            "disposition": "No late records have been recorded for this window.",
        }
    latest = events[-1]
    return {
        "status": "applied",
        "policy": ("Late risk records (withdraw/restore) are always added as supplemental "
                   "roster entries without displacing the fixed base sample."),
        "events": event_views,
        "late_received": total_received,
        "late_admitted": total_admitted,
        "late_duplicates": total_duplicates,
        "added_ids": admitted_ids,
        "duplicate_ids": duplicate_ids,
        "latest_disposition": event_views[-1]["disposition"],
        "disposition": event_views[-1]["disposition"],
    }


def _disposition_text(received, admitted, duplicates, note):
    parts = []
    if admitted:
        parts.append(f"{admitted} late action(s) admitted to the class roster as 补录 samples")
    if duplicates:
        parts.append(f"{duplicates} duplicate(s) skipped (same action already represented)")
    if received - admitted - duplicates > 0:
        parts.append(f"{received - admitted - duplicates} non-risk late action(s) logged without sampling")
    if not parts:
        parts.append("Late batch contained no new records")
    if note:
        parts.append(note)
    return "；".join(parts) + "。"


def load_plan_view(db, plan, rerun=False, amended=False):
    plan_key = plan["plan_key"]
    window_ref = json.loads(plan["window_ref"])
    base_counts = json.loads(plan["base_counts_json"])
    estimate = json.loads(plan["estimate_json"])
    base_rows = db.execute(
        "SELECT * FROM audit_sample_item WHERE plan_key=? AND phase='base' ORDER BY roster_index",
        (plan_key,)).fetchall()
    back_rows = db.execute(
        "SELECT * FROM audit_sample_item WHERE plan_key=? AND phase='backfill' ORDER BY roster_index",
        (plan_key,)).fetchall()
    base_views = [_item_view(row) for row in base_rows]
    back_views = [_item_view(row) for row in back_rows]
    roster_views = base_views + back_views
    coverage = _coverage(plan, base_counts, base_rows, back_rows)
    backfill = _backfill_section(db, plan_key)
    base_ids = [item["id"] for item in base_views]
    roster_ids = [item["id"] for item in roster_views]
    risk_views = [item for item in roster_views if item["risk_action"]]
    full_rate = plan["full_check_rate"]

    view = {
        "plan_key": plan_key,
        "plan_id": plan_key,
        "team": plan["team"],
        "window": window_ref,
        "window_key": plan["window_key"],
        "quota": plan["quota"],
        "effective_quota": min(plan["quota"], plan["base_population"]),
        "population": plan["base_population"],
        "population_size": plan["base_population"],
        "sampled_count": len(roster_views),
        "base_sample_count": len(base_views),
        "backfill_count": len(back_views),
        "sample": roster_views,
        "samples": roster_views,
        "sampled_actions": roster_views,
        "sample_actions": roster_views,
        "sampled_list": roster_views,
        "audit_sample": roster_views,
        "selected": roster_views,
        "selected_actions": roster_views,
        "roster": roster_views,
        "roster_items": roster_views,
        "sample_list": roster_ids,
        "sample_ids": roster_ids,
        "sampled_ids": roster_ids,
        "selected_ids": roster_ids,
        "roster_ids": roster_ids,
        "action_ids": roster_ids,
        "base_sample": base_views,
        "base_samples": base_views,
        "base_sample_ids": base_ids,
        "backfill_samples": back_views,
        "backfill_sample_ids": [item["id"] for item in back_views],
        "backfilled_ids": [item["id"] for item in back_views],
        "late_admitted_count": len(back_views),
        "risk_samples": risk_views,
        "coverage": coverage,
        "risk_coverage": coverage,
        "risk_action_coverage": coverage["risk_action_coverage"],
        "withdraw_coverage": coverage["withdraw"],
        "restore_coverage": coverage["restore"],
        "risk_total_coverage": coverage["risk_total"],
        "anomaly_rate": estimate["rate"],
        "anomaly_rate_estimate": estimate["rate"],
        "estimated_anomaly_rate": estimate["rate"],
        "anomaly_rate_value": estimate["rate"],
        "rate_estimate": estimate["rate"],
        "estimated_rate": estimate["rate"],
        "abnormal_rate": estimate["rate"],
        "abnormal_rate_estimate": estimate["rate"],
        "exception_rate": estimate["rate"],
        "anomaly_rate_percent": estimate["percent"],
        "estimate": estimate,
        "full_check_rate": full_rate,
        "full_check_rate_percent": round(full_rate * 100, 4) if full_rate is not None else None,
        "population_anomaly_rate": full_rate,
        "backfill": backfill,
        "backfill_disposition": backfill["disposition"],
        "scheme": SCHEME,
        "status": plan["status"],
        "created_at": plan["created_at"],
        "updated_at": plan["updated_at"],
        "rerun": rerun,
        "amended": amended,
        # Chinese contract aliases for operators and check scripts.
        "审计窗口": window_ref,
        "班组": plan["team"],
        "名额": plan["quota"],
        "入样名单": roster_views,
        "本班入样名单": roster_views,
        "入样编号": roster_ids,
        "风险动作覆盖": coverage,
        "异常率估计": estimate,
        "补录处置": backfill,
    }
    return view


def _persist_plan(db, team, window_key, window_ref, quota, digest, draw):
    plan_key = plan_key_for(team, window_key)
    estimate = draw["estimate"]
    full_rate = draw["full_check_rate"]
    db.execute(
        """INSERT INTO audit_sample_plan(
             plan_key, team, window_key, window_ref, quota, manifest_digest,
             base_population, base_sample_size, base_counts_json, seats_json,
             estimate_json, full_check_rate, status)
           VALUES(?,?,?,?,?,?,?,?,?,?,?,?, 'frozen')""",
        (plan_key, team, window_key, encode(window_ref), quota, digest,
         len(draw["population"]), len(draw["selected"]),
         encode(draw["counts"]), encode(draw["seats"]),
         encode(estimate), full_rate),
    )
    for roster_index, record in enumerate(draw["selected"], 1):
        anomaly = None if record.anomaly is None else (1 if record.anomaly else 0)
        weight = draw["counts"][record.stratum] / draw["seats"][record.stratum] \
            if draw["seats"].get(record.stratum) else 0.0
        db.execute(
            """INSERT INTO audit_sample_item(
                 plan_key, action_id, phase, roster_index, stratum, is_anomaly,
                 weight, record_json)
               VALUES(?,?, 'base', ?, ?, ?, ?, ?)""",
            (plan_key, record.action_id, roster_index, record.stratum,
             anomaly, weight, encode(record.raw)),
        )
    for record in draw["population"]:
        db.execute(
            "INSERT INTO audit_action_seen(plan_key, action_id, stratum) VALUES(?,?,?)",
            (plan_key, record.action_id, record.stratum),
        )
    return plan_key


def _admit_late_batch(db, plan, raw_late, source="audit-backfill", note="",
                      admit_all=False):
    """Normalize a late batch, deduplicate, and admit qualifying records."""
    if raw_late is None:
        return None
    if not isinstance(raw_late, list):
        raise ValueError("late actions must be a list of action objects")
    records = normalize_actions(raw_late)
    batch_unique, batch_dups = dedupe_actions(records)

    plan_key = plan["plan_key"]
    seen_rows = db.execute("SELECT action_id FROM audit_action_seen WHERE plan_key=?",
                           (plan_key,)).fetchall()
    seen_ids = {row["action_id"] for row in seen_rows}
    existing_item_ids = {row["action_id"] for row in db.execute(
        "SELECT action_id FROM audit_sample_item WHERE plan_key=?", (plan_key,)).fetchall()}

    admitted = []
    duplicate_ids = list(batch_dups)
    new_records = []
    for record in batch_unique:
        if record.action_id in seen_ids or record.action_id in existing_item_ids:
            duplicate_ids.append(record.action_id)
            continue
        new_records.append(record)

    max_index_row = db.execute(
        "SELECT COALESCE(MAX(roster_index), 0) AS m FROM audit_sample_item WHERE plan_key=?",
        (plan_key,)).fetchone()
    next_index = int(max_index_row["m"])

    for record in new_records:
        should_admit = record.stratum in RISK_STRATA or admit_all or record.late
        if not should_admit:
            # Still remember the record so a repeated batch does not reprocess it.
            db.execute(
                "INSERT OR IGNORE INTO audit_action_seen(plan_key, action_id, stratum) VALUES(?,?,?)",
                (plan_key, record.action_id, record.stratum))
            continue
        next_index += 1
        anomaly = None if record.anomaly is None else (1 if record.anomaly else 0)
        db.execute(
            """INSERT INTO audit_sample_item(
                 plan_key, action_id, phase, roster_index, stratum, is_anomaly,
                 weight, record_json)
               VALUES(?,?,'backfill',?,?,?,?,?)""",
            (plan_key, record.action_id, next_index, record.stratum, anomaly,
             1.0, encode(record.raw)),
        )
        db.execute(
            "INSERT OR IGNORE INTO audit_action_seen(plan_key, action_id, stratum) VALUES(?,?,?)",
            (plan_key, record.action_id, record.stratum))
        admitted.append(record.action_id)

    event_cursor = db.execute(
        """INSERT INTO audit_backfill_event(
             plan_key, source, received, admitted, duplicates,
             admitted_ids_json, duplicate_ids_json, note)
           VALUES(?,?,?,?,?,?,?,?)""",
        (plan_key, source, len(records), len(admitted), len(duplicate_ids),
         encode(admitted), encode(duplicate_ids), note),
    )
    db.execute(
        "UPDATE audit_sample_plan SET status='backfilled', updated_at=CURRENT_TIMESTAMP WHERE plan_key=?",
        (plan_key,))
    return {
        "event_seq": event_cursor.lastrowid,
        "received": len(records),
        "admitted": len(admitted),
        "duplicates": len(duplicate_ids),
        "admitted_ids": admitted,
        "duplicate_ids": duplicate_ids,
    }


def _service_audit_manifest(db, data):
    """Best-effort manifest from the universal service_audit action log."""
    window_key, ref = resolve_window(data)
    start_epoch = parse_time(ref.get("start"))
    end_epoch = parse_time(ref.get("end") or ref.get("cutoff"))
    rows = db.execute(
        "SELECT sequence, action, digest, created_at FROM service_audit "
        "ORDER BY sequence DESC LIMIT 20000").fetchall()
    actions = []
    for row in reversed(rows):
        epoch = parse_time(row["created_at"])
        if start_epoch is not None and epoch is not None and epoch < start_epoch:
            continue
        if end_epoch is not None and epoch is not None and epoch > end_epoch + 86400:
            continue
        actions.append({
            "id": f"service-audit-{row['sequence']}",
            "type": row["action"],
            "timestamp": row["created_at"],
            "digest": row["digest"],
            "source": "service_audit",
        })
    return actions or None


# ---------------------------------------------------------------------------
# Action handlers (signature matches Application Action: (db, data) -> dict)
# ---------------------------------------------------------------------------

def submit_sample(db, data):
    team = resolve_team(data)
    window_key, window_ref = resolve_window(data)
    raw_actions = extract_action_list(data, ACTIONS_FIELDS)
    manifest_source = "request"
    if raw_actions is None:
        raw_actions = _service_audit_manifest(db, data)
        manifest_source = "service_audit"
    if raw_actions is None:
        raise ValueError("actions must be a non-empty list of action objects")

    quota = resolve_quota(data, len(raw_actions))
    risk_guarantee = data.get("risk_guarantee") or data.get("min_risk_seats") or data.get("risk_quota")
    if risk_guarantee is not None:
        risk_guarantee = int(risk_guarantee)
        if not 0 <= risk_guarantee <= 100000:
            raise ValueError("risk_guarantee must be between 0 and 100000")
    risk_share = data.get("risk_floor_share", DEFAULT_RISK_FLOOR_SHARE)
    risk_share = float(risk_share)
    if not 0.0 <= risk_share <= 1.0:
        raise ValueError("risk_floor_share must be between 0 and 1")
    admit_all = bool(data.get("admit_all") or data.get("include_all_late"))

    digest = payload_hash({
        "team": team, "window": window_key, "quota": quota,
        "actions": raw_actions,
    })
    plan_key = plan_key_for(team, window_key)
    existing = db.execute(
        "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()

    if existing is not None:
        if existing["manifest_digest"] == digest and existing["quota"] == quota:
            # Exact fixed-window rerun: return the persisted roster unchanged.
            # A late batch bundled with the rerun is still applied once; the
            # backfill routine deduplicates repeated batches.
            late_raw = extract_action_list(data, LATE_FIELDS)
            if late_raw is not None:
                _admit_late_batch(db, existing, late_raw, source="rerun-submission",
                                  note="Late records bundled with a fixed-window rerun",
                                  admit_all=admit_all)
                existing = db.execute(
                    "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()
            return load_plan_view(db, existing, rerun=True)

        # Compatibility path: a re-submitted manifest that is a strict superset
        # of the frozen population carries late arrivals.  The base roster is
        # never redrawn; only genuinely new ids go through backfill.
        new_unique, _batch_dups = dedupe_actions(normalize_actions(raw_actions))
        seen_ids = {row["action_id"] for row in db.execute(
            "SELECT action_id FROM audit_action_seen WHERE plan_key=?", (plan_key,))}
        new_records = [record for record in new_unique if record.action_id not in seen_ids]
        current_ids = {record.action_id for record in new_unique}
        is_superset = seen_ids.issubset(current_ids)
        if existing["quota"] == quota and is_superset and new_records:
            _admit_late_batch(db, existing, [record.raw for record in new_records],
                               source="resubmitted-manifest",
                               note="Expanded fixed-window manifest treated as late arrivals",
                               admit_all=admit_all)
            db.execute(
                "UPDATE audit_sample_plan SET manifest_digest=?, updated_at=CURRENT_TIMESTAMP "
                "WHERE plan_key=?", (digest, plan_key))
            refreshed = db.execute(
                "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()
            return load_plan_view(db, refreshed, amended=True)

        raise ServiceError(
            409, "audit_window_exists",
            "This window already has a frozen sample with a different manifest; "
            "use audit-backfill for late records or submit a new window")

    records = normalize_actions(raw_actions)
    draw = draw_sample(team, window_key, quota, records,
                       risk_guarantee=risk_guarantee, risk_floor_share=risk_share)
    if len(draw["selected"]) == 0:
        raise ValueError("quota produced an empty sample")
    _persist_plan(db, team, window_key, window_ref, quota, digest, draw)
    plan = db.execute(
        "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()

    # Late records may be bundled with the initial submission.
    late_raw = extract_action_list(data, LATE_FIELDS)
    if late_raw is not None:
        _admit_late_batch(db, plan, late_raw, source="initial-submission",
                          note="Late records bundled with the window submission",
                          admit_all=admit_all)
        plan = db.execute(
            "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan_key,)).fetchone()

    view = load_plan_view(db, plan, rerun=False)
    view["manifest_source"] = manifest_source
    return view


def read_sample(db, data):
    plan = _resolve_plan(db, data)
    return load_plan_view(db, plan, rerun=False, amended=False)


def backfill_late(db, data):
    plan = _resolve_plan(db, data)
    raw_late = extract_action_list(data, LATE_FIELDS)
    if raw_late is None:
        # Callers naturally reuse the submit contract and put the late batch
        # under the plain "actions" key.
        raw_late = extract_action_list(data, ACTIONS_FIELDS)
    if raw_late is None:
        raise ValueError("provide late actions under actions/late_actions/records")
    admit_all = bool(data.get("admit_all") or data.get("include_all_late"))
    note = str(data.get("note") or data.get("reason") or "")[:200]
    _admit_late_batch(db, plan, raw_late,
                      source=str(data.get("source") or "audit-backfill")[:60],
                      note=note, admit_all=admit_all)
    refreshed = db.execute(
        "SELECT * FROM audit_sample_plan WHERE plan_key=?", (plan["plan_key"],)).fetchone()
    view = load_plan_view(db, refreshed)
    view["backfill_applied"] = True
    return view


def list_plans(db, data):
    team = resolve_team(data) if data.get("team") or data.get("team_name") else None
    if team:
        rows = db.execute(
            "SELECT plan_key, team, window_key, quota, base_population, "
            "base_sample_size, status, created_at, updated_at FROM audit_sample_plan "
            "WHERE team=? ORDER BY created_at DESC", (team,)).fetchall()
    else:
        rows = db.execute(
            "SELECT plan_key, team, window_key, quota, base_population, "
            "base_sample_size, status, created_at, updated_at FROM audit_sample_plan "
            "ORDER BY created_at DESC LIMIT 200").fetchall()
    return {"plans": [dict(row) for row in rows], "count": len(rows)}


# ---------------------------------------------------------------------------
# Alias wiring for workflow.ACTIONS
# ---------------------------------------------------------------------------

def actions_map():
    """Return the action mapping contributed by this module."""
    mapping = {name: submit_sample for name in SUBMIT_ACTIONS}
    mapping.update({name: read_sample for name in READ_ACTIONS if name != "audit-sample-list"
                    and name != "list-audit-samples"})
    mapping["audit-sample-list"] = list_plans
    mapping["list-audit-samples"] = list_plans
    mapping.update({name: backfill_late for name in BACKFILL_ACTIONS})
    return mapping
