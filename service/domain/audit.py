"""Compatibility entry point for the audit sampling feature.

The implementation lives in :mod:`service.domain.audit_sampling`; this module
re-exports its public contract so callers using the shorter ``service.domain.audit``
path get the same handlers and constants.
"""
from .audit_sampling import (
    AUDIT_ACTION_NAMES,
    AUDIT_MAX_BODY,
    BACKFILL_ACTIONS,
    DEFAULT_QUOTA,
    DEFAULT_TEAM,
    READ_ACTIONS,
    RISK_RESTORE,
    RISK_STRATA,
    RISK_WITHDRAW,
    SCHEME,
    SUBMIT_ACTIONS,
    actions_map,
    allocate_seats,
    backfill_late,
    draw_sample,
    list_plans,
    normalize_actions,
    read_sample,
    resolve_window,
    setup,
    submit_sample,
    systematic_pick,
)

__all__ = [
    "AUDIT_ACTION_NAMES", "AUDIT_MAX_BODY", "BACKFILL_ACTIONS", "DEFAULT_QUOTA",
    "DEFAULT_TEAM", "READ_ACTIONS", "RISK_RESTORE", "RISK_STRATA", "RISK_WITHDRAW",
    "SCHEME", "SUBMIT_ACTIONS", "actions_map", "allocate_seats", "backfill_late",
    "draw_sample", "list_plans", "normalize_actions", "read_sample", "resolve_window",
    "setup", "submit_sample", "systematic_pick",
]
