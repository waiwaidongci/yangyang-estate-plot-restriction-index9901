"""Capture the operator's observed result and safely replay current evidence."""
import json

from ..codec import encode, payload_hash
from ..errors import ServiceError
from . import journal, postings, semantics, withdrawals


def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS observation(
        case_id TEXT PRIMARY KEY, query TEXT NOT NULL, version INTEGER NOT NULL,
        signature TEXT NOT NULL, status TEXT NOT NULL, incident_sequence INTEGER NOT NULL,
        evidence_digests TEXT NOT NULL, entered_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS case_verdict(
        case_id TEXT NOT NULL REFERENCES observation(case_id), ordinal INTEGER NOT NULL,
        operator TEXT NOT NULL, verdict TEXT NOT NULL, note TEXT NOT NULL,
        checked_version INTEGER NOT NULL, checked_incidents INTEGER NOT NULL,
        checked_signature TEXT NOT NULL, assessed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(case_id,ordinal)
    ) WITHOUT ROWID''')


def live_search(db, data, version=None):
    prepared = semantics.query(data)
    current = journal.current(db) if version is None else version
    watermark = withdrawals.sequence(db)
    seen = postings.retrieve(db, current, semantics.terms(prepared))
    full, _ = withdrawals.overlay(seen, {})
    visible, held = withdrawals.overlay(seen, withdrawals.active(db, watermark))
    result = semantics.evaluate(visible, prepared)
    if held:
        reference = semantics.evaluate(full, prepared)
        if reference['outcome'] != result['outcome'] or reference['match_ids'] != result['match_ids']:
            result['outcome'] = 'evidence_withheld'
    return {'version': current, 'incident_sequence': watermark, **result, 'withheld': held}


def sign(result):
    observed = {key: value for key, value in result.items() if key not in ('version', 'incident_sequence')}
    return payload_hash(observed)


def fingerprint(result):
    return {row['id']: payload_hash(row) for row in result['matches'] if 'id' in row}


def capture(db, data):
    case_id = journal.identifier(data.get('case'), 'case')
    query = data.get('query')
    if not isinstance(query, dict):
        raise ValueError('query must be a JSON object')
    observed = live_search(db, query)
    if observed['version'] == 0:
        raise ServiceError(409, 'unpublished', 'Publish an evidence packet before capturing a query')
    old = db.execute('SELECT query,version,status,incident_sequence FROM observation WHERE case_id=?', (case_id,)).fetchone()
    if old:
        if json.loads(old['query']) != query:
            raise ServiceError(409, 'case_reused', 'Case identifier already binds another query')
        return {'case': case_id, 'version': old['version'], 'outcome': old['status'],
                'incident_sequence': old['incident_sequence'], 'created': False}
    db.execute('INSERT INTO observation(case_id,query,version,signature,status,incident_sequence,evidence_digests) VALUES(?,?,?,?,?,?,?)',
               (case_id, encode(query), observed['version'], sign(observed), observed['outcome'],
                observed['incident_sequence'], encode(fingerprint(observed))))
    return {'case': case_id, 'version': observed['version'], 'outcome': observed['outcome'],
            'incident_sequence': observed['incident_sequence'], 'created': True}


def load(db, data):
    case_id = journal.identifier(data.get('case'), 'case')
    row = db.execute('SELECT * FROM observation WHERE case_id=?', (case_id,)).fetchone()
    if row is None:
        raise ServiceError(404, 'case_unknown', 'The requested observation is missing')
    return row


def replay(db, data):
    old = load(db, data)
    query = json.loads(old['query'])
    saved = json.loads(old['evidence_digests'])
    live = live_search(db, query)
    current = fingerprint(live)
    archived = live_search(db, query, old['version'])
    return {'case': old['case_id'], 'original_outcome': old['status'], 'original_version': old['version'],
            'live_outcome': live['outcome'], 'live_version': live['version'], 'incident_sequence': live['incident_sequence'],
            'result_changed': old['signature'] != sign(live), 'original_release_view': archived,
            'new_matches': sorted(current.keys() - saved.keys()), 'removed_matches': sorted(saved.keys() - current.keys()),
            'updated_matches': sorted(key for key in saved.keys() & current.keys() if saved[key] != current[key])}


def review(db, data):
    observed = load(db, data)
    reviewer = journal.identifier(data.get('operator'), 'operator')
    note = journal.text(data.get('note'), 'note', 300)
    verdict = data.get('verdict')
    if verdict not in ('confirmed', 'needs_revision', 'hold_acknowledged'):
        raise ValueError('unknown review verdict')
    expected = journal.integer(data.get('expected_version'), 1, journal.MAX_SEQUENCE, 'expected_version')
    expected_incidents = journal.integer(data.get('expected_incident_sequence'), 0, journal.MAX_SEQUENCE, 'expected_incident_sequence')
    live = live_search(db, json.loads(observed['query']))
    if (expected, expected_incidents) != (live['version'], live['incident_sequence']):
        raise ServiceError(409, 'stale_evidence', 'Review must reference the current release and incident sequence')
    if verdict == 'confirmed' and live['outcome'] != semantics.CONFIRMED:
        raise ServiceError(409, 'interpretation_unresolved', 'This result needs a disposition before confirmation')
    if verdict == 'hold_acknowledged' and live['outcome'] != 'evidence_withheld':
        raise ServiceError(409, 'no_hold', 'The active result has no applicable withdrawal')
    order = db.execute('SELECT COALESCE(MAX(ordinal),0)+1 FROM case_verdict WHERE case_id=?', (observed['case_id'],)).fetchone()[0]
    db.execute('INSERT INTO case_verdict(case_id,ordinal,operator,verdict,note,checked_version,checked_incidents,checked_signature) VALUES(?,?,?,?,?,?,?,?)',
               (observed['case_id'], order, reviewer, verdict, note, expected, expected_incidents, sign(live)))
    return {'case': observed['case_id'], 'ordinal': order, 'verdict': verdict, 'outcome': live['outcome']}


def timeline(db, data):
    row = load(db, data)
    after = journal.integer(data.get('after', 0), 0, journal.MAX_SEQUENCE, 'after')
    limit = journal.integer(data.get('limit', 30), 1, 100, 'limit')
    reviews = db.execute('''SELECT ordinal,operator,verdict,note,checked_version,checked_incidents,assessed_at
        FROM case_verdict WHERE case_id=? AND ordinal>? ORDER BY ordinal LIMIT ?''', (row['case_id'], after, limit + 1)).fetchall()
    return {'case': row['case_id'], 'original_outcome': row['status'], 'version': row['version'],
            'reviews': [dict(item) for item in reviews[:limit]],
            'next_after': reviews[limit - 1]['ordinal'] if len(reviews) > limit else None}


def review_queue(db, data):
    before = data.get('before')
    if before is not None:
        journal.identifier(before, 'before')
    limit = journal.integer(data.get('limit', 20), 1, 60, 'limit')
    version = journal.current(db)
    current_incidents = withdrawals.sequence(db)
    rows = db.execute('''SELECT o.case_id,o.version,o.incident_sequence,o.status,o.entered_at,
        v.verdict,v.checked_version,v.checked_incidents FROM observation AS o
        LEFT JOIN case_verdict AS v ON v.case_id=o.case_id AND v.ordinal=(
            SELECT MAX(w.ordinal) FROM case_verdict AS w WHERE w.case_id=o.case_id
        ) WHERE (? IS NULL OR o.case_id<?) AND (
            v.verdict IS NULL OR v.verdict!='confirmed' OR v.checked_version!=? OR v.checked_incidents!=?
        ) ORDER BY o.case_id DESC LIMIT ?''', (before, before, version, current_incidents, limit + 1)).fetchall()
    queued = []
    for row in rows[:limit]:
        reason = 'awaiting_operator' if row['verdict'] is None else 'review_required'
        if row['verdict'] == 'confirmed':
            reason = 'confirmation_stale'
        queued.append(dict(row, queue_reason=reason))
    return {'version': version, 'incident_sequence': current_incidents, 'cases': queued,
            'next_before': rows[limit - 1]['case_id'] if len(rows) > limit else None}
