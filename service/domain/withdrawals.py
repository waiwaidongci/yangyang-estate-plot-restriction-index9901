"""Maintain corrective incident overlays separately from immutable releases."""
from dataclasses import dataclass

from ..errors import ServiceError
from . import journal


@dataclass(frozen=True)
class Incident:
    sequence: int
    code: str
    record: str
    effect: str
    cause: str
    release_sequence: int | None

    def explanation(self):
        return {'incident': self.code, 'sequence': self.sequence, 'effect': self.effect, 'cause': self.cause}


def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS incident_event(
        sequence INTEGER PRIMARY KEY, incident TEXT NOT NULL,
        record TEXT NOT NULL, change TEXT NOT NULL CHECK(change IN ('flag','clear')),
        effect TEXT NOT NULL CHECK(effect IN ('block','warn')),
        cause TEXT NOT NULL, active_version INTEGER NOT NULL, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(incident,change)
    )''')
    db.execute('CREATE INDEX IF NOT EXISTS list_incidents_by_record ON incident_event(record,sequence)')


def sequence(db):
    return db.execute('SELECT COALESCE(MAX(sequence), 0) FROM incident_event').fetchone()[0]


def current_incident(db, incident):
    rows = db.execute('''SELECT sequence,incident,record,change,effect,cause FROM incident_event
        WHERE incident=? ORDER BY sequence''', (incident,)).fetchall()
    if not rows:
        return None
    first = rows[0]
    return Incident(first['sequence'], first['incident'], first['record'], first['effect'], first['cause'],
                    rows[-1]['sequence'] if rows[-1]['change'] == 'clear' else None)


def validate_expected(db, data):
    expected = journal.integer(data.get('expected_incident_sequence'), 0, journal.MAX_SEQUENCE, 'expected_incident_sequence')
    latest = sequence(db)
    if expected != latest:
        raise ServiceError(409, 'incident_head_changed', 'Read the latest withdrawal events before adding a correction')
    return latest


def flag(db, data):
    incident = journal.identifier(data.get('incident'), 'incident')
    record = journal.identifier(data.get('record'), 'record')
    effect = data.get('effect', 'block')
    if effect not in ('warn', 'block'):
        raise ValueError('effect must be warn or block')
    cause = journal.text(data.get('cause'), 'cause', 200)
    latest = journal.current(db)
    old = current_incident(db, incident)
    if old is not None:
        if (old.record, old.effect, old.cause, old.release_sequence) == (record, effect, cause, None):
            return dict(old.explanation(), record=record, incident_sequence=sequence(db))
        raise ServiceError(409, 'incident_reused', 'An existing case is bound to different evidence or already cleared')
    next_sequence = validate_expected(db, data) + 1
    exists = db.execute('SELECT 1 FROM published_record WHERE record=? LIMIT 1', (record,)).fetchone()
    if exists is None:
        raise ServiceError(404, 'record_unknown', 'There is no published evidence with this identifier')
    db.execute('''INSERT INTO incident_event(sequence,incident,record,change,effect,cause,active_version)
        VALUES(?,?,?,'flag',?,?,?)''', (next_sequence, incident, record, effect, cause, latest))
    return {'incident': incident, 'record': record, 'effect': effect, 'cause': cause,
            'sequence': next_sequence, 'incident_sequence': next_sequence}


def clear(db, data):
    incident = journal.identifier(data.get('incident'), 'incident')
    reason = journal.text(data.get('cause'), 'cause', 200)
    old = current_incident(db, incident)
    if old is None:
        raise ServiceError(404, 'incident_unknown', 'Corrective case not found')
    if old.release_sequence is not None:
        previous = db.execute('SELECT cause FROM incident_event WHERE sequence=?', (old.release_sequence,)).fetchone()[0]
        if previous != reason:
            raise ServiceError(409, 'duplicate_clear', 'A different resolution was already recorded')
        return {'incident': incident, 'cleared_at': old.release_sequence, 'incident_sequence': sequence(db)}
    next_sequence = validate_expected(db, data) + 1
    db.execute('''INSERT INTO incident_event(sequence,incident,record,change,effect,cause,active_version)
        VALUES(?,?,?,'clear',?,?,?)''', (next_sequence, incident, old.record, old.effect, reason, journal.current(db)))
    return {'incident': incident, 'cleared_at': next_sequence, 'incident_sequence': next_sequence}


def active(db, as_of=None):
    cutoff = sequence(db) if as_of is None else as_of
    rows = db.execute('''SELECT f.sequence,f.incident,f.record,f.effect,f.cause
        FROM incident_event AS f WHERE f.change='flag' AND f.sequence<=? AND NOT EXISTS(
            SELECT 1 FROM incident_event AS c WHERE c.incident=f.incident AND c.change='clear' AND c.sequence<=?
        ) ORDER BY f.record, f.sequence''', (cutoff, cutoff))
    result = {}
    for row in rows:
        item = Incident(*row, release_sequence=None)
        result.setdefault(item.record, []).append(item)
    return result


def overlay(hits, incidents):
    visible, blocks = [], []
    for hit in hits:
        evidence = incidents.get(hit.id, [])
        hard = any(item.effect == 'block' for item in evidence)
        if hard:
            blocks.append({'id': hit.id, 'incidents': [item.explanation() for item in evidence]})
        else:
            visible.append((hit, [item.explanation() for item in evidence]))
    return visible, blocks


def changes(db, data):
    after = journal.integer(data.get('after', 0), 0, journal.MAX_SEQUENCE, 'after')
    size = journal.integer(data.get('limit', 25), 1, 150, 'limit')
    record = data.get('record')
    if record is not None:
        journal.identifier(record, 'record')
    entries = db.execute('''SELECT * FROM incident_event WHERE sequence>? AND (? IS NULL OR record=?)
        ORDER BY sequence LIMIT ?''', (after, record, record, size + 1)).fetchall()
    return {'incident_sequence': sequence(db), 'events': [dict(row) for row in entries[:size]],
            'next_after': entries[size - 1]['sequence'] if len(entries) > size else None}


def impact(db, data):
    from .postings import resolve_version
    version = resolve_version(db, data.get('version'))
    latest = sequence(db)
    before = journal.integer(data.get('before', 0), 0, latest, 'before')
    after = journal.integer(data.get('after', latest), before, latest, 'after')
    present = {row['record'] for row in db.execute('SELECT record FROM published_record WHERE version=?', (version,))}
    groups = [active(db, cutoff) for cutoff in (before, after)]
    formerly_blocked, now_blocked = (
        {record for record, notes in items.items() if record in present and any(note.effect == 'block' for note in notes)}
        for items in groups
    )
    now_warned = sorted(record for record, notes in groups[1].items()
                        if record in present and record not in now_blocked and any(note.effect == 'warn' for note in notes))
    return {'version': version, 'before': before, 'after': after, 'visible_again': sorted(formerly_blocked - now_blocked),
            'newly_withheld': sorted(now_blocked - formerly_blocked), 'withheld': sorted(now_blocked), 'warned': now_warned}
