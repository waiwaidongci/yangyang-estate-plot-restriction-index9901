"""Prepare evidence packets and append immutable publication events."""
import re

from ..codec import encode, payload_hash
from ..errors import ServiceError
from . import semantics

IDENTIFIER = re.compile(r'[a-z0-9][a-z0-9._-]{0,55}\Z')
MAX_SEQUENCE = (1 << 63) - 1


def identifier(value, label):
    if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
        raise ValueError(f'{label} must be a lower-case identifier of up to 56 characters')
    return value


def integer(value, low, high, label):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f'{label} must be an integer from {low} to {high}')
    return value


def text(value, label, maximum=120):
    if not isinstance(value, str) or not 1 <= len(value.strip()) <= maximum:
        raise ValueError(f'{label} must contain 1–{maximum} characters')
    if any(not ch.isprintable() for ch in value):
        raise ValueError(f'{label} contains a control character')
    return value.strip()


def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS intake(
        packet TEXT PRIMARY KEY, source TEXT NOT NULL, digest TEXT NOT NULL,
        accepted INTEGER NOT NULL, rejected INTEGER NOT NULL,
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS packet_mutation(
        packet TEXT NOT NULL REFERENCES intake(packet), position INTEGER NOT NULL,
        record TEXT NOT NULL, operation TEXT NOT NULL CHECK(operation IN ('put','withdraw')),
        payload TEXT, PRIMARY KEY(packet,position), UNIQUE(packet,record)
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS quarantaine(
        packet TEXT NOT NULL REFERENCES intake(packet), position INTEGER NOT NULL,
        reason TEXT NOT NULL, PRIMARY KEY(packet,position)
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS activation_event(
        version INTEGER PRIMARY KEY, parent INTEGER REFERENCES activation_event(version),
        packet TEXT REFERENCES intake(packet), restored INTEGER REFERENCES activation_event(version),
        reason TEXT NOT NULL, timestamp TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        CHECK((packet IS NULL) != (restored IS NULL))
    )''')
    db.execute('CREATE UNIQUE INDEX IF NOT EXISTS activate_packet_once ON activation_event(packet) WHERE packet IS NOT NULL')


def get(db, packet):
    row = db.execute('SELECT packet,source,digest,accepted,rejected FROM intake WHERE packet=?', (packet,)).fetchone()
    if row is None:
        raise ServiceError(404, 'packet_unknown', 'Source packet does not exist')
    return dict(row)


def stage(db, data):
    packet = identifier(data.get('packet'), 'packet')
    source = text(data.get('source'), 'source')
    entries = data.get('entries')
    if not isinstance(entries, list) or not 1 <= len(entries) <= 150:
        raise ValueError('entries must contain 1–150 changes')
    digest = payload_hash({'source': source, 'entries': entries})
    old = db.execute('SELECT digest FROM intake WHERE packet=?', (packet,)).fetchone()
    if old:
        if old['digest'] != digest:
            raise ServiceError(409, 'packet_reused', 'Packet identifier is already bound to different evidence')
        return get(db, packet)
    db.execute('INSERT INTO intake(packet,source,digest,accepted,rejected) VALUES(?,?,?,0,0)', (packet, source, digest))
    seen = set()
    accepted = 0
    for position, entry in enumerate(entries, 1):
        try:
            if not isinstance(entry, dict):
                raise ValueError('entry_not_an_object')
            record = identifier(entry.get('id'), 'record id')
            if record in seen:
                raise ValueError('duplicate_record_identifier')
            seen.add(record)
            operation = entry.get('op', 'put')
            if operation == 'withdraw' and set(entry) == {'op', 'id'}:
                payload = None
            elif operation == 'put':
                payload = encode(semantics.clean(entry))
            else:
                raise ValueError('invalid_mutation')
        except (ValueError, KeyError, ArithmeticError) as exc:
            db.execute('INSERT INTO quarantaine VALUES(?,?,?)', (packet, position, str(exc)))
        else:
            db.execute('INSERT INTO packet_mutation VALUES(?,?,?,?,?)', (packet, position, record, operation, payload))
            accepted += 1
    db.execute('UPDATE intake SET accepted=?,rejected=? WHERE packet=?', (accepted, len(entries) - accepted, packet))
    return get(db, packet)


def current(db):
    row = db.execute('SELECT version FROM activation_event ORDER BY version DESC LIMIT 1').fetchone()
    return row['version'] if row else 0


def require_version(db, version):
    if version == 0:
        return None
    row = db.execute('SELECT * FROM activation_event WHERE version=?', (version,)).fetchone()
    if row is None:
        raise ServiceError(404, 'version_unknown', 'Publication version does not exist')
    return dict(row)


def activate(db, data, materialize, restore=False):
    previous = current(db)
    expected = integer(data.get('expected_version'), 0, MAX_SEQUENCE, 'expected_version')
    if expected != previous:
        raise ServiceError(409, 'head_changed', 'Reload the current release before writing')
    reason = text(data.get('reason', 'publish source evidence'), 'reason')
    packet, restored = None, None
    if restore:
        restored = integer(data.get('version'), 1, MAX_SEQUENCE, 'version')
        if restored == previous:
            raise ServiceError(409, 'already_current', 'The requested version is already live')
        require_version(db, restored)
    else:
        packet = identifier(data.get('packet'), 'packet')
        item = get(db, packet)
        if item['accepted'] == 0:
            raise ServiceError(409, 'empty_publication', 'Packet has no accepted changes')
        if db.execute('SELECT 1 FROM activation_event WHERE packet=?', (packet,)).fetchone():
            raise ServiceError(409, 'already_published', 'Restore a prior version to reuse its published rows')
    version = previous + 1
    db.execute('INSERT INTO activation_event(version,parent,packet,restored,reason) VALUES(?,?,?,?,?)',
               (version, previous or None, packet, restored, reason))
    stats = materialize(db, version, previous, packet, restored)
    return {'version': version, 'previous_version': previous, 'packet': packet, 'restored_from': restored, **stats}


def rejection_report(db, data):
    packet = identifier(data.get('packet'), 'packet')
    original = get(db, packet)
    after = integer(data.get('after_position', 0), 0, 150, 'after_position')
    count = integer(data.get('limit', 30), 1, 100, 'limit')
    rows = db.execute('SELECT position,reason FROM quarantaine WHERE packet=? AND position>? ORDER BY position LIMIT ?',
                      (packet, after, count + 1)).fetchall()
    return dict(original, issues=[dict(row) for row in rows[:count]],
                next_position=rows[count - 1]['position'] if len(rows) > count else None)


def history(db, data):
    after = integer(data.get('after_version', 0), 0, MAX_SEQUENCE, 'after_version')
    limit = integer(data.get('limit', 20), 1, 100, 'limit')
    log = db.execute('SELECT * FROM activation_event WHERE version>? ORDER BY version LIMIT ?', (after, limit + 1)).fetchall()
    return {'live_version': current(db), 'events': [dict(row) for row in log[:limit]],
            'next_after': log[limit - 1]['version'] if len(log) > limit else None}
