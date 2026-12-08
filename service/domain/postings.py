"""Build structured posting keys incrementally from admitted evidence mutations."""
from dataclasses import dataclass
import json

from ..errors import ServiceError
from . import journal, semantics


@dataclass(frozen=True)
class Hit:
    id: str
    packet: str
    seen_version: int
    content: dict

    def evidence(self):
        return {'id': self.id, 'source_packet': self.packet, 'first_version': self.seen_version, **self.content}


def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS published_record(
        version INTEGER NOT NULL REFERENCES activation_event(version),
        record TEXT NOT NULL, packet TEXT NOT NULL REFERENCES intake(packet),
        origin INTEGER NOT NULL REFERENCES activation_event(version), payload TEXT NOT NULL,
        PRIMARY KEY(version,record)
    ) WITHOUT ROWID''')
    db.execute('''CREATE TABLE IF NOT EXISTS term_posting(
        version INTEGER NOT NULL, term TEXT NOT NULL, record TEXT NOT NULL,
        PRIMARY KEY(version,term,record),
        FOREIGN KEY(version,record) REFERENCES published_record(version,record) ON DELETE CASCADE
    ) WITHOUT ROWID''')
    db.execute('CREATE INDEX IF NOT EXISTS reverse_posting ON term_posting(version,record,term)')


def clone(db, version, source_version):
    db.execute('''INSERT INTO published_record
        SELECT ?,record,packet,origin,payload FROM published_record WHERE version=?''', (version, source_version))
    db.execute('''INSERT INTO term_posting
        SELECT ?,term,record FROM term_posting WHERE version=?''', (version, source_version))


def apply(db, version, packet, entry):
    record, operation, payload = entry
    present = db.execute('SELECT payload FROM published_record WHERE version=? AND record=?', (version, record)).fetchone()
    if operation == 'withdraw' and present is None:
        raise ServiceError(409, 'unknown_withdrawal', f'Record {record} is outside the active index')
    if present is not None and present['payload'] == payload:
        return 'unchanged'
    db.execute('DELETE FROM published_record WHERE version=? AND record=?', (version, record))
    if operation == 'withdraw':
        return 'withdrawn'
    terms = sorted(semantics.keys(json.loads(payload)))
    if not terms or len(terms) > 120 or any(len(term) > 160 for term in terms):
        raise ServiceError(422, 'index_keys_invalid', 'Accepted evidence cannot fit the posting policy')
    db.execute('INSERT INTO published_record VALUES(?,?,?,?,?)', (version, record, packet, version, payload))
    db.executemany('INSERT INTO term_posting VALUES(?,?,?)', [(version, term, record) for term in terms])
    return 'updated' if present else 'inserted'


def materialize(db, version, previous, packet, restored):
    material = previous if restored is None else restored
    clone(db, version, material)
    changes = {key: 0 for key in ('inserted', 'updated', 'withdrawn', 'unchanged')}
    if packet is not None:
        entries = db.execute('SELECT record,operation,payload FROM packet_mutation WHERE packet=? ORDER BY position', (packet,))
        for entry in entries:
            change = apply(db, version, packet, entry)
            changes[change] += 1
        if changes['unchanged'] and sum(changes.values()) == changes['unchanged']:
            raise ServiceError(409, 'no_effect', 'This packet would not change the published index')
    count = db.execute('SELECT count(*) FROM published_record WHERE version=?', (version,)).fetchone()[0]
    if count > 4000:
        raise ServiceError(422, 'index_capacity', 'Split the source scope before publishing')
    return {'record_count': count, 'changes': changes}


def hits(rows):
    return [Hit(row['record'], row['packet'], row['origin'], json.loads(row['payload'])) for row in rows]


def retrieve(db, version, terms):
    if not terms or version == 0:
        return []
    keys = sorted(set(terms))
    if len(keys) > 120 or any(len(term) > 160 for term in keys):
        raise ValueError('too many or too long search keys')
    placeholders = ','.join('?' for _ in keys)
    matches = db.execute(f'''SELECT DISTINCT p.record,p.packet,p.origin,p.payload
        FROM term_posting AS t JOIN published_record AS p ON p.version=t.version AND p.record=t.record
        WHERE t.version=? AND t.term IN ({placeholders}) ORDER BY p.record''', (version, *keys))
    return hits(matches)


def resolve_version(db, value):
    if value is None:
        return journal.current(db)
    version = journal.integer(value, 1, journal.MAX_SEQUENCE, 'version')
    journal.require_version(db, version)
    return version


def records(db, data):
    version = resolve_version(db, data.get('version'))
    cursor = data.get('after')
    after = journal.identifier(cursor, 'after') if cursor is not None else ''
    size = journal.integer(data.get('limit', 25), 1, 100, 'limit')
    rows = db.execute('''SELECT record,packet,origin,payload FROM published_record
        WHERE version=? AND record>? ORDER BY record LIMIT ?''', (version, after, size + 1)).fetchall()
    return {'version': version, 'records': [hit.evidence() for hit in hits(rows[:size])],
            'next_after': rows[size - 1]['record'] if len(rows) > size else None}


def difference(db, data):
    start = journal.integer(data.get('previous'), 0, journal.MAX_SEQUENCE, 'previous')
    journal.require_version(db, start)
    end = resolve_version(db, data.get('version'))
    rows = db.execute('''WITH a AS (
        SELECT record,payload FROM published_record WHERE version=?
    ), b AS (
        SELECT record,payload FROM published_record WHERE version=?
    ), union_ids AS (SELECT record FROM a UNION SELECT record FROM b)
    SELECT union_ids.record,
        CASE WHEN a.record IS NULL THEN 'inserted' WHEN b.record IS NULL THEN 'withdrawn' ELSE 'updated' END AS operation
    FROM union_ids LEFT JOIN a USING(record) LEFT JOIN b USING(record)
    WHERE a.payload IS NOT b.payload ORDER BY union_ids.record''', (start, end)).fetchall()
    return {'previous': start, 'version': end, 'difference': [dict(row) for row in rows]}


def key_inventory(db, data):
    version = resolve_version(db, data.get('version'))
    size = journal.integer(data.get('limit', 20), 1, 100, 'limit')
    prefix = data.get('prefix', '')
    if not isinstance(prefix, str) or len(prefix) > 40:
        raise ValueError('prefix must contain up to 40 characters')
    rows = db.execute('''SELECT term,COUNT(*) AS records FROM term_posting WHERE version=?
        AND substr(term,1,?)=? GROUP BY term ORDER BY records DESC,term LIMIT ?''',
                      (version, len(prefix), prefix, size))
    return {'version': version, 'keys': [dict(row) for row in rows]}


def explain_retrieval(db, data):
    version = resolve_version(db, data.get('version'))
    criteria = data.get('query')
    if not isinstance(criteria, dict):
        raise ValueError('query must be a JSON object')
    query = semantics.query(criteria)
    result = []
    for token in sorted(set(semantics.terms(query))):
        rows = db.execute('SELECT record FROM term_posting WHERE version=? AND term=? ORDER BY record LIMIT 21', (version, token)).fetchall()
        result.append({'term': token, 'records': [row['record'] for row in rows[:20]], 'truncated': len(rows) > 20})
    return {'version': version, 'postings': result}
