import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import postings, semantics, workflow
from service.errors import ServiceError


class MaterializedIndexTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.app = Application(Path(directory.name) / 'index.sqlite3', workflow.configure, workflow.ACTIONS)
        self.packet = json.loads(Path('fixtures/cedar-plot-survey.json').read_text())
        self.focus = self.packet['entries'][0]['id']
        self.dispatch('stage-plot-survey', self.packet)
        self.dispatch('publish-plot-map', {'packet': self.packet['packet'], 'expected_version': 0})

    def dispatch(self, action, data):
        return self.app.dispatch(action, data)[0]

    def test_stable_provenance_on_multiple_postings(self):
        query = semantics.query({'plot': 'cedar-9', 'route': [[5, 10], [20, 10]]})
        with self.app.storage.connection() as db:
            result = postings.retrieve(db, 1, semantics.terms(query))
        self.assertIn(self.focus, {hit.id for hit in result})
        self.assertEqual([hit.packet for hit in result if hit.id == self.focus], [self.packet['packet']])

    def test_duplicate_retrieval_keys_do_not_duplicate_the_record(self):
        query = semantics.query({'plot': 'cedar-9', 'route': [[5, 10], [20, 10]]})
        with self.app.storage.connection() as db:
            keys = semantics.terms(query)
            self.assertEqual(postings.retrieve(db, 1, keys), postings.retrieve(db, 1, [*keys, *keys]))

    def test_withdrawal_removes_postings_from_new_version_only(self):
        data = {'packet': 'amended', 'source': 'reviewed withdrawal', 'entries': [{'id': self.focus, 'op': 'withdraw'}]}
        self.dispatch('stage-plot-survey', data)
        self.dispatch('publish-plot-map', {'packet': 'amended', 'expected_version': 1})
        with self.app.storage.connection() as db:
            report = postings.difference(db, {'previous': 1, 'version': 2})
            counts = db.execute('SELECT version,COUNT(*) AS n FROM term_posting WHERE record=? GROUP BY version', (self.focus,))
            self.assertEqual([row['version'] for row in counts], [1])
            self.assertEqual(report['difference'], [{'record': self.focus, 'operation': 'withdrawn'}])

    def test_withdrawal_of_unknown_record_rolls_back_atomic_publication(self):
        data = {'packet': 'sealed', 'source': 'stale observer', 'entries': [{'id': 'nonexistent', 'op': 'withdraw'}]}
        self.dispatch('stage-plot-survey', data)
        with self.assertRaises(ServiceError) as caught:
            self.dispatch('publish-plot-map', {'packet': 'sealed', 'expected_version': 1})
        self.assertEqual(caught.exception.code, 'unknown_withdrawal')
        with self.app.storage.connection() as db:
            self.assertEqual(postings.records(db, {})['version'], 1)
            self.assertEqual(db.execute('SELECT count(*) FROM published_record WHERE version=2').fetchone()[0], 0)

    def test_cursor_follows_a_fixed_publication(self):
        with self.app.storage.connection() as db:
            page = postings.records(db, {'version': 1, 'limit': 1})
            second = postings.records(db, {'version': 1, 'limit': 1, 'after': page['next_after']})
            ids = [posting['id'] for posting in page['records'] + second['records']]
            self.assertEqual(ids, sorted(item['id'] for item in self.packet['entries'][:2]))
            self.assertIsNone(second['next_after'])

    def test_empty_prefix_inventory_is_literal(self):
        with self.app.storage.connection() as db:
            self.assertTrue(postings.key_inventory(db, {'limit': 1})['keys'])
            self.assertEqual(postings.key_inventory(db, {'prefix': '%'})['keys'], [])
