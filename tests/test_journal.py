import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import journal, workflow
from service.errors import ServiceError


class PacketAdmission(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.app = Application(Path(temporary.name) / 'source.sqlite3', workflow.configure, workflow.ACTIONS)
        self.sample = json.loads(Path('fixtures/cedar-plot-survey.json').read_text())

    def dispatch(self, action, data):
        return self.app.dispatch(action, data)[0]

    def test_admit_packet_without_making_it_visible(self):
        admitted = self.dispatch('stage-plot-survey', self.sample)
        self.assertEqual((admitted['accepted'], admitted['rejected']), (2, 1))
        with self.app.storage.connection() as db:
            self.assertEqual(journal.current(db), 0)
            self.assertEqual(journal.get(db, self.sample['packet']), admitted)

    def test_packet_digest_guards_edition_reuse(self):
        first = self.dispatch('stage-plot-survey', self.sample)
        self.assertEqual(self.dispatch('stage-plot-survey', self.sample), first)
        with self.assertRaises(ServiceError) as caught:
            self.dispatch('stage-plot-survey', dict(self.sample, entries=list(reversed(self.sample['entries']))))
        self.assertEqual(caught.exception.code, 'packet_reused')

    def test_unknown_packet_is_reported_without_a_false_empty_result(self):
        with self.app.storage.connection() as db, self.assertRaises(ServiceError) as caught:
            journal.rejection_report(db, {'packet': 'nonexistent'})
        self.assertEqual(caught.exception.status, 404)

    def test_duplicate_row_and_unknown_mutation_get_stable_positions(self):
        self.dispatch('stage-plot-survey', self.sample)
        original = self.sample['entries'][0]
        extra = dict(original, id='reserved', op='unknown')
        sample = dict(self.sample, packet='duplicates', entries=[original, original, extra])
        self.assertEqual(self.dispatch('stage-plot-survey', sample)['rejected'], 2)
        with self.app.storage.connection() as db:
            snapshot = journal.rejection_report(db, {'packet': 'duplicates', 'limit': 1})
            more = journal.rejection_report(db, {'packet': 'duplicates', 'after_position': snapshot['next_position']})
        self.assertEqual([row['position'] for row in snapshot['issues'] + more['issues']], [2, 3])

    def test_stale_publisher_cannot_append_to_the_head(self):
        self.dispatch('stage-plot-survey', self.sample)
        self.dispatch('publish-plot-map', {'packet': self.sample['packet'], 'expected_version': 0})
        with self.assertRaises(ServiceError) as caught:
            self.dispatch('publish-plot-map', {'packet': self.sample['packet'], 'expected_version': 0})
        self.assertEqual(caught.exception.code, 'head_changed')
        with self.app.storage.connection() as db:
            self.assertEqual(journal.history(db, {})['live_version'], 1)

    def test_idempotency_does_not_allow_reapplying_a_published_packet(self):
        self.dispatch('stage-plot-survey', self.sample)
        self.dispatch('publish-plot-map', {'packet': self.sample['packet'], 'expected_version': 0})
        with self.assertRaises(ServiceError) as caught:
            self.dispatch('publish-plot-map', {'packet': self.sample['packet'], 'expected_version': 1})
        self.assertEqual(caught.exception.code, 'already_published')

    def test_integer_values_do_not_accept_booleans(self):
        with self.assertRaises(ValueError):
            journal.integer(True, 0, 100, 'version')
