import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import decisions, workflow
from service.errors import ServiceError


class ReviewEvidenceTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.app = Application(Path(directory.name) / 'decisions.sqlite3', workflow.configure, workflow.ACTIONS)
        packet = json.loads(Path('fixtures/cedar-plot-survey.json').read_text())
        self.record = packet['entries'][0]['id']
        self.app.dispatch('stage-plot-survey', packet)
        self.app.dispatch('publish-plot-map', {'packet': packet['packet'], 'expected_version': 0})
        self.case = {'case': 'front-desk', 'query': {'plot': 'cedar-9', 'route': [[5, 10], [20, 10]]}}
        self.review = {'case': 'front-desk', 'verdict': 'confirmed', 'operator': 'desklead', 'note': 'Checked the source',
                       'expected_version': 1, 'expected_incident_sequence': 0}

    def capture(self):
        return self.app.dispatch('capture-field-route', self.case)[0]

    def flag(self):
        note = {'record': self.record, 'incident': 'source-check', 'cause': 'Record is under review', 'expected_incident_sequence': 0}
        return self.app.dispatch('flag-evidence', note)[0]

    def test_case_capture_is_idempotent_across_overlay_changes(self):
        first = self.capture()
        self.flag()
        second = self.capture()
        self.assertTrue(first['created'])
        self.assertFalse(second['created'])
        self.assertEqual(second['outcome'], first['outcome'])
        self.assertEqual(second['incident_sequence'], 0)

    def test_replay_original_release_reapplies_current_hard_withdrawal(self):
        self.capture()
        self.flag()
        response = self.app.dispatch('replay-observation', self.case)[0]
        self.assertTrue(response['result_changed'])
        self.assertEqual(response['live_outcome'], 'evidence_withheld')
        original = response['original_release_view']
        self.assertEqual(original['version'], 1)
        self.assertNotIn(self.record, original['match_ids'])

    def test_old_release_review_checks_both_version_numbers(self):
        self.capture()
        self.flag()
        with self.assertRaises(ServiceError) as caught:
            self.app.dispatch('review-observation', self.review)
        self.assertEqual(caught.exception.code, 'stale_evidence')

    def test_confirmation_exits_queue_until_overlay_changes(self):
        self.capture()
        with self.app.storage.connection() as db:
            self.assertEqual(decisions.review_queue(db, {})['cases'][0]['queue_reason'], 'awaiting_operator')
        self.app.dispatch('review-observation', self.review)
        with self.app.storage.connection() as db:
            self.assertEqual(decisions.review_queue(db, {})['cases'], [])
        self.flag()
        with self.app.storage.connection() as db:
            self.assertEqual(decisions.review_queue(db, {})['cases'][0]['queue_reason'], 'confirmation_stale')

    def test_observation_timeline_returns_bounded_ordered_verdicts(self):
        self.capture()
        self.app.dispatch('review-observation', self.review | {'verdict': 'needs_revision'})
        self.app.dispatch('review-observation', self.review)
        with self.app.storage.connection() as db:
            one = decisions.timeline(db, self.case | {'limit': 1})
            two = decisions.timeline(db, self.case | {'after': one['next_after']})
        self.assertEqual([row['verdict'] for row in one['reviews'] + two['reviews']], ['needs_revision', 'confirmed'])
