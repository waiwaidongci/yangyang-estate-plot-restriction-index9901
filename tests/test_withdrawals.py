import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from service.application import Application
from service.domain import withdrawals, workflow
from service.errors import ServiceError


class CorrectiveOverlayTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.app = Application(Path(directory.name) / 'withdrawals.sqlite3', workflow.configure, workflow.ACTIONS)
        packet = json.loads(Path('fixtures/cedar-plot-survey.json').read_text())
        self.record = packet['entries'][0]['id']
        self.app.dispatch('stage-plot-survey', packet)
        self.app.dispatch('publish-plot-map', {'packet': packet['packet'], 'expected_version': 0})
        self.note = {'incident': 'pending-review', 'record': self.record, 'cause': 'upstream sent correction',
                     'effect': 'block', 'expected_incident_sequence': 0}

    def flag(self, **changes):
        return self.app.dispatch('flag-evidence', self.note | changes)[0]

    def clear(self, cause='validated'):
        return self.app.dispatch('clear-evidence', {'incident': 'pending-review', 'cause': cause, 'expected_incident_sequence': 1})[0]

    def test_flagging_a_nonexistent_record_does_not_advance_sequence(self):
        with self.assertRaises(ServiceError):
            self.flag(record='unknown')
        with self.app.storage.connection() as db:
            self.assertEqual(withdrawals.sequence(db), 0)

    def test_inactive_incident_can_be_reconstructed_at_an_earlier_cutoff(self):
        self.flag()
        self.clear()
        with self.app.storage.connection() as db:
            self.assertEqual(withdrawals.active(db), {})
            self.assertEqual(withdrawals.active(db, 1)[self.record][0].effect, 'block')

    def test_unrelated_stale_editor_cannot_flag_the_next_incident(self):
        self.flag()
        with self.assertRaises(ServiceError) as caught:
            self.flag(incident='missed-notification')
        self.assertEqual(caught.exception.code, 'incident_head_changed')

    def test_cleared_case_rejects_attempt_to_replace_the_resolution(self):
        self.flag()
        first = self.clear()
        self.assertEqual(self.clear(), first)
        with self.assertRaises(ServiceError) as caught:
            self.clear('different determination')
        self.assertEqual(caught.exception.code, 'duplicate_clear')

    def test_impact_preview_shows_records_restored_by_a_clear(self):
        self.flag()
        self.clear()
        with self.app.storage.connection() as db:
            one = withdrawals.impact(db, {'before': 0, 'after': 1})
            two = withdrawals.impact(db, {'before': 1, 'after': 2})
            self.assertEqual(one['newly_withheld'], [self.record])
            self.assertEqual(two['visible_again'], [self.record])

    def test_warning_is_separate_from_hard_withdrawal(self):
        self.flag(effect='warn')
        with self.app.storage.connection() as db:
            result = withdrawals.impact(db, {})
        self.assertEqual(result['warned'], [self.record])
        self.assertEqual(result['withheld'], [])
