import unittest

from service.domain import semantics
from service.domain.postings import Hit


BOUNDARY = [[1, 1], [30, 1], [30, 30], [1, 30]]
WINDOW = [[5, 5], [25, 5], [25, 25], [5, 25]]


def rule(identity, **changes):
    base = {'id': identity, 'plot': 'cedar', 'polygon': BOUNDARY, 'mode': 'restricted', 'order': 'Cedar survey drawing'}
    return Hit(identity, 'first', 1, semantics.clean(base | changes)), []


class PlotGeometryTests(unittest.TestCase):
    def lookup(self, evidence, work_route):
        return semantics.evaluate(evidence, semantics.query({'plot': 'cedar', 'route': work_route}))

    def test_touching_closed_boundary_is_an_intersection(self):
        report = self.lookup([rule('close', mode='closed')], [[0, 1], [1, 1]])
        self.assertEqual(report['outcome'], 'route_intersects_work_bounds')
        self.assertEqual(report['matches'][0]['affected_segments'], [1])

    def test_interior_corridor_exempts_fully_contained_segment(self):
        report = self.lookup([rule('base'), rule('corridor', mode='corridor', corrects='base', polygon=WINDOW)], [[6, 6], [20, 20]])
        self.assertEqual(report['outcome'], semantics.CONFIRMED)
        self.assertEqual(report['matches'][0]['corridor_segments'], [1])

    def test_corridor_cannot_override_a_closed_work_area(self):
        report = self.lookup([rule('base', mode='closed'), rule('corridor', mode='corridor', corrects='base', polygon=WINDOW)],
                             [[6, 6], [20, 20]])
        self.assertEqual(report['outcome'], 'route_intersects_work_bounds')

    def test_segment_leaving_corridor_is_still_restricted(self):
        report = self.lookup([rule('base'), rule('corridor', mode='corridor', corrects='base', polygon=WINDOW)], [[5, 5], [28, 28]])
        self.assertEqual(report['outcome'], 'route_intersects_work_bounds')

    def test_forked_survey_corrections_need_review(self):
        report = self.lookup([rule('base'), rule('east', corrects='base'), rule('west', corrects='base')], [[6, 6], [20, 20]])
        self.assertEqual(report['outcome'], 'topology_review_required')
        self.assertEqual(report['topology']['forked'], ['base'])

    def test_crossed_survey_polygon_cannot_publish(self):
        with self.assertRaisesRegex(ValueError, 'intersects|no_area'):
            semantics.polygon([[0, 0], [5, 5], [0, 4], [4, 0]])
