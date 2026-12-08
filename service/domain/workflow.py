"""Wire publication, operator review and online evidence retrieval."""
from . import decisions, journal, postings, semantics, withdrawals


def configure(db):
    journal.setup(db)
    postings.setup(db)
    withdrawals.setup(db)
    decisions.setup(db)


def publish(db, data):
    return journal.activate(db, data, postings.materialize)


def restore(db, data):
    return journal.activate(db, data, postings.materialize, restore=True)


ACTIONS = {
    'stage-plot-survey': journal.stage,
    'publish-plot-map': publish,
    'restore-plot-map': restore,
    'route-cemetery-access': decisions.live_search,
    'capture-field-route': decisions.capture,
    'show-source-rejections': journal.rejection_report,
    'publication-history': journal.history,
    'browse-publication': postings.records,
    'compare-publications': postings.difference,
    'list-search-keys': postings.key_inventory,
    'flag-evidence': withdrawals.flag,
    'clear-evidence': withdrawals.clear,
    'list-withdrawals': withdrawals.changes,
    'replay-observation': decisions.replay,
    'review-observation': decisions.review,
    'observation-timeline': decisions.timeline,
    'observation-review-queue': decisions.review_queue,
    'preview-withdrawal-impact': withdrawals.impact,
    'explain-retrieval': postings.explain_retrieval,
}

REPLAY_ACTIONS = set()
