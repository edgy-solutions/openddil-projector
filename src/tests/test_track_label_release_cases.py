"""Release cases for the track label copy rule, run on the SQL the writers
build (no Postgres: the SET fragment and the copy rule are plain CASE
expressions, evaluated here on an in-memory SQLite table).

Pinned: an old-style track (no key, no label) takes its launch row's label;
a track that has taken a launch row's label keeps it when that row's label
later changes. The store's trigger, which keys a NULL/NULL row from the
nation columns, is not modelled here.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from persistence import PostgresPool
from persistence.postgres import LAUNCH_ABSENT_KEY

BODY1 = json.dumps({"c": ["alpha"]})
BODY2 = json.dumps({"c": ["bravo"]})
KEY1, KEY2 = "lk2:alpha", "lk2:bravo"


def _release(track_label, track_key, src_label, src_key):
    """Run the heal's SET fragment on one track row; return (label, key)."""
    db = sqlite3.connect(":memory:")
    db.execute('CREATE TABLE trk ("label" TEXT, "label_key" TEXT)')
    db.execute("INSERT INTO trk VALUES (?, ?)", (track_label, track_key))
    frag = PostgresPool._track_label_set_sql('t', ':lbl', ':key')
    db.execute(f'UPDATE trk AS t SET {frag}', {"lbl": src_label, "key": src_key})
    return db.execute('SELECT "label", "label_key" FROM trk').fetchone()


def test_old_style_track_takes_the_launch_label():
    # Written before the label work: key NULL, label NULL.
    assert _release(None, None, BODY1, KEY1) == (BODY1, KEY1)


def test_old_style_track_with_a_bodyless_launch_row_stays_null():
    # No body and no refusal: NULL key, so the store keys it from the nation.
    assert _release(None, None, None, None) == (None, None)
    assert _release(None, None, None, "lk2:ignored") == (None, None)


def test_old_style_track_takes_a_refused_key_from_the_launch_row():
    assert _release(None, None, None, "refused:label_body_absent") == (
        None, "refused:label_body_absent")


def test_withheld_track_is_released_by_the_launch_label():
    assert _release(None, LAUNCH_ABSENT_KEY, BODY1, KEY1) == (BODY1, KEY1)


@pytest.mark.parametrize("track_label,track_key", [
    (BODY1, KEY1),
    (None, "refused:label_body_absent"),
])
def test_launch_label_that_changes_after_release_is_not_copied(
        track_label, track_key):
    assert _release(track_label, track_key, BODY2, KEY2) == (
        track_label, track_key)


def test_launch_label_change_to_a_refusal_after_release_is_not_copied():
    assert _release(BODY1, KEY1, None, "refused:label_body_absent") == (
        BODY1, KEY1)
