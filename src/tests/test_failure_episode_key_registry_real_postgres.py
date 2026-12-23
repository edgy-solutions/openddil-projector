"""A carried label key and body through the registry write, real Postgres.

insert_failure_episode registers a keyed row's label_key in label_registry
before the episode insert. The handler on this branch compiles the label
itself; a label carried on the record (an lk2 key, a refused key, a body the
store never verified) is not read here. So these cases hand the pool a row of
the shape a carry produces and pin what the registry write and the store's
checks do with it.

The table is the copied S1 migration of test_failure_episodes.py plus the two
label checks of the stack's base failure_episodes migration (copied below; the
copy in test_failure_episodes.py leaves them out): an lk1 key with a body, or
neither.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import json
import os
import uuid

import asyncpg
import pytest

from handlers.failure_episodes import _ns_to_dt, body_sha256
from persistence.postgres import PostgresPool, PostgresWriteError
from tests.test_failure_episodes import MIGRATION_SQL, WITHHELD_SQL, golden

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
HEX_A = "ab12cd34" * 8
HEX_B = "12ab34cd" * 8
BODY_A = {"policy": "p", "v": 1, "dims": {"nation": {"author": "ATL", "release": []}}}
BODY_B = {"policy": "p", "v": 1, "dims": {"nation": {"author": "BDR", "release": []}}}


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the registry write would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres registry test not run")


@pytest.fixture
async def pool():
    dsn = _require_dsn()
    schema = f"kr_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute((MIGRATION_SQL + WITHHELD_SQL).replace('"public".', ""))
        await conn.execute(
            'ALTER TABLE "failure_episodes" '
            'ADD CONSTRAINT "failure_episodes_label_key_form" CHECK ("label_key" IS NULL '
            "OR \"label_key\" ~ '^lk1:[0-9a-f]{64}$'), "
            'ADD CONSTRAINT "failure_episodes_label_pair" '
            'CHECK (("label_key" IS NULL) = ("label" IS NULL))')
        await conn.execute(
            'CREATE TABLE "label_registry" ("label_key" text NOT NULL, '
            '"label" jsonb NOT NULL, "first_seen" timestamptz NOT NULL '
            'DEFAULT now(), PRIMARY KEY ("label_key"))')
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


def _row(label_key, label, *, episode_id="ep-t-0001", resolution=None) -> dict:
    d = golden()
    d["episode_id"] = episode_id
    if resolution is not None:
        d["resolution"] = resolution
    return {
        "episode_id": episode_id,
        "detected_at": _ns_to_dt(d["detected_at_ns"]),
        "asset_id": d["asset_id"],
        "cleared_at": _ns_to_dt(d["cleared_at_ns"]),
        "resolution": d.get("resolution") or "",
        "originator_nation": d["originator_nation"],
        "releasable_to": [str(r) for r in d["releasable_to"]],
        "label_key": label_key,
        "label": label,
        "body_sha256": body_sha256(d),
    }


async def _registry(pool) -> dict:
    async with pool._pool.acquire() as conn:
        rows = await conn.fetch('SELECT "label_key", "label" FROM "label_registry"')
    return {r["label_key"]: json.loads(r["label"]) for r in rows}


async def _episodes(pool) -> list:
    async with pool._pool.acquire() as conn:
        return await conn.fetch(
            'SELECT "episode_id", "label_key", "label" FROM "failure_episodes"')


async def test_carried_lk1_key_and_body_are_registered_as_given(pool):
    key = "lk1:" + HEX_A
    assert await pool.insert_failure_episode(_row(key, BODY_A)) == "inserted"
    assert await _registry(pool) == {key: BODY_A}
    stored = await _episodes(pool)
    assert [(r["label_key"], json.loads(r["label"])) for r in stored] == [(key, BODY_A)]


async def test_carried_body_replay_registers_nothing_new(pool):
    key = "lk1:" + HEX_A
    await pool.insert_failure_episode(_row(key, BODY_A))
    assert await pool.insert_failure_episode(_row(key, BODY_A)) == "duplicate"
    assert await _registry(pool) == {key: BODY_A}


async def test_known_gap_registry_keeps_a_stale_body_for_a_key_seen_again(pool):
    # KNOWN GAP: a key already registered with one body, then carried again
    # with another, is first-write-wins: the episode row stores the new body
    # while the registry keeps the old one, and nothing checks the two agree.
    # The store's label_key_stamp() trigger verifies a body before it
    # registers it; this path registers whatever the record carried. It
    # should not leave the registry and the episode disagreeing about a key.
    key = "lk1:" + HEX_A
    await pool.insert_failure_episode(_row(key, BODY_A, episode_id="ep-t-0001"))
    await pool.insert_failure_episode(_row(key, BODY_B, episode_id="ep-t-0002"))
    assert await _registry(pool) == {key: BODY_A}
    by_episode = {r["episode_id"]: json.loads(r["label"]) for r in await _episodes(pool)}
    assert by_episode == {"ep-t-0001": BODY_A, "ep-t-0002": BODY_B}




async def test_carried_lk2_key_leaves_a_registry_row_and_no_episode(pool):
    # The copied checks admit lk1 only, so the episode insert is refused after
    # the registry row went in. No transaction spans the two statements.
    key = "lk2:" + HEX_A
    with pytest.raises(PostgresWriteError):
        await pool.insert_failure_episode(_row(key, BODY_A))
    assert await _episodes(pool) == []
    assert await _registry(pool) == {key: BODY_A}


async def test_carried_refused_key_registers_nothing_and_is_not_stored(pool):
    # A refused key carries no body, so no registry statement runs; the
    # episode insert is refused by the lk1-only key check.
    with pytest.raises(PostgresWriteError):
        await pool.insert_failure_episode(_row("refused:policy_mismatch", None))
    assert await _episodes(pool) == []
    assert await _registry(pool) == {}


async def test_a_conflicting_episode_still_registers_its_key(pool):
    # Same episode key, other body: the stored row is untouched and the
    # outcome is "conflict", but the carried key is registered first.
    k1, k2 = "lk1:" + HEX_A, "lk1:" + HEX_B
    await pool.insert_failure_episode(_row(k1, BODY_A, resolution="first"))
    outcome = await pool.insert_failure_episode(_row(k2, BODY_B, resolution="second"))
    assert outcome == "conflict"
    assert [r["label_key"] for r in await _episodes(pool)] == [k1]
    assert set(await _registry(pool)) == {k1, k2}
