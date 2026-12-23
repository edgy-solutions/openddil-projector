"""The carried label against the store's own label constraints, real Postgres.

test_label_carry_cm_events.py drives the failure_episodes handler into a fake
pool. Here the real handler and the real `PostgresPool` write into a table
built from the stack's migrations, so the key-form and pair checks the store
applies decide each row: an `lk2:` key, a `refused:` key, and a key outside
the form (`lk3:...`).

Only the two failure_episodes migrations are used, and only their DDL: the
label_key_stamp trigger is not created (it needs the registry and policy
tables), so what is proven is the CHECK constraints, not the trigger.

Stack migrations: found the way test_effector_launch.py finds them, in a
sibling checkout `openddil-stack/schema/migrations` next to this repository.
Where either file is missing, the tests skip.

DSN: PROJECTOR_TEST_PG_DSN. Unset locally -> skipped. Unset under CI -> FAILED.
"""
from __future__ import annotations

import base64
import json
import os
import re
import uuid
from pathlib import Path

import asyncpg
import pytest

from handlers.failure_episodes import handle
from persistence.postgres import PostgresPool
from tests.test_failure_episodes import golden

DSN = os.environ.get("PROJECTOR_TEST_PG_DSN")
MIGRATIONS = Path(__file__).resolve().parents[3] / "openddil-stack" / "schema" / "migrations"
BASE = "20261113000000_failure_episodes.sql"
STAMP = "20261212000000_failure_episodes_label_stamp.sql"

POLICY = "urn:oid:1.3.6.1.4.1.32473.1"
BODY = {"policy": POLICY, "v": 1,
        "dims": {"nation": {"author": "ATL", "release": []},
                 "data_rights_holder": ["H1"]}}
HEX = "ab12cd34" * 8


def _require_dsn() -> str:
    if DSN:
        return DSN
    if os.environ.get("CI"):
        pytest.fail("PROJECTOR_TEST_PG_DSN is unset under CI; the label constraints would go unchecked")
    pytest.skip("PROJECTOR_TEST_PG_DSN unset; real-Postgres label constraint test not run")


def _migration_ddl() -> str:
    texts = []
    for name in (BASE, STAMP):
        path = MIGRATIONS / name
        if not path.is_file():
            pytest.skip(f"stack migration {name} not found under {MIGRATIONS}")
        texts.append(path.read_text(encoding="utf-8"))
    base, stamp = texts
    if "lk[12]" not in stamp:
        pytest.skip("stack migration for the wider label checks is not the expected one")
    # The trigger needs label_key_stamp() and its tables; leave it out.
    stamp = re.sub(r'CREATE TRIGGER "trg_label_key_stamp".*?;\n', "", stamp, flags=re.S)
    return (base + "\n" + stamp).replace('"public".', "")


@pytest.fixture
async def pool():
    dsn = _require_dsn()
    ddl = _migration_ddl()
    schema = f"lc_test_{uuid.uuid4().hex[:12]}"
    admin = await asyncpg.connect(dsn)
    await admin.execute(f'CREATE SCHEMA "{schema}"')
    sep = "&" if "?" in dsn else "?"
    p = PostgresPool(f"{dsn}{sep}search_path={schema}")
    await p.connect()
    async with p._pool.acquire() as conn:
        await conn.execute(ddl)
    try:
        yield p
    finally:
        await p.close()
        await admin.execute(f'DROP SCHEMA "{schema}" CASCADE')
        await admin.close()


def _record(key: str, body: dict | None = BODY) -> dict:
    r = golden()
    member = {"policy": POLICY, "v": 1, "key": key}
    if body is not None:
        canon = json.dumps(body, sort_keys=True, separators=(",", ":"))
        member["body"] = base64.b64encode(canon.encode()).decode()
    r["label"] = member
    return r


async def _stored(pool) -> list:
    async with pool._pool.acquire() as conn:
        return await conn.fetch('SELECT "label_key", "label" FROM "failure_episodes"')


async def _withheld(pool) -> list:
    async with pool._pool.acquire() as conn:
        return await conn.fetch(
            'SELECT "stage", "reason" FROM "failure_episodes_withheld"')


async def test_lk2_key_with_a_body_is_stored(pool):
    await handle("k", _record("lk2:" + HEX), pool)
    rows = await _stored(pool)
    assert len(rows) == 1
    assert rows[0]["label_key"] == "lk2:" + HEX
    assert json.loads(rows[0]["label"]) == BODY
    assert await _withheld(pool) == []


async def test_refused_key_is_stored_with_no_body(pool):
    await handle("k", _record("refused:policy_mismatch", body=None), pool)
    rows = await _stored(pool)
    assert len(rows) == 1
    assert rows[0]["label_key"] == "refused:policy_mismatch"
    assert rows[0]["label"] is None
    assert await _withheld(pool) == []


async def test_refused_key_with_a_body_is_stored_with_no_body(pool):
    await handle("k", _record("refused:policy_mismatch"), pool)
    rows = await _stored(pool)
    assert [(r["label_key"], r["label"]) for r in rows] == [
        ("refused:policy_mismatch", None)]


async def test_refused_key_with_a_bad_reason_is_stored_as_reason_malformed(pool):
    await handle("k", _record("refused:Bad Reason!", body=None), pool)
    rows = await _stored(pool)
    assert [(r["label_key"], r["label"]) for r in rows] == [
        ("refused:reason_malformed", None)]


@pytest.mark.parametrize("key", [
    "lk3:" + HEX,              # kind outside lk1/lk2
    "lk2:" + HEX.upper(),      # uppercase hex
    "lk2:" + HEX[:-1],         # 63 hex
    "lk2:" + HEX + "0",        # 65 hex
    "garbage",
])
async def test_key_outside_the_form_is_withheld_not_stored(pool, key):
    await handle("k", _record(key), pool)
    assert await _stored(pool) == []
    held = await _withheld(pool)
    assert [(r["stage"], r["reason"]) for r in held] == [("projector", "write_error")]
