"""asyncpg connection pool + UPSERT / INSERT / prune helpers.

A handler produces a `Write` describing what to persist; `PostgresPool`
turns it into parameterised SQL. JSONB columns are passed as Python objects
and serialised here, so handlers never touch SQL or json.dumps.

Retry policy: a failed write is retried with exponential backoff until it
succeeds. The Kafka offset is committed by the caller only after `execute`
returns, so a Postgres outage stalls the consumer (correct — at-least-once)
rather than dropping the message.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any

import asyncpg

from lifecycle_status import TERMINAL_OPERATIONAL_STATUSES

log = logging.getLogger("projector.postgres")

# ADR-0044 §1 rule 3 / §4: the table other per-asset tables' prune
# predicates join against for "is this asset_id's operational_status
# terminal?". Not configurable — every per-asset table shares one lifecycle
# system of record, and a second one to point at would just be a second
# answer to the question ADR-0044's Alignment section says is still open
# about *who* may assert it, not about *where* the assertion lives once made.
LIFECYCLE_TABLE = "telemetry_latest_state"

# munition_track keeps its own recent path (ADR-0049): the last N ECEF
# samples, flat [x0,y0,z0, x1,y1,z1, ...], oldest first.
MUNITION_TRAIL_SAMPLES = 10
_TRAIL_EPS = 1e-6
# How long a "column absent" probe answer is believed before asking again.
_TRAIL_PROBE_RETRY_S = 300.0
# An outage has no last retry, so attempt has no upper bound. The exponent
# stops well past any real maximum, so the product can never overflow a float.
_BACKOFF_EXPONENT_CAP = 62


def next_munition_trail(prev, x: float, y: float, z: float) -> list[float]:
    """The trail after one more sample. Pure.

    A sample equal (within 1e-6 per axis) to the last kept triple returns
    `prev` unchanged: a repeated point makes the frontend's Catmull-Rom spline
    produce NaN. A None / empty / not-a-multiple-of-3 `prev` starts fresh.
    """
    if not prev or len(prev) % 3 != 0:
        return [x, y, z]
    lx, ly, lz = prev[-3:]
    if (abs(lx - x) <= _TRAIL_EPS and abs(ly - y) <= _TRAIL_EPS
            and abs(lz - z) <= _TRAIL_EPS):
        return prev
    return list(prev[-3 * (MUNITION_TRAIL_SAMPLES - 1):]) + [x, y, z]


@dataclass(frozen=True)
class Revive:
    """A conditional return from one status value to another, on upsert.

    column      - the status column that may be rewritten
    from_values - the only values of `column` that are rewritten; any other
                  existing value is left exactly as it is
    to_value    - what `column` becomes when it held one of `from_values`
    at_column   - the timestamp column stamped when `column` is rewritten
    at_from     - the `row` key whose value `at_column` takes on a rewrite

    Everything is bound as a parameter, never interpolated. On INSERT (no
    existing row) a Revive adds nothing: the column default already applies.
    """

    column: str
    from_values: tuple[str, ...]
    to_value: str
    at_column: str
    at_from: str


@dataclass
class Write:
    """What a handler wants persisted.

    table     — target table name
    mode      — "upsert" (ON CONFLICT DO UPDATE by `key_columns`),
                "append" (plain INSERT; `key_columns` still names the PK so
                a duplicate CloudEvent id is a no-op via ON CONFLICT DO NOTHING),
                or "update" (plain UPDATE by `key_columns`; creates no row —
                a no-op, not an insert, when no row matches the key. For a
                claim that must be able to modify an existing asset without
                ever being able to conjure a new one, such as a Remove
                Entity for an asset_id this projector has no prior record
                of — see handlers/telemetry_latest.py's status-only branch)
    key_columns — primary-key column(s); the conflict target
    row       — column -> value. Values destined for jsonb columns are
                plain Python lists/dicts; `jsonb_columns` says which.
    jsonb_columns — names in `row` that must be json.dumps'd before binding
    revive    — upsert only: on conflict, move `revive.column` from one of
                `revive.from_values` to `revive.to_value` (stamping
                `revive.at_column` from the row's `revive.at_from`), else
                leave both columns as they were. Neither column may also be
                a key in `row`: the CASE must be their only assignment.
    sticky_label — upsert only: on conflict, keep the stored label_key and
                label unless originator_nation changes (a nation change
                clears both; a row that carries a body or no nation is
                unaffected). Only built when PROJECTOR_LABEL_STICKY is on.
    labels_from_record — append or upsert: the asset_id whose label record
                (telemetry_latest_state at this tier) labels the row. The
                row is written only when that record carries a nation (an
                upsert then also refreshes the stored label from the
                record); `row` must not hold the label columns itself. Not
                combined with `revive`, `sticky_label` or `archive_to`.
    archive_to — upsert only: a history table. The statement first copies the
                stored row for the key into it when the incoming row's
                declared_at is newer than the stored one (see build_sql).
    """

    table: str
    mode: str
    key_columns: list[str]
    row: dict[str, Any]
    jsonb_columns: set[str] = field(default_factory=set)
    revive: Revive | None = None
    sticky_label: bool = False
    labels_from_record: str | None = None
    archive_to: str | None = None


# What `execute` returns for a labelled append. The two refusals are the
# element path's reasons (handlers/asset_element_telemetry.py). For a labelled
# upsert "inserted" means the row was written (inserted or updated); it never
# returns "duplicate".
LABELLED_APPEND_OUTCOMES = (
    "inserted", "duplicate", "no_label_record", "label_record_unlabelled")
LABEL_COLUMNS = ("originator_nation", "releasable_to")
# Off (default): the labelled append copies only the nation pair from the tier
# record. On: it also copies label_key and label, for a store that has those
# columns on the target table (stack migration, PR #8). The environment is
# read at import; the SQL builder looks the attribute up at each call.
PROJECTOR_LABEL_APPEND = os.getenv("PROJECTOR_LABEL_APPEND", "") == "1"
LABEL_BODY_COLUMNS = ("label_key", "label")
# Off by default. On: an upsert with `sticky_label` names label_key and label
# in its SET list, so it is for a store that has those columns on the target
# table (stack #8). Read at import; the builder looks the attribute up at
# each call.
PROJECTOR_LABEL_STICKY = os.getenv("PROJECTOR_LABEL_STICKY", "") == "1"


# The copy rule for a label body, from a source row S to a target row (one
# definition; every writer below builds its SQL from it). The body is always
# S.label. The key is S.label_key when S carries a body or when S was refused
# ('refused:...'); otherwise NULL, so the store keys the target from the
# nation columns copied beside it, as it keyed S.
LAUNCH_ABSENT_KEY = "refused:launch_absent"
# The keys of an inventory row held because the tier record cannot label it.
NO_LABEL_RECORD_KEY = "refused:no_label_record"
LABEL_RECORD_UNLABELLED_KEY = "refused:label_record_unlabelled"


def label_copy_key_sql(src_label: str, src_key: str) -> str:
    """SQL for the target's label_key under the copy rule. The target takes
    `src_label` unchanged as its label."""
    return (f"CASE WHEN {src_label} IS NOT NULL OR {src_key} LIKE 'refused:%' "
            f"THEN {src_key} END")


def track_release_gate_sql(target_key: str) -> str:
    """True for a track row that may take a launch row's label: not yet keyed,
    or withheld only because its launch row was absent. A track refused for
    any other reason is never released."""
    return f"({target_key} IS NULL OR {target_key} = '{LAUNCH_ABSENT_KEY}')"


def _jsonb_or_null(value: Any) -> str | None:
    """A jsonb bind: SQL NULL stays NULL (json.dumps(None) would be jsonb null)."""
    return None if value is None else json.dumps(value)


ELEMENT_STATE_COLUMNS = (
    "asset_id", "element_path", "parent_path", "depth", "layer_name",
    "health", "health_band", "temp_c", "load_pct", "tx_active", "rx_active",
    "moved_by", "value_changes", "subtree_changes", "subtree_changes_window",
    "observed_at", "updated_at", "originator_nation", "releasable_to",
    "provenance", "label_key", "label",
)

# table -> owner table. Rows are deleted only when the owner has no row for
# the asset (see PostgresPool.build_prune_sql).
PARENT_OWNED_PRUNE = {"asset_element_state": "asset_element_telemetry"}


class StoreNotConfigured(RuntimeError):
    """Neither POSTGRES_DSN nor the PG* environment names a store."""


def store_dsn_from_env() -> str | None:
    """Resolve the store connection source.

    Returns the DSN when POSTGRES_DSN is set and non-empty (docker compose
    fallback). Returns None when the standard PG* environment (PGHOST
    non-empty) is the source: asyncpg reads PGHOST/PGPORT/PGDATABASE/
    PGUSER/PGPASSWORD/PGSSLMODE itself when called with no DSN, so the
    password never passes through a string built here. Raises
    StoreNotConfigured when neither is set. Logs the source, never a value
    of the DSN or the password.
    """
    dsn = os.getenv("POSTGRES_DSN", "")
    if dsn:
        log.info("store connection: POSTGRES_DSN (compose fallback)")
        return dsn
    host = os.getenv("PGHOST", "")
    if host:
        log.info(
            "store connection: PG* environment (host=%s db=%s user=%s)",
            host, os.getenv("PGDATABASE", ""), os.getenv("PGUSER", ""),
        )
        return None
    raise StoreNotConfigured(
        "store connection not configured: set PGHOST (with PGDATABASE, "
        "PGUSER and PGPASSWORD or PGPASSFILE) or, for docker compose, "
        "POSTGRES_DSN"
    )


class PostgresPool:
    """Owns the asyncpg pool and executes Writes with retry."""

    def __init__(
        self,
        dsn: str | None,
        *,
        retry_base_seconds: float = 0.5,
        retry_max_seconds: float = 30.0,
    ) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None
        self._retry_base = retry_base_seconds
        self._retry_max = retry_max_seconds
        # munition_track.trail_ecef probe: True is kept for the life of the
        # pool; False is re-probed after _TRAIL_PROBE_RETRY_S (monotonic).
        self._trail_supported: bool | None = None
        self._trail_recheck_at = 0.0

    async def _munition_trail_supported(self, conn) -> bool:
        """Does munition_track have trail_ecef here? The bundle image carrying
        the migration can lag this image; without the column the old SQL runs."""
        if self._trail_supported is True:
            return True
        now = time.monotonic()
        if self._trail_supported is False and now < self._trail_recheck_at:
            return False
        found = await conn.fetchval(
            'SELECT 1 FROM information_schema.columns '
            'WHERE table_schema = current_schema() '
            "AND table_name = 'munition_track' AND column_name = 'trail_ecef'")
        self._trail_supported = found is not None
        if not self._trail_supported:
            self._trail_recheck_at = now + _TRAIL_PROBE_RETRY_S
            log.warning(
                "munition_track.trail_ecef is absent (schema older than this "
                "projector); writing tracks without a trail, re-probing in %ds",
                int(_TRAIL_PROBE_RETRY_S))
        return self._trail_supported

    async def connect(self) -> None:
        """Open the pool. Retries until Postgres is reachable."""
        attempt = 0
        while True:
            try:
                self._pool = await asyncpg.create_pool(
                    self._dsn, min_size=2, max_size=10
                )
                log.info("postgres pool ready")
                return
            except (OSError, asyncpg.PostgresError) as exc:
                delay = self._backoff(attempt)
                log.warning(
                    "postgres connect failed (attempt %d): %s — retrying in %.1fs",
                    attempt + 1,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
                attempt += 1

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def _backoff(self, attempt: int) -> float:
        return min(
            self._retry_base * (2 ** min(attempt, _BACKOFF_EXPONENT_CAP)),
            self._retry_max,
        )

    # -- SQL building -------------------------------------------------------

    @staticmethod
    def build_sql(write: Write) -> str:
        """Return the parameterised SQL for a Write. Pure — unit-testable."""
        cols = list(write.row.keys())
        revive = write.revive
        if write.sticky_label and write.mode != "upsert":
            raise ValueError("Write.sticky_label is only valid for mode 'upsert'")
        if revive is not None:
            if write.mode != "upsert":
                raise ValueError("Write.revive is only valid for mode 'upsert'")
            if revive.column in write.row or revive.at_column in write.row:
                raise ValueError(
                    "Write.revive columns must not also be keys in row: "
                    "the CASE must be their only assignment"
                )
            if revive.at_from not in write.row:
                raise ValueError(
                    f"Write.revive.at_from {revive.at_from!r} is not a key in row"
                )
        if write.labels_from_record is not None:
            if write.mode not in ("append", "upsert"):
                raise ValueError(
                    "Write.labels_from_record is only valid for mode "
                    "'append' or 'upsert'")
            if write.mode == "upsert" and (
                    revive is not None or write.sticky_label):
                raise ValueError(
                    "Write.labels_from_record upserts must not use "
                    "revive or sticky_label")
            if write.archive_to is not None:
                # The labelled statements return before the archive step, so
                # the stored row would be replaced without being archived.
                raise ValueError(
                    "Write.labels_from_record must not use archive_to")
            if any(c in write.row for c in LABEL_COLUMNS):
                raise ValueError(
                    "Write.labels_from_record rows must not carry "
                    "originator_nation / releasable_to: the record labels them")
            if PROJECTOR_LABEL_APPEND and any(
                    c in write.row for c in LABEL_BODY_COLUMNS):
                raise ValueError(
                    "Write.labels_from_record rows must not carry "
                    "label_key / label: the record labels them")
        if write.archive_to is not None:
            if write.mode != "upsert":
                raise ValueError("Write.archive_to is only valid for mode 'upsert'")
            if "declared_at" not in write.row or any(
                    k not in write.row for k in write.key_columns):
                raise ValueError(
                    "Write.archive_to needs declared_at and the key columns in row")
        placeholders = [f"${i + 1}" for i in range(len(cols))]
        col_list = ", ".join(f'"{c}"' for c in cols)
        val_list = ", ".join(placeholders)
        conflict = ", ".join(f'"{c}"' for c in write.key_columns)

        if write.mode == "append" and write.labels_from_record is not None:
            # One statement, so an outage is retried like any write and no
            # offset moves past it. The condition is releasability_from's:
            # a nation labels the row, and a NULL releasable_to is stored
            # as [] (text[], as in the stack migrations). The three counts
            # say which outcome it was: no record, unlabelled record,
            # inserted, or (record labelled, nothing inserted) a replay.
            asset_param = f"${len(cols) + 1}"
            if PROJECTOR_LABEL_APPEND:
                lab_cols = "originator_nation, releasable_to, label_key, label"
                ins_cols = '"originator_nation", "releasable_to", "label_key", "label"'
                sel_cols = ("lab.originator_nation, "
                            "COALESCE(lab.releasable_to, '{}'::text[]), "
                            "lab.label_key, lab.label")
            else:
                lab_cols = "originator_nation, releasable_to"
                ins_cols = '"originator_nation", "releasable_to"'
                sel_cols = ("lab.originator_nation, "
                            "COALESCE(lab.releasable_to, '{}'::text[])")
            return (
                f"WITH lab AS (SELECT {lab_cols} "
                f'FROM "telemetry_latest_state" WHERE "asset_id" = {asset_param}), '
                f'ins AS (INSERT INTO "{write.table}" ({col_list}, '
                f"{ins_cols}) "
                f"SELECT {val_list}, {sel_cols} FROM lab "
                "WHERE COALESCE(lab.originator_nation, '') <> '' "
                f"ON CONFLICT ({conflict}) DO NOTHING RETURNING 1) "
                "SELECT (SELECT count(*) FROM lab) AS lab_rows, "
                "(SELECT count(*) FROM lab "
                "WHERE COALESCE(originator_nation, '') <> '') AS labelled_rows, "
                "(SELECT count(*) FROM ins) AS inserted_rows"
            )

        if write.mode == "upsert" and write.labels_from_record is not None:
            # Same shape as the labelled append, but a conflict updates the
            # row, label columns included, from the record. A row the record
            # cannot label is stored hidden (no nation, empty releasable_to,
            # and with label append a refused key and no label) by a second
            # CTE that runs only then. It replaces a stored row only when
            # that row is itself hidden, so a stored labelled row stays as it
            # was. The three result counts are the labelled path's alone.
            asset_param = f"${len(cols) + 1}"
            lab_cols = "originator_nation, releasable_to"
            ins_cols = '"originator_nation", "releasable_to"'
            sel_cols = ("lab.originator_nation, "
                        "COALESCE(lab.releasable_to, '{}'::text[])")
            label_sets = ('"originator_nation" = EXCLUDED."originator_nation", '
                          '"releasable_to" = EXCLUDED."releasable_to"')
            if PROJECTOR_LABEL_APPEND:
                lab_cols += ", label_key, label"
                ins_cols += ', "label_key", "label"'
                sel_cols += (", " + label_copy_key_sql('lab.label', 'lab.label_key')
                             + ", lab.label")
                label_sets += (', "label_key" = EXCLUDED."label_key", '
                               '"label" = EXCLUDED."label"')
            row_sets = ", ".join(
                f'"{c}" = EXCLUDED."{c}"'
                for c in cols if c not in write.key_columns)
            sets = f"{row_sets}, {label_sets}" if row_sets else label_sets
            held_sel = "NULL::text, '{}'::text[]"
            if PROJECTOR_LABEL_APPEND:
                held_sel += (
                    ", CASE WHEN EXISTS (SELECT 1 FROM lab) THEN "
                    f"'{LABEL_RECORD_UNLABELLED_KEY}' "
                    f"ELSE '{NO_LABEL_RECORD_KEY}' END, NULL::jsonb")
            held_conflict = (
                f'DO UPDATE SET {row_sets} WHERE "{write.table}".'
                '"originator_nation" IS NULL' if row_sets else "DO NOTHING")
            return (
                f"WITH lab AS (SELECT {lab_cols} "
                f'FROM "telemetry_latest_state" WHERE "asset_id" = {asset_param}), '
                f'ins AS (INSERT INTO "{write.table}" ({col_list}, '
                f"{ins_cols}) "
                f"SELECT {val_list}, {sel_cols} FROM lab "
                "WHERE COALESCE(lab.originator_nation, '') <> '' "
                f"ON CONFLICT ({conflict}) DO UPDATE SET {sets} RETURNING 1), "
                f'held AS (INSERT INTO "{write.table}" ({col_list}, '
                f"{ins_cols}) "
                f"SELECT {val_list}, {held_sel} "
                "WHERE NOT EXISTS (SELECT 1 FROM lab "
                "WHERE COALESCE(lab.originator_nation, '') <> '') "
                f"ON CONFLICT ({conflict}) {held_conflict} RETURNING 1) "
                "SELECT (SELECT count(*) FROM lab) AS lab_rows, "
                "(SELECT count(*) FROM lab "
                "WHERE COALESCE(originator_nation, '') <> '') AS labelled_rows, "
                "(SELECT count(*) FROM ins) AS inserted_rows"
            )

        if write.mode == "append":
            # A replayed CloudEvent (same id) is a harmless no-op.
            return (
                f'INSERT INTO "{write.table}" ({col_list}) '
                f"VALUES ({val_list}) "
                f"ON CONFLICT ({conflict}) DO NOTHING"
            )

        if write.mode == "update":
            # Plain UPDATE — cannot create a row (a no-op when no row
            # matches `key_columns`, never an insert). Reuse `placeholders`
            # (one per `cols` position) rather than renumbering, because
            # `_bind_values` binds values in that same `cols`/`row` order —
            # a key column keeps whatever placeholder its row position
            # already got, whether it lands in SET or WHERE below.
            set_clause = ", ".join(
                f'"{c}" = {placeholders[i]}'
                for i, c in enumerate(cols)
                if c not in write.key_columns
            )
            where_clause = " AND ".join(
                f'"{c}" = {placeholders[i]}'
                for i, c in enumerate(cols)
                if c in write.key_columns
            )
            return (
                f'UPDATE "{write.table}" SET {set_clause} '
                f"WHERE {where_clause}"
            )

        # upsert: overwrite every non-key column on conflict.
        updates = ", ".join(
            f'"{c}" = EXCLUDED."{c}"'
            for c in cols
            if c not in write.key_columns
        )
        if revive is not None:
            # from_values / to_value are bound after the row's own
            # placeholders (see _bind_values), never interpolated. Both
            # CASEs read the pre-update row (Postgres evaluates every SET
            # expression against the old row), so the status test in the
            # timestamp CASE still sees the old status and their order
            # here does not matter.
            n = len(cols)
            in_params = ", ".join(
                f"${n + 1 + i}" for i in range(len(revive.from_values))
            )
            to_param = f"${n + 1 + len(revive.from_values)}"
            t, c, a = write.table, revive.column, revive.at_column
            case = f'"{t}"."{c}" IN ({in_params})'
            revive_sql = (
                f'"{a}" = CASE WHEN {case} THEN EXCLUDED."{revive.at_from}" '
                f'ELSE "{t}"."{a}" END, '
                f'"{c}" = CASE WHEN {case} THEN {to_param} '
                f'ELSE "{t}"."{c}" END'
            )
            updates = f"{updates}, {revive_sql}" if updates else revive_sql
        if (PROJECTOR_LABEL_STICKY and write.sticky_label
                and "originator_nation" in write.row
                and not any(c in write.row for c in LABEL_BODY_COLUMNS)):
            # A body is cleared only when the nation changes. Postgres
            # evaluates every SET expression against the old row, so the test
            # sees the stored nation even though originator_nation is also
            # assigned. On INSERT the CASE adds nothing.
            t = write.table
            test = (f'"{t}"."originator_nation" IS DISTINCT FROM '
                    'EXCLUDED."originator_nation"')
            sticky_sql = (
                f'"label_key" = CASE WHEN {test} THEN NULL '
                f'ELSE "{t}"."label_key" END, '
                f'"label" = CASE WHEN {test} THEN NULL '
                f'ELSE "{t}"."label" END'
            )
            updates = f"{updates}, {sticky_sql}" if updates else sticky_sql
        upsert_sql = (
            f'INSERT INTO "{write.table}" ({col_list}) '
            f"VALUES ({val_list}) "
            f"ON CONFLICT ({conflict}) DO UPDATE SET {updates}"
        )
        if write.archive_to is not None:
            # One statement, so an outage is retried like any write. Both
            # parts see one snapshot, so the CTE copies the OLD row. The
            # copy is by column name: every column of `row` except
            # updated_at, plus replaced_at. Same or older declared_at
            # archives nothing. The history's PK (asset_id, declared_at)
            # makes a replay a no-op (bare ON CONFLICT DO NOTHING).
            t = write.table
            copied = ", ".join(f'"{c}"' for c in cols if c != "updated_at")
            src = ", ".join(f'"{t}"."{c}"' for c in cols if c != "updated_at")
            where = " AND ".join(
                f'"{t}"."{c}" = {placeholders[cols.index(c)]}'
                for c in write.key_columns
            )
            at = placeholders[cols.index("declared_at")]
            return (
                f'WITH arch AS (INSERT INTO "{write.archive_to}" '
                f'({copied}, "replaced_at") SELECT {src}, now() '
                f'FROM "{t}" WHERE {where} AND "{t}"."declared_at" < {at} '
                f"ON CONFLICT DO NOTHING) {upsert_sql}"
            )
        return upsert_sql

    @staticmethod
    def _bind_values(write: Write) -> list[Any]:
        values: list[Any] = []
        for col, val in write.row.items():
            # `label` is jsonb on every table that carries it, and handlers
            # splat it in through releasability_from without naming it in
            # jsonb_columns, so a dict there is always encoded.
            if val is not None and (col in write.jsonb_columns
                                    or (col == "label" and isinstance(val, dict))):
                values.append(json.dumps(val))
            else:
                values.append(val)
        if write.revive is not None:
            values.extend(write.revive.from_values)
            values.append(write.revive.to_value)
        if write.labels_from_record is not None:
            values.append(write.labels_from_record)
        return values

    @staticmethod
    def labelled_append_outcome(lab_rows: int, labelled_rows: int,
                                inserted_rows: int) -> str:
        """The labelled append's three counts -> one of
        LABELLED_APPEND_OUTCOMES. Pure."""
        if lab_rows == 0:
            return "no_label_record"
        if labelled_rows == 0:
            return "label_record_unlabelled"
        return "inserted" if inserted_rows else "duplicate"

    # -- execution ----------------------------------------------------------

    async def execute(self, write: Write) -> int | str | None:
        """Execute a Write, retrying on transient failure until it succeeds.

        Returns the rows-affected count for mode "update" (asyncpg's status
        string, e.g. "UPDATE 0" / "UPDATE 1", parsed the same way
        `prune_older_than` and `sweep_reporting_staleness` already parse
        their own DELETE/UPDATE counts). A labelled append
        (`labels_from_record`) returns one of LABELLED_APPEND_OUTCOMES; a
        store outage is retried here like any write, so a refusal is only
        ever the record's answer. Other modes are unchanged: no
        caller of "upsert"/"append" reads a return value today, so this
        stays None for them rather than guessing at a meaning.
        """
        if self._pool is None:
            raise RuntimeError("PostgresPool.execute called before connect()")
        sql = self.build_sql(write)
        values = self._bind_values(write)
        attempt = 0
        while True:
            try:
                if write.labels_from_record is not None:
                    async with self._pool.acquire() as conn:
                        rec = await conn.fetchrow(sql, *values)
                    return self.labelled_append_outcome(rec[0], rec[1], rec[2])
                async with self._pool.acquire() as conn:
                    result = await conn.execute(sql, *values)
                if write.mode == "update":
                    try:
                        return int(result.split()[-1])
                    except (ValueError, IndexError):  # pragma: no cover
                        return 0
                return None
            except (OSError, asyncpg.PostgresConnectionError) as exc:
                # Transient — Postgres restarting, network blip. Retry.
                delay = self._backoff(attempt)
                log.warning(
                    "postgres write to %s failed (attempt %d): %s — retry in %.1fs",
                    write.table,
                    attempt + 1,
                    exc,
                    delay,
                )
                await asyncio.sleep(delay)
                attempt += 1
            except asyncpg.PostgresError as exc:
                # Data/constraint error — retrying won't help. Surface it so
                # the caller can log-and-skip (do NOT commit the offset on a
                # raise; the caller decides). Re-raise as a clear type.
                raise PostgresWriteError(
                    f"non-retryable write to {write.table}: {exc}"
                ) from exc

    # -- failure_episodes: first write wins (ADR-0051) -----------------------

    _FAILURE_EPISODE_JSONB = frozenset({"sources", "mod_compliance", "label"})

    @staticmethod
    def build_failure_episode_insert_sql(columns: list[str]) -> str:
        """INSERT .. ON CONFLICT DO NOTHING for failure_episodes. Pure.

        A closed episode is history: the first write wins and a replay never
        overwrites. There is deliberately no DO UPDATE here."""
        col_list = ", ".join(f'"{c}"' for c in columns)
        val_list = ", ".join(f"${i + 1}" for i in range(len(columns)))
        return (f'INSERT INTO "failure_episodes" ({col_list}) '
                f'VALUES ({val_list}) '
                f'ON CONFLICT ("episode_id", "detected_at") DO NOTHING')

    @staticmethod
    def build_failure_episode_hash_sql() -> str:
        return ('SELECT "body_sha256" FROM "failure_episodes" '
                'WHERE "episode_id" = $1 AND "detected_at" = $2')

    @staticmethod
    def build_failure_episode_withheld_sql(columns: list[str]) -> str:
        """INSERT .. ON CONFLICT DO UPDATE times_seen for the withheld table."""
        col_list = ", ".join(f'"{c}"' for c in columns)
        val_list = ", ".join(f"${i + 1}" for i in range(len(columns)))
        return (f'INSERT INTO "failure_episodes_withheld" AS t ({col_list}) '
                f'VALUES ({val_list}) '
                f'ON CONFLICT ("body_sha256", "stage", "reason") '
                f'DO UPDATE SET "times_seen" = t."times_seen" + 1, '
                f'"last_seen_at" = now()')

    async def _retrying(self, what: str, op: Any) -> Any:
        """Run `op(conn)` on one connection with execute()'s retry loop:
        transient errors back off and retry until success; any other
        asyncpg.PostgresError raises PostgresWriteError."""
        if self._pool is None:
            raise RuntimeError(f"PostgresPool.{what} called before connect()")
        attempt = 0
        while True:
            try:
                async with self._pool.acquire() as conn:
                    return await op(conn)
            except (OSError, asyncpg.PostgresConnectionError) as exc:
                delay = self._backoff(attempt)
                log.warning(
                    "postgres %s failed (attempt %d): %s — retry in %.1fs",
                    what, attempt + 1, exc, delay)
                await asyncio.sleep(delay)
                attempt += 1
            except asyncpg.PostgresError as exc:
                raise PostgresWriteError(
                    f"non-retryable {what}: {exc}") from exc

    def _bind_row(self, row: dict[str, Any]) -> list[Any]:
        return [json.dumps(v) if (c in self._FAILURE_EPISODE_JSONB
                                  and v is not None) else v
                for c, v in row.items()]

    async def upsert_failure_episode_withheld(self, row: dict[str, Any]) -> None:
        """Keep a refused record with its reason. A repeat of the same
        (body_sha256, stage, reason) bumps times_seen and last_seen_at."""
        sql = self.build_failure_episode_withheld_sql(list(row.keys()))
        values = [json.dumps(v) if c == "body" else v for c, v in row.items()]

        async def op(conn: Any) -> None:
            await conn.execute(sql, *values)

        await self._retrying("upsert_failure_episode_withheld", op)

    async def fetch_label_policy_id(self) -> str | None:
        """The active label policy id (DESIGN-2026-11-06 section 1.1), or None
        when the label_policy table does not exist yet or has no row."""
        async def op(conn: Any) -> str | None:
            if await conn.fetchval("SELECT to_regclass('label_policy')") is None:
                return None
            return await conn.fetchval("SELECT policy_id FROM label_policy")

        return await self._retrying("fetch_label_policy_id", op)

    async def insert_failure_episode(self, row: dict[str, Any]) -> str:
        """First write wins. Returns "inserted", "duplicate" (a row with this
        key and the same body_sha256 exists) or "conflict" (same key, other
        body; the stored row is untouched)."""
        sql = self.build_failure_episode_insert_sql(list(row.keys()))
        values = self._bind_row(row)

        async def op(conn: Any) -> str:
            status = await conn.execute(sql, *values)
            if str(status).split()[-1] != "0":
                return "inserted"
            stored = await conn.fetchval(
                self.build_failure_episode_hash_sql(),
                row["episode_id"], row["detected_at"])
            if stored == row["body_sha256"]:
                return "duplicate"
            return StoredHashOutcome("conflict", stored or "")

        return await self._retrying("insert_failure_episode", op)

    @staticmethod
    def build_staleness_sweep_sql(
        table: str,
        *,
        sample_column: str,
        reporting_column: str,
        reporting_at_column: str,
    ) -> str:
        """UPDATE, never DELETE — a row that passes out of the staleness
        window flips its reporting_status; it does not disappear (ADR-0044
        §1, "no deletes... anywhere, on the asset path"). Pure — unit
        testable without a live Postgres, same as `build_sql`.

        $1 = the "not_reporting" value, $2 = this reader's own now, $3 =
        this reader's own stale_after_s. Only rows not already flagged are
        touched, so a repeated sweep over an already-stale row is a no-op
        rather than repeatedly bumping reporting_at_column.

        `$2::timestamptz` is load-bearing: uncast, Postgres infers $2 from
        `$2 - interval` as an interval, and the comparison becomes
        timestamptz < interval, which fails on every pass. Only a real server
        can see that (test_sweep_real_postgres.py).
        """
        return (
            f'UPDATE "{table}" SET '
            f'"{reporting_column}" = $1, "{reporting_at_column}" = $2 '
            f'WHERE "{sample_column}" < $2::timestamptz - ($3 || \' seconds\')::interval '
            f'AND "{reporting_column}" != $1'
        )

    async def sweep_reporting_staleness(
        self,
        table: str,
        *,
        sample_column: str,
        reporting_column: str,
        reporting_at_column: str,
        not_reporting_value: str,
        stale_after_s: float,
        now: Any,
    ) -> int:
        """Flip rows whose sample is older than `stale_after_s`, as measured
        by THIS pool's own `now`, to `not_reporting_value`. Returns rows
        touched.

        Deliberately does not also flip stale rows back to "reporting" —
        recovery is the arrival path's job (a handler writes
        reporting_status="reporting" unconditionally on every message; see
        handlers/telemetry_latest.py). This sweep only ever moves in the
        stale direction, which is what makes it safe to run independently,
        on its own interval, per reading tier (ADR §4).
        """
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.sweep_reporting_staleness before connect()"
            )
        sql = self.build_staleness_sweep_sql(
            table,
            sample_column=sample_column,
            reporting_column=reporting_column,
            reporting_at_column=reporting_at_column,
        )
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, not_reporting_value, now, str(stale_after_s))
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    # -- effector_launch (launch-record admission/termination) -------------
    #
    # `effector_launch` is the one table in this projector whose handler owns
    # its own Postgres I/O (config.Mapping mode "custom" — see handlers/
    # effector_launch.py and main.py's dispatch branch for it), because two
    # of its three operations cannot be expressed as a single pure Write:
    #
    #   * Fire needs a READ before it decides whether to write at all (the
    #     launcher-admission check) — `row_exists` below, a generic version
    #     of the EXISTS-join idiom `build_prune_sql` already uses.
    #   * Detonation needs to know the row's OLD terminal_state to tell
    #     apart "no matching Fire" / "a real result replacing an
    #     already-timed-out row" / "a duplicate of an already-terminal row"
    #     / "the normal case" — a plain UPDATE's rows-affected count (which
    #     `execute()` already reports for mode="update", so that ability did
    #     not need adding) can only ever distinguish zero from non-zero, not
    #     which of the three non-zero cases happened. `apply_effector_
    #     detonation` below reads the old value with SELECT ... FOR UPDATE
    #     and decides inside the same transaction.
    #
    # Fire's own write, once admitted, needs nothing bespoke — it is a plain
    # `Write(mode="append", ...)` through the existing `execute()`/`build_sql`
    # path above, same ON CONFLICT DO NOTHING idempotency every other
    # append-mode handler gets for free.

    @staticmethod
    def build_row_exists_sql(table: str, column: str) -> str:
        """Pure — unit testable without a live Postgres, same as `build_sql`.
        $1 = the value to look for."""
        return f'SELECT EXISTS (SELECT 1 FROM "{table}" WHERE "{column}" = $1)'

    async def row_exists(self, table: str, column: str, value: Any) -> bool:
        """Generic admission-style check: does any row have `column` = value?
        Used by the effector_launch Fire path to confirm the launcher is a
        known asset (a `telemetry_latest_state` row exists for it) before
        admitting the launch."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.row_exists before connect()")
        sql = self.build_row_exists_sql(table, column)
        async with self._pool.acquire() as conn:
            return bool(await conn.fetchval(sql, value))

    async def apply_effector_detonation(
        self,
        *,
        event_urn: str,
        terminal_state: str,
        detonation_result: int,
        terminated_at: Any,
        now: Any,
    ) -> tuple[str, int | None]:
        """Apply a Detonation to `effector_launch` by event_urn. Returns
        (outcome, old_detonation_result) where outcome is one of:

          "updated"     — the row was in flight (terminal_state IS NULL);
                          now resolved with a real result.
          "late"        — the row was already 'unresolved' (the timeout
                          sweep fired first); the real result replaces it
                          and late_terminal is set true. A termination
                          event outranks a timeout inference.
          "replayed"    — the row was already terminal with a real result,
                          and that result is the SAME detonation_result
                          this call is carrying -- the same Detonation
                          reaching the store a second time (e.g. an edge
                          projector and the HQ projector both admitting the
                          same Fire and then both applying the same
                          Detonation). Left unchanged; not a refusal.
          "conflicting" — the row was already terminal with a real result,
                          and that result is a DIFFERENT detonation_result
                          -- two different termination claims for the same
                          event_urn. Left unchanged; a real problem, unlike
                          "replayed".
          "no_fire"     — no row exists for this event_urn; nothing to
                          update.

        old_detonation_result is the row's previous value (None if no row
        existed), for a caller that wants to log what the new result
        conflicted with.

        SELECT ... FOR UPDATE then a conditional UPDATE in the same
        transaction: these outcomes depend on the row's OLD terminal_state
        (and, for the terminal case, its OLD detonation_result), which a
        single WHERE-matched UPDATE's rows-affected count cannot
        distinguish (see the module-level comment above this method).
        """
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.apply_effector_detonation before connect()"
            )
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    'SELECT "terminal_state", "detonation_result" '
                    'FROM "effector_launch" WHERE "event_urn" = $1 FOR UPDATE',
                    event_urn,
                )
                if row is None:
                    return "no_fire", None
                old_state = row["terminal_state"]
                old_result = row["detonation_result"]
                if old_state is not None and old_state != "unresolved":
                    if old_result == detonation_result:
                        return "replayed", old_result
                    return "conflicting", old_result
                late = old_state == "unresolved"
                await conn.execute(
                    'UPDATE "effector_launch" SET '
                    '"terminal_state" = $1, "detonation_result" = $2, '
                    '"terminated_at" = $3, "late_terminal" = $4, '
                    '"updated_at" = $5 '
                    'WHERE "event_urn" = $6',
                    terminal_state, detonation_result, terminated_at,
                    late, now, event_urn,
                )
                return ("late" if late else "updated"), old_result

    @staticmethod
    def build_effector_timeout_sweep_sql() -> str:
        """UPDATE, never DELETE — same discipline as
        `build_staleness_sweep_sql` (ADR-0044 rule 3, "no deletes on the
        asset path"; effector_launch is not asset-ttl-pruned at all — see
        projector_config.yaml's effector-events entry — but the "never
        delete a launch row" rule is the same one in spirit: expended must
        never decrease).

        $1 = this reader's own now, $2 = EFFECTOR_TERMINAL_TIMEOUT_S. Only
        rows still in flight (terminal_state IS NULL) and past the timeout
        are touched."""
        return (
            'UPDATE "effector_launch" SET '
            '"terminal_state" = \'unresolved\', "terminated_at" = $1, '
            '"updated_at" = $1 '
            'WHERE "terminal_state" IS NULL '
            'AND "launched_at" < $1::timestamptz - ($2 || \' seconds\')::interval'
        )

    async def sweep_effector_timeouts(self, *, timeout_s: float, now: Any) -> int:
        """Mark in-flight rows past EFFECTOR_TERMINAL_TIMEOUT_S as
        'unresolved'. Returns rows touched."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.sweep_effector_timeouts before connect()")
        sql = self.build_effector_timeout_sweep_sql()
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, now, str(timeout_s))
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    # -- munition_track (ADR-0049) ------------------------------------------
    # `silent` below is a track state on this tier's own arrival clock
    # (last_heard_at), never a launch outcome; effector_launch.terminal_state
    # is not written by anything in this block (it is only read, to join).

    async def upsert_munition_track(
        self,
        *,
        munition_asset_id: str,
        munition_type: str,
        ecef: tuple[float, float, float],
        sample_time: Any,
        edge_id: str,
        region_id: str,
        now: Any,
    ) -> tuple[str, bool]:
        """Insert or advance one munition's track. Returns (outcome, joined):

          "inserted"       -- no row existed. The launcher, event and labels
                              are copied from the newest effector_launch row
                              naming this munition (joined=True), else left
                              NULL with edge/region from the record.
          "updated"        -- non-terminal row; last_heard_at set, and ECEF /
                              last_sample_at advanced because the sample is
                              newer.
          "stale"          -- non-terminal row, sample not newer; only
                              last_heard_at touched (the track is still alive).
          "after_terminal" -- row already terminal; nothing written except
                              the launcher heal below.

        `joined` is also True when a track that was still unlabelled took its
        launcher from the launch row on this write (updated / stale /
        after_terminal): the back-fill in join_munition_track_launcher can
        lose a commit race with the first sample, and the next track write or
        the sweep (heal_munition_track_launchers) closes it.
        """
        if self._pool is None:
            raise RuntimeError("PostgresPool.upsert_munition_track before connect()")
        x, y, z = ecef
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                trail = await self._munition_trail_supported(conn)
                for _ in range(2):
                    row = await conn.fetchrow(
                        'SELECT "terminal_state", "last_sample_at", '
                        '"launcher_asset_id"'
                        + (', "trail_ecef"' if trail else '') + ' '
                        'FROM "munition_track" WHERE "munition_asset_id" = $1 '
                        'FOR UPDATE',
                        munition_asset_id,
                    )
                    if row is not None:
                        break
                    launch = await conn.fetchrow(
                        'SELECT "launcher_asset_id", "event_urn", "edge_id", '
                        '"region_id", "originator_nation", "releasable_to", '
                        '"label", "label_key" '
                        'FROM "effector_launch" WHERE "munition_asset_id" = $1 '
                        'ORDER BY "launched_at" DESC LIMIT 1',
                        munition_asset_id,
                    )
                    # No launch row yet: the track is withheld (refused, no
                    # default label) until the Fire arrives and releases it.
                    inserted = await conn.execute(
                        'INSERT INTO "munition_track" ("munition_asset_id", '
                        '"launcher_asset_id", "event_urn", "munition_type", '
                        '"ecef_x", "ecef_y", "ecef_z", "first_seen_at", '
                        '"last_sample_at", "last_heard_at", "edge_id", '
                        '"region_id", "originator_nation", "releasable_to", '
                        '"updated_at", "label", "label_key"'
                        + (', "trail_ecef"' if trail else '') + ') '
                        'VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, $9, $10, '
                        '$11, $12, $13, $9, $14::jsonb, '
                        + label_copy_key_sql('$14::jsonb', '$15::text')
                        + (', $16' if trail else '') + ') '
                        'ON CONFLICT ("munition_asset_id") DO NOTHING',
                        munition_asset_id,
                        launch["launcher_asset_id"] if launch else None,
                        launch["event_urn"] if launch else None,
                        munition_type, x, y, z, sample_time, now,
                        (launch["edge_id"] if launch else None) or edge_id,
                        (launch["region_id"] if launch else None) or region_id,
                        launch["originator_nation"] if launch else None,
                        launch["releasable_to"] if launch else None,
                        # jsonb text exactly as this connection read it (no
                        # codec is registered); _jsonb_or_null here would
                        # encode it a second time.
                        launch["label"] if launch else None,
                        launch["label_key"] if launch else LAUNCH_ABSENT_KEY,
                        *(([x, y, z],) if trail else ()),
                    )
                    if inserted.endswith(" 1"):
                        return "inserted", launch is not None
                    # Lost an insert race; re-select the winner and advance it.
                else:  # pragma: no cover
                    return "stale", False
                # A track still without a launcher re-joins the newest launch
                # on every write that touches it, in this transaction: the
                # insert-time join and the Fire's back-fill can both miss
                # (each commits before the other can see it).
                unlabelled = row["launcher_asset_id"] is None
                if row["terminal_state"] is not None:
                    return "after_terminal", (
                        unlabelled and await self._heal_one(conn, munition_asset_id, now))
                if sample_time > row["last_sample_at"]:
                    await conn.execute(
                        'UPDATE "munition_track" SET "ecef_x" = $2, "ecef_y" = $3, '
                        '"ecef_z" = $4, "last_sample_at" = $5, '
                        '"last_heard_at" = $6, "updated_at" = $6'
                        + (', "trail_ecef" = $7' if trail else '') + ' '
                        'WHERE "munition_asset_id" = $1',
                        munition_asset_id, x, y, z, sample_time, now,
                        *((next_munition_trail(row["trail_ecef"], x, y, z),)
                          if trail else ()),
                    )
                    return "updated", (
                        unlabelled and await self._heal_one(conn, munition_asset_id, now))
                await conn.execute(
                    'UPDATE "munition_track" SET "last_heard_at" = $2, '
                    '"updated_at" = $2 WHERE "munition_asset_id" = $1',
                    munition_asset_id, now,
                )
                return "stale", (
                    unlabelled and await self._heal_one(conn, munition_asset_id, now))

    async def join_munition_track_launcher(
        self,
        *,
        munition_asset_id: str,
        launcher_asset_id: str,
        event_urn: str,
        edge_id: str | None,
        region_id: str | None,
        originator_nation: str | None,
        releasable_to: list[str] | None,
        now: Any,
        label: dict[str, Any] | None = None,
        label_key: str | None = None,
    ) -> int:
        """Fire arrived after its track: give the track its launcher, event
        and the launcher's labels. Only rows still without a launcher are
        touched, so a later Fire cannot re-home a joined track. Returns rows
        touched. This can lose a commit race with the track's first insert
        (neither side sees the other's uncommitted row); the next track write
        and the sweep heal (heal_munition_track_launchers) close that."""
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.join_munition_track_launcher before connect()"
            )
        async with self._pool.acquire() as conn:
            result = await conn.execute(
                'UPDATE "munition_track" SET "launcher_asset_id" = $2, '
                '"event_urn" = $3, "edge_id" = COALESCE($4, "edge_id"), '
                '"region_id" = COALESCE($5, "region_id"), '
                '"originator_nation" = $6, "releasable_to" = $7, '
                '"updated_at" = $8, '
                + self._track_label_set_sql('"munition_track"', '$9::jsonb', '$10::text')
                + ' WHERE "munition_asset_id" = $1 AND "launcher_asset_id" IS NULL',
                munition_asset_id, launcher_asset_id, event_urn, edge_id,
                region_id, originator_nation, releasable_to, now,
                _jsonb_or_null(label), label_key,
            )
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    async def terminate_munition_track(
        self,
        *,
        munition_asset_id: str | None,
        event_urn: str,
        terminal_state: str,
        detonation_result: int,
        terminated_at: Any,
        now: Any,
    ) -> str:
        """Terminate a track from a Detonation. The key is the record's own
        munition id, else the munition_asset_id of the effector_launch row for
        `event_urn`. Returns:

          "terminated" -- an in-flight track now carries the result.
          "late"       -- the track was 'silent'; the real result replaces it
                          and late_terminal is set (a termination event
                          outranks a silence inference).
          "replayed"   -- already terminal with a real result; nothing written.
          "skipped"    -- no key, or no track row for it.
        """
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.terminate_munition_track before connect()"
            )
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                key = munition_asset_id or await conn.fetchval(
                    'SELECT "munition_asset_id" FROM "effector_launch" '
                    'WHERE "event_urn" = $1',
                    event_urn,
                )
                if not key:
                    return "skipped"
                row = await conn.fetchrow(
                    'SELECT "terminal_state" FROM "munition_track" '
                    'WHERE "munition_asset_id" = $1 FOR UPDATE',
                    key,
                )
                if row is None:
                    return "skipped"
                await self._heal_one(conn, key, now)
                old_state = row["terminal_state"]
                if old_state is not None and old_state != "silent":
                    return "replayed"
                late = old_state == "silent"
                await conn.execute(
                    'UPDATE "munition_track" SET "terminal_state" = $2, '
                    '"detonation_result" = $3, "terminated_at" = $4, '
                    '"late_terminal" = $5, "updated_at" = $6 '
                    'WHERE "munition_asset_id" = $1',
                    key, terminal_state, detonation_result, terminated_at,
                    late, now,
                )
                return "late" if late else "terminated"

    @staticmethod
    def _track_label_set_sql(target: str, src_label: str, src_key: str) -> str:
        """SET fragment giving a track the launch row's label by the copy
        rule, only if the track is still releasable (no key yet, or withheld
        for want of its launch row). Any other track keeps its label as is."""
        gate = track_release_gate_sql(f'{target}."label_key"')
        return (
            f'"label" = CASE WHEN {gate} THEN {src_label} '
            f'ELSE {target}."label" END, '
            f'"label_key" = CASE WHEN {gate} THEN '
            f'{label_copy_key_sql(src_label, src_key)} '
            f'ELSE {target}."label_key" END'
        )

    @staticmethod
    def build_munition_track_launcher_heal_sql(scoped: bool) -> str:
        """UPDATE, never DELETE: give launcher-less tracks the labels of the
        newest effector_launch row for the same munition, exactly as
        join_munition_track_launcher does. Only `"launcher_asset_id" IS NULL`
        rows are touched, so a joined track is never re-homed; terminal rows
        are included (a label is not a state transition). Scoped: $1 = one
        munition, $2 = now. Unscoped: $1 = now."""
        now = "$2" if scoped else "$1"
        label_set = PostgresPool._track_label_set_sql('t', 'l."label"', 'l."label_key"')
        only = ' AND "munition_asset_id" = $1' if scoped else ""
        only_t = ' AND t."munition_asset_id" = $1' if scoped else ""
        return (
            'UPDATE "munition_track" t SET '
            '"launcher_asset_id" = l."launcher_asset_id", '
            '"event_urn" = l."event_urn", '
            '"edge_id" = COALESCE(l."edge_id", t."edge_id"), '
            '"region_id" = COALESCE(l."region_id", t."region_id"), '
            '"originator_nation" = l."originator_nation", '
            '"releasable_to" = l."releasable_to", '
            f'{label_set}, '
            f'"updated_at" = {now} '
            'FROM (SELECT DISTINCT ON ("munition_asset_id") '
            '"munition_asset_id", "launcher_asset_id", "event_urn", '
            '"edge_id", "region_id", "originator_nation", "releasable_to", '
            '"label", "label_key" '
            'FROM "effector_launch" WHERE "munition_asset_id" IS NOT NULL'
            f'{only} '
            'ORDER BY "munition_asset_id", "launched_at" DESC) l '
            'WHERE t."munition_asset_id" = l."munition_asset_id" '
            f'AND t."launcher_asset_id" IS NULL{only_t}'
        )

    @staticmethod
    def build_inventory_release_sql() -> str:
        """UPDATE, never DELETE: give a held inventory row (no nation) the
        labels of the tier record once the record carries a nation. With label
        append on, only a row whose key is unset or one of the two held keys
        is released; a row refused for any other reason never is. updated_at
        is the envelope's time and is left alone. No parameters."""
        sets = ('"originator_nation" = l."originator_nation", '
                '"releasable_to" = COALESCE(l."releasable_to", \'{}\'::text[])')
        gate = ""
        if PROJECTOR_LABEL_APPEND:
            sets += (', "label" = l."label", "label_key" = '
                     + label_copy_key_sql('l."label"', 'l."label_key"'))
            gate = (' AND (i."label_key" IS NULL OR i."label_key" IN '
                    f"('{NO_LABEL_RECORD_KEY}', '{LABEL_RECORD_UNLABELLED_KEY}'))")
        return (
            f'UPDATE "inventory_items" i SET {sets} '
            'FROM "telemetry_latest_state" l '
            'WHERE i."asset_id" = l."asset_id" '
            'AND i."originator_nation" IS NULL '
            f"AND COALESCE(l.\"originator_nation\", '') <> ''{gate}"
        )

    async def release_held_inventory(self) -> int:
        """Release every held inventory row whose record can now label it
        (sweep pass). Returns rows touched."""
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.release_held_inventory before connect()")
        async with self._pool.acquire() as conn:
            result = await conn.execute(self.build_inventory_release_sql())
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    async def _heal_one(self, conn: Any, munition_asset_id: str, now: Any) -> bool:
        """Scoped heal inside the caller's transaction. True if a row changed."""
        result = await conn.execute(
            self.build_munition_track_launcher_heal_sql(True),
            munition_asset_id, now,
        )
        try:
            return int(result.split()[-1]) > 0
        except (ValueError, IndexError):  # pragma: no cover
            return False

    async def heal_munition_track_launchers(self, *, now: Any) -> int:
        """Heal every launcher-less track that has a launch row (sweep pass).
        Returns rows touched."""
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.heal_munition_track_launchers before connect()"
            )
        async with self._pool.acquire() as conn:
            result = await conn.execute(
                self.build_munition_track_launcher_heal_sql(False), now)
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    @staticmethod
    def build_munition_track_silence_sweep_sql() -> str:
        """UPDATE, never DELETE. $1 = this reader's own now, $2 = the silence
        window in seconds. Reads only last_heard_at (this tier's arrival
        clock) and only in-flight rows; never touches effector_launch."""
        return (
            'UPDATE "munition_track" SET '
            '"terminal_state" = \'silent\', "terminated_at" = $1, '
            '"updated_at" = $1 '
            'WHERE "terminal_state" IS NULL '
            'AND "last_heard_at" < $1::timestamptz - ($2 || \' seconds\')::interval'
        )

    async def sweep_munition_track_silence(self, *, silence_s: float, now: Any) -> int:
        """Mark in-flight tracks quiet past `silence_s` as 'silent'. Returns
        rows touched."""
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.sweep_munition_track_silence before connect()"
            )
        sql = self.build_munition_track_silence_sweep_sql()
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, now, str(silence_s))
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0

    async def replace_effector_declared_load(
        self, rows: list[tuple[str, str, str, int]]
    ) -> None:
        """Replace `effector_declared_load`'s entire contents in one
        transaction (startup-only; see handlers/effector_declared_load.py).
        Empty `rows` empties the table, so every `remaining` in
        `effector_launcher_counts` then reads NULL rather than 0."""
        if self._pool is None:
            raise RuntimeError(
                "PostgresPool.replace_effector_declared_load before connect()"
            )
        async with self._pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute('DELETE FROM "effector_declared_load"')
                if rows:
                    await conn.executemany(
                        'INSERT INTO "effector_declared_load" '
                        '("load_key", "key_kind", "munition_type", "declared") '
                        "VALUES ($1, $2, $3, $4)",
                        rows,
                    )

    # -- asset_element_state (change-only element rows) ----------------------

    @staticmethod
    def build_element_state_upsert_sql() -> str:
        """Upsert of one element row; executemany'd as one batch. Pure.
        Row tuples follow ELEMENT_STATE_COLUMNS."""
        cols = ", ".join(f'"{c}"' for c in ELEMENT_STATE_COLUMNS)
        ph = ", ".join(
            f"${i + 1}::jsonb" if c in ("provenance", "label") else f"${i + 1}"
            for i, c in enumerate(ELEMENT_STATE_COLUMNS))
        sets = ", ".join(
            f'"{c}" = EXCLUDED."{c}"' for c in ELEMENT_STATE_COLUMNS
            if c not in ("asset_id", "element_path"))
        return (f'INSERT INTO "asset_element_state" ({cols}) VALUES ({ph}) '
                f'ON CONFLICT ("asset_id", "element_path") DO UPDATE SET {sets}')

    async def fetch_element_state(self, asset_id: str) -> list[dict[str, Any]]:
        """All asset_element_state rows for one asset (restart reload)."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.fetch_element_state before connect()")
        async with self._pool.acquire() as conn:
            recs = await conn.fetch(
                'SELECT * FROM "asset_element_state" WHERE "asset_id" = $1', asset_id)
        return [dict(r) for r in recs]

    async def fetch_asset_labels(self, asset_id: str) -> dict[str, Any] | None:
        """The asset's labels from its label record (telemetry_latest_state).
        None when the asset has no record; {} when the record is unlabelled."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.fetch_asset_labels before connect()")
        async with self._pool.acquire() as conn:
            rec = await conn.fetchrow(
                'SELECT originator_nation, releasable_to, "label", '
                + label_copy_key_sql('"label"', '"label_key"') + ' AS label_key '
                'FROM "telemetry_latest_state" WHERE "asset_id" = $1', asset_id)
        if rec is None:
            return None
        from handlers.base import releasability_from  # handlers import this module
        rec = dict(rec)
        labels = releasability_from(
            {"originator_nation": rec["originator_nation"],
             "releasable_to": rec["releasable_to"]})
        if labels:
            body = rec["label"]
            labels["label"] = json.loads(body) if isinstance(body, str) else body
            labels["label_key"] = rec["label_key"]
        return labels

    @staticmethod
    def build_element_restamp_sql() -> str:
        """Relabel one asset's element rows; labels are not diff fields, so
        updated_at and every other column stay as written. Pure."""
        return ('UPDATE "asset_element_state" SET "originator_nation" = $2, '
                '"releasable_to" = $3, "label" = $4::jsonb, "label_key" = $5 '
                'WHERE "asset_id" = $1 AND '
                '("originator_nation", "releasable_to", "label", "label_key") '
                'IS DISTINCT FROM ($2, $3, $4::jsonb, $5)')

    async def write_element_state(self, asset_write: Write | None,
                                  rows: list[dict[str, Any]], *,
                                  restamp_labels: dict[str, Any] | None = None) -> None:
        """The per-asset row and the element rows in ONE transaction. With
        restamp_labels, the asset's existing element rows are relabelled first
        in the same transaction."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.write_element_state before connect()")
        sql = self.build_element_state_upsert_sql()
        batch = [tuple(json.dumps(r.get(c)) if c == "provenance"
                       else _jsonb_or_null(r.get(c)) if c == "label" else r.get(c)
                       for c in ELEMENT_STATE_COLUMNS) for r in rows]
        restamp_asset_id = None
        if restamp_labels is not None:
            restamp_asset_id = (asset_write.row if asset_write is not None else rows[0])["asset_id"]
        try:
            async with self._pool.acquire() as conn:
                async with conn.transaction():
                    if restamp_labels is not None:
                        await conn.execute(
                            self.build_element_restamp_sql(),
                            restamp_asset_id,
                            restamp_labels["originator_nation"],
                            restamp_labels["releasable_to"],
                            _jsonb_or_null(restamp_labels.get("label")),
                            restamp_labels.get("label_key"))
                    if asset_write is not None:
                        await conn.execute(self.build_sql(asset_write),
                                           *self._bind_values(asset_write))
                    if batch:
                        await conn.executemany(sql, batch)
        except asyncpg.PostgresError as exc:
            raise PostgresWriteError(
                f"non-retryable write to asset_element_state: {exc}") from exc

    @staticmethod
    def build_prune_sql(table: str, time_column: str, *,
                         asset_id_keyed: bool) -> str:
        """Return the parameterised prune DELETE for `table`. Pure — unit
        testable without a live Postgres, same as `build_sql`.

        $1 = the TTL, in hours (bound as text and cast, same as before this
        ADR — `prune_older_than` passes `str(hours)`).

        ADR-0044 §1 rule 3: age alone is no longer a sufficient predicate for
        any table that carries a per-asset operational_status, because "only
        a terminal status is eligible for retention" — a quiet-but-still-
        operational asset must never be pruned merely for being old
        (rule 3's "withdrawal cannot be inferred from silence", extended from
        reporting_status to age). `asset_id_keyed=False` is the escape hatch
        for the tables this doesn't apply to (see NON_ASSET_ID_KEYED comment
        at the call site in main.py) and reproduces the pre-ADR age-only SQL
        byte-for-byte, so nothing changes for them.

        `table == LIFECYCLE_TABLE` (telemetry_latest_state itself) checks its
        OWN operational_status column. Every other asset_id-keyed table has
        no such column of its own — it was never part of what this ADR two-
        columned — so it EXISTS-joins telemetry_latest_state on asset_id
        instead. Both branches read reporting_status nowhere: reporting_status
        must never be a prune input (ADR §2 — it answers a different question
        than "is this asset gone").
        """
        parent = PARENT_OWNED_PRUNE.get(table)
        if parent is not None:
            # Rows owned by another table's row: removed only when the owner
            # has no row for the asset. Never by this table's own updated_at
            # (change-only rows stay quiet by design). No parameters.
            # RETURNING the distinct asset ids lets the caller evict any
            # in-memory last-written state held for those assets.
            return (
                f'WITH d AS (DELETE FROM "{table}" AS s WHERE NOT EXISTS ('
                f'SELECT 1 FROM "{parent}" AS p '
                f'WHERE p."asset_id" = s."asset_id") RETURNING s."asset_id") '
                f'SELECT DISTINCT "asset_id" FROM d'
            )
        age_predicate = (
            f'"{time_column}" < now() - ($1 || \' hours\')::interval'
        )
        if not asset_id_keyed:
            return f'DELETE FROM "{table}" WHERE {age_predicate}'

        terminal_list = ", ".join(f"'{s}'" for s in TERMINAL_OPERATIONAL_STATUSES)
        if table == LIFECYCLE_TABLE:
            return (
                f'DELETE FROM "{table}" WHERE {age_predicate} '
                f'AND "operational_status" IN ({terminal_list})'
            )
        return (
            f'DELETE FROM "{table}" AS t WHERE t.{age_predicate} '
            f'AND EXISTS (SELECT 1 FROM "{LIFECYCLE_TABLE}" AS lc '
            f'WHERE lc."asset_id" = t."asset_id" '
            f'AND lc."operational_status" IN ({terminal_list}))'
        )

    async def prune_owned(self, table: str) -> list[str]:
        """Prune a PARENT_OWNED_PRUNE table; returns the distinct asset ids
        whose rows were deleted."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.prune_owned before connect()")
        sql = self.build_prune_sql(table, "", asset_id_keyed=True)
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(sql)
        return [r["asset_id"] for r in rows]

    async def prune_older_than(self, table: str, time_column: str,
                               hours: float, *,
                               asset_id_keyed: bool = False) -> int:
        """Delete rows eligible for retention per `build_prune_sql`. Returns
        rows deleted."""
        if self._pool is None:
            raise RuntimeError("PostgresPool.prune_older_than before connect()")
        sql = self.build_prune_sql(table, time_column,
                                    asset_id_keyed=asset_id_keyed)
        args = (str(hours),) if "$1" in sql else ()
        async with self._pool.acquire() as conn:
            result = await conn.execute(sql, *args)
        # asyncpg returns e.g. "DELETE 12"
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):  # pragma: no cover
            return 0


class StoredHashOutcome(str):
    """A "conflict" outcome that also carries the stored row's body hash, for
    the handler's log line. Compares equal to the plain string."""

    def __new__(cls, value: str, stored_sha256: str):
        obj = super().__new__(cls, value)
        obj.stored_sha256 = stored_sha256
        return obj


class PostgresWriteError(Exception):
    """A non-retryable Postgres write error — caller logs-and-skips."""
