"""What the score pushes store and how they fail, pinned down for the COPY insert (#1045).

COPY skips the conversions, Python-side defaults and error wrapping that an SQLAlchemy
``insert()`` applies, so each of those has a test here. They describe the behaviour the
endpoints had with ``INSERT ... VALUES``.
"""

import asyncio
import json
import threading
import time
from decimal import Decimal

import pytest
from sqlalchemy import text

from assessment_routes.v3.results_push_routes import _copy_insert
from database import dependencies
from database.models import AlignmentTopSourceScores, Assessment

prefix = "v3"

TABLES = {
    "results": "assessment_result",
    "alignment-scores": "alignment_top_source_scores",
    "alignment-threshold-scores": "alignment_threshold_scores",
}
LABELS = {
    "results": "results",
    "alignment-scores": "alignment scores",
    "alignment-threshold-scores": "alignment threshold scores",
}


@pytest.fixture
def assessment_id(test_db_session, test_revision_id, test_revision_id_2):
    assessment = Assessment(
        revision_id=test_revision_id,
        reference_id=test_revision_id_2,
        type="word-alignment",
        status="running",
    )
    test_db_session.add(assessment)
    test_db_session.commit()
    return assessment.id


def _push(client, token, assessment_id, path, body):
    # json.dumps rather than json=, which refuses Infinity and lone surrogates.
    return client.post(
        f"{prefix}/assessment/{assessment_id}/{path}",
        content=json.dumps(body),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
    )


def _stored(db, path, assessment_id):
    """Every column as Postgres renders it, so NULL, JSON null and digits all show."""
    db.rollback()
    rows = db.execute(
        text(
            "SELECT vref, score::text AS score, flag, hide, source, target::text AS target,"
            " note, book, chapter, verse"
            f" FROM {TABLES[path]} WHERE assessment_id = :id ORDER BY id"
        ),
        {"id": assessment_id},
    )
    return [dict(row._mapping) for row in rows]


@pytest.mark.parametrize("path", TABLES)
def test_every_column_is_stored(
    client, regular_token1, test_db_session, assessment_id, path
):
    body = [
        {
            "vref": "GEN 1:2",
            "score": 0.1,
            "flag": True,
            "source": 'tab\tnewline\n backslash\\ "quote" \\N',
            "target": "nsɨ.”",
            "note": "a note",
        },
        {"vref": "GEN 1:1", "score": 1},
        {"vref": "GEN 1:3", "score": 1e-12, "source": "", "target": ""},
    ]
    assert _push(client, regular_token1, assessment_id, path, body).json() == {
        "ids": []
    }

    full, minimal, empty = _stored(test_db_session, path, assessment_id)
    is_json = path == "results"
    assert full == {
        "vref": "GEN 1:2",
        "score": str(Decimal(0.1)),  # the float's exact value, not "0.1"
        "flag": True,
        "hide": False,
        "source": 'tab\tnewline\n backslash\\ "quote" \\N',
        "target": '"nsɨ.”"' if is_json else "nsɨ.”",
        "note": "a note",
        "book": "GEN",
        "chapter": 1,
        "verse": 2,
    }
    assert minimal == {
        "vref": "GEN 1:1",
        "score": "1",
        "flag": False,
        "hide": False,
        "source": None,
        "target": "null" if is_json else None,
        "note": None,
        "book": "GEN",
        "chapter": 1,
        "verse": 1,
    }
    assert float(empty["score"]) == 1e-12
    assert empty["source"] == ""
    assert empty["target"] == ('""' if is_json else "")


def test_results_target_keeps_its_json_structure(
    client, regular_token1, test_db_session, assessment_id
):
    target = {"words": ["a", {"b": None}], "n": 1.5}
    body = [{"vref": "GEN 1:1", "score": 0.5, "target": target}]
    assert (
        _push(client, regular_token1, assessment_id, "results", body).status_code == 200
    )
    stored = test_db_session.execute(
        text("SELECT target FROM assessment_result WHERE assessment_id = :id"),
        {"id": assessment_id},
    ).scalar_one()
    assert stored == target


@pytest.mark.parametrize("path", TABLES)
def test_constraint_violation_is_a_400_and_stores_nothing(
    client, regular_token1, test_db_session, assessment_id, path
):
    # The vref is well formed but is not in verse_reference, so the foreign key fails.
    body = [{"vref": "GEN 1:1", "score": 0.5}, {"vref": "GEN 999:999", "score": 0.5}]
    response = _push(client, regular_token1, assessment_id, path, body)
    assert response.status_code == 400
    assert response.json()["detail"] == (
        f"Duplicate or constraint violation inserting 2 {LABELS[path]} "
        f"for assessment {assessment_id}"
    )
    assert _stored(test_db_session, path, assessment_id) == []


@pytest.mark.parametrize("path", TABLES)
@pytest.mark.parametrize(
    "bad",
    [
        {"vref": "GEN 1:99999999999"},  # does not fit an integer column
        {"source": "nul\x00byte"},  # Postgres text cannot hold NUL
        {"source": "\ud800"},  # a lone surrogate has no UTF-8 encoding
        {"score": float("inf")},
    ],
    ids=["integer-overflow", "nul-byte", "lone-surrogate", "infinite-score"],
)
def test_unstorable_value_is_a_database_error_and_stores_nothing(
    client, regular_token1, test_db_session, assessment_id, path, bad
):
    good = {"vref": "GEN 1:1", "score": 0.5}
    response = _push(
        client, regular_token1, assessment_id, path, [good, {**good, **bad}]
    )
    assert response.status_code == 500
    assert response.json()["detail"] == (
        f"Database error inserting 2 {LABELS[path]} for assessment {assessment_id}"
    )
    assert _stored(test_db_session, path, assessment_id) == []


@pytest.mark.parametrize("path", TABLES)
def test_largest_allowed_push(
    client, regular_token1, test_db_session, assessment_id, path
):
    body = [{"vref": "GEN 1:1", "score": i} for i in range(5000)]
    assert _push(client, regular_token1, assessment_id, path, body).status_code == 200
    stored = _stored(test_db_session, path, assessment_id)
    assert [int(row["score"]) for row in stored] == list(range(5000))


@pytest.mark.parametrize("path", TABLES)
def test_connection_lost_during_the_insert(
    client, regular_token1, test_db_session, assessment_id, path
):
    """The push fails with the usual 500, and the next one works."""
    body = [{"vref": "GEN 1:1", "score": 0.5}]
    blocked = text(
        "SELECT pid FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    killed = []

    with test_db_session.get_bind().connect() as locker, locker.begin():
        # Hold the insert up long enough to kill its connection.
        locker.execute(text(f"LOCK TABLE {TABLES[path]} IN EXCLUSIVE MODE"))

        def kill_blocked_insert():
            with test_db_session.get_bind().connect() as conn:
                # pg_stat_activity does not change within a transaction.
                conn = conn.execution_options(isolation_level="AUTOCOMMIT")
                deadline = time.monotonic() + 20
                while not killed and time.monotonic() < deadline:
                    killed.extend(conn.execute(blocked).scalars())
                    time.sleep(0.05)
                for pid in killed:
                    conn.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})

        killer = threading.Thread(target=kill_blocked_insert)
        killer.start()
        response = _push(client, regular_token1, assessment_id, path, body)
        killer.join()

    assert len(killed) == 1
    assert response.status_code == 500
    assert response.json()["detail"] == (
        f"Database error inserting 1 {LABELS[path]} for assessment {assessment_id}"
    )
    assert _stored(test_db_session, path, assessment_id) == []
    assert _push(client, regular_token1, assessment_id, path, body).status_code == 200


def test_copy_belongs_to_the_session_transaction(test_db_session, assessment_id):
    """Even as the session's first statement, it is undone by a rollback."""
    row = {"assessment_id": assessment_id, "vref": "GEN 1:1", "score": 0.5}

    async def copy_then(finish):
        async with dependencies.AsyncSessionLocal() as db:
            await _copy_insert(db, AlignmentTopSourceScores, [row])
            await getattr(db, finish)()

    asyncio.run(copy_then("rollback"))
    assert _stored(test_db_session, "alignment-scores", assessment_id) == []
    asyncio.run(copy_then("commit"))
    assert len(_stored(test_db_session, "alignment-scores", assessment_id)) == 1
