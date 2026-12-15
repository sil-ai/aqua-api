"""The timing log line on bulk pushes (assessment_routes/v3/push_timing.py, #1045)."""

import asyncio
import json
import logging
import time

import fastapi
import pytest
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.requests import Request

from assessment_routes.v3 import push_timing, results_push_routes
from database.models import Assessment, BibleRevision, EflomalAssessment

prefix = "v3"

DELAY = 0.3

PHASE_FIELDS = [f"{phase}_s" for phase in push_timing._PHASES]
SCORE_ENDPOINTS = {
    "results": "push_results",
    "alignment-scores": "push_alignment_scores",
    "alignment-threshold-scores": "push_alignment_threshold_scores",
}


@pytest.fixture(scope="module")
def assessment_id(test_db_session, test_revision_id, test_revision_id_2):
    def version_of(revision_id):
        return test_db_session.get(BibleRevision, revision_id).bible_version_id

    assessment = Assessment(
        revision_id=test_revision_id,
        reference_id=test_revision_id_2,
        type="word-alignment",
        status="running",
    )
    test_db_session.add(assessment)
    test_db_session.commit()
    test_db_session.add(
        EflomalAssessment(
            assessment_id=assessment.id,
            source_version_id=version_of(test_revision_id_2),
            target_version_id=version_of(test_revision_id),
        )
    )
    test_db_session.commit()
    return assessment.id


@pytest.fixture
def timing_records():
    """Records sent to the push timing logger, which does not propagate to caplog."""
    records = []

    class _Collect(logging.Handler):
        def emit(self, record):
            records.append(record)

    handler = _Collect()
    push_timing.logger.addHandler(handler)
    yield records
    push_timing.logger.removeHandler(handler)


def _score_rows(n):
    return [
        {
            "vref": "GEN 1:1",
            "score": 0.5,
            "source": "privatesource",
            "target": "privatetarget",
        }
    ] * n


def _post(client, token, assessment_id, path, body):
    return client.post(
        f"{prefix}/assessment/{assessment_id}/{path}",
        json=body,
        headers={"Authorization": f"Bearer {token}"},
    )


def _assert_timings(record, endpoint, assessment_id, row_count):
    assert record.getMessage().startswith(f"{endpoint} completed in ")
    assert record.endpoint == endpoint
    assert record.assessment_id == assessment_id
    assert record.row_count == row_count
    phases = {field: getattr(record, field) for field in PHASE_FIELDS}
    assert all(seconds >= 0 for seconds in phases.values())
    # Each phase is rounded to 1 ms, so allow that much per phase.
    assert sum(phases.values()) == pytest.approx(
        record.duration_s, abs=0.001 * len(phases)
    )
    # NullPool in tests: every request really opens a connection.
    assert record.db_connect_s > 0
    assert record.auth_s > 0
    assert record.insert_s > 0


@pytest.mark.parametrize("path, endpoint", SCORE_ENDPOINTS.items())
def test_score_push_logs_one_timing_line(
    client, regular_token1, assessment_id, timing_records, path, endpoint
):
    response = _post(client, regular_token1, assessment_id, path, _score_rows(50))
    assert response.status_code == 200
    assert response.json() == {"ids": []}

    (record,) = timing_records
    _assert_timings(record, endpoint, assessment_id, 50)

    logged = json.dumps(record.__dict__, default=str)
    for secret in ("privatesource", "privatetarget", regular_token1):
        assert secret not in logged


@pytest.mark.parametrize(
    "path, endpoint, body",
    [
        (
            "eflomal-dictionary",
            "push_eflomal_dictionary",
            [{"source_word": "a", "target_word": "b", "count": 1, "probability": 0.5}],
        ),
        (
            "eflomal-target-word-counts",
            "push_eflomal_target_word_counts",
            [{"word": "b", "count": 1}],
        ),
        (
            "eflomal-priors",
            "push_eflomal_priors",
            [{"source_bpe": "a", "target_bpe": "b", "alpha": 0.5}],
        ),
    ],
)
def test_eflomal_push_logs_one_timing_line(
    client, regular_token1, assessment_id, timing_records, path, endpoint, body
):
    response = _post(client, regular_token1, assessment_id, path, body)
    assert response.status_code == 200
    assert len(response.json()["ids"]) == 1

    (record,) = timing_records
    _assert_timings(record, endpoint, assessment_id, 1)


def _delay(monkeypatch, owner, name, is_async=True):
    """Make ``owner.name`` take DELAY seconds longer."""
    original = getattr(owner, name)

    async def slow_async(*args, **kwargs):
        result = await original(*args, **kwargs)
        await asyncio.sleep(DELAY)
        return result

    def slow(*args, **kwargs):
        result = original(*args, **kwargs)
        time.sleep(DELAY)
        return result

    monkeypatch.setattr(owner, name, slow_async if is_async else slow)


@pytest.mark.parametrize(
    "phase, owner, name, is_async",
    [
        ("body_read", Request, "body", True),
        ("json_parse", Request, "json", True),
        # The class, not our engine: test_db_engine reloads the module and replaces it.
        ("db_connect", PGDialect_asyncpg, "connect", False),
        ("auth", results_push_routes, "is_user_authorized_for_assessment", True),
        ("validation", fastapi.dependencies.utils, "request_body_to_args", True),
        ("row_build", results_push_routes, "_parse_vref", False),
        ("insert", results_push_routes, "insert", False),
        ("commit", AsyncSession, "commit", True),
        ("response", fastapi.routing, "serialize_response", True),
    ],
)
def test_a_delay_is_charged_to_the_right_phase(
    client,
    regular_token1,
    assessment_id,
    timing_records,
    monkeypatch,
    phase,
    owner,
    name,
    is_async,
):
    _delay(monkeypatch, owner, name, is_async)
    response = _post(client, regular_token1, assessment_id, "results", _score_rows(1))
    assert response.status_code == 200

    (record,) = timing_records
    phases = {field: getattr(record, field) for field in PHASE_FIELDS}
    assert phases[f"{phase}_s"] >= DELAY
    assert max(phases, key=phases.get) == f"{phase}_s"
    assert record.duration_s >= DELAY


def test_rejected_empty_and_delete_requests_log_nothing(
    client, regular_token1, regular_token2, assessment_id, timing_records
):
    bad_vref = [{"vref": "INVALID", "score": 0.5}]
    assert (
        _post(client, regular_token1, assessment_id, "results", bad_vref).status_code
        == 400
    )
    assert (
        _post(client, regular_token1, assessment_id, "results", [{}]).status_code == 422
    )
    assert (
        _post(
            client, regular_token2, assessment_id, "results", _score_rows(1)
        ).status_code
        == 403
    )
    assert (
        _post(client, "bad-token", assessment_id, "results", _score_rows(1)).status_code
        == 401
    )
    assert _post(client, regular_token1, assessment_id, "results", []).json() == {
        "ids": []
    }
    deleted = client.request(
        "DELETE",
        f"{prefix}/assessment/{assessment_id}/results",
        json={"ids": [999999999]},
        headers={"Authorization": f"Bearer {regular_token1}"},
    )
    assert deleted.status_code == 200
    assert timing_records == []
