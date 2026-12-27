import inspect
from collections.abc import Generator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any

import pytest
from airflow import settings
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker

from airflow_exporter import prometheus_exporter as pe


def _make_tracked_engine() -> tuple[Any, dict[str, int]]:
    engine = create_engine("sqlite:///:memory:")
    counts = {"begin": 0, "commit": 0, "rollback": 0, "checkout": 0, "checkin": 0}
    for ev in list(counts):
        event.listens_for(engine, ev)(
            lambda *_args, _ev=ev: counts.__setitem__(_ev, counts[_ev] + 1)
        )
    return engine, counts


def test_collect_uses_non_scoped_session_and_closes_before_yielding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, counts = _make_tracked_engine()
    factory = sessionmaker(
        bind=engine, autocommit=False, autoflush=False, expire_on_commit=False
    )
    monkeypatch.setattr(settings, "NonScopedSession", factory)
    assert settings.Session is not None
    settings.Session.remove()

    seen_sessions: list[Session] = []

    def fake_query(session: Session, result: Any) -> Any:
        seen_sessions.append(session)
        session.execute(text("SELECT 1")).scalar()
        return result

    monkeypatch.setattr(pe, "get_all_dag_labels", lambda s: fake_query(s, {}))
    monkeypatch.setattr(pe, "get_dag_status_info", lambda s: fake_query(s, []))
    monkeypatch.setattr(pe, "get_last_dagrun_info", lambda s: fake_query(s, []))
    monkeypatch.setattr(pe, "get_dag_duration_info", lambda s: fake_query(s, []))
    monkeypatch.setattr(pe, "get_task_status_info", lambda s: fake_query(s, []))

    try:
        gen = pe.MetricsCollector().collect()
        first_metric = next(gen)

        assert first_metric.name == "airflow_dag_status"
        assert len(seen_sessions) == 5
        assert len({id(s) for s in seen_sessions}) == 1
        assert counts["begin"] == 1
        assert counts["checkout"] == 1
        assert counts["checkin"] == 1
        assert not seen_sessions[0].in_transaction()
        assert not settings.Session.registry.has()

        gen.close()
    finally:
        engine.dispose()


def test_collect_rolls_back_and_closes_session_on_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine, counts = _make_tracked_engine()
    factory = sessionmaker(
        bind=engine, autocommit=False, autoflush=False, expire_on_commit=False
    )
    monkeypatch.setattr(settings, "NonScopedSession", factory)

    def failing_query(session: Session) -> list[pe.DagStatusInfo]:
        session.execute(text("SELECT 1")).scalar()
        raise RuntimeError("boom")

    monkeypatch.setattr(pe, "get_all_dag_labels", lambda _s: {})
    monkeypatch.setattr(pe, "get_dag_status_info", failing_query)

    try:
        with pytest.raises(RuntimeError, match="boom"):
            list(pe.MetricsCollector().collect())

        assert counts["begin"] == 1
        assert counts["rollback"] == 1
        assert counts["commit"] == 0
        assert counts["checkout"] == 1
        assert counts["checkin"] == 1
    finally:
        engine.dispose()


def test_metrics_endpoint_is_sync_and_closes_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert not inspect.iscoroutinefunction(pe.metrics)

    engine, counts = _make_tracked_engine()
    factory = sessionmaker(
        bind=engine, autocommit=False, autoflush=False, expire_on_commit=False
    )
    monkeypatch.setattr(settings, "NonScopedSession", factory)

    def stub_query(session: Session, result: Any) -> Any:
        session.execute(text("SELECT 1")).scalar()
        return result

    monkeypatch.setattr(pe, "get_all_dag_labels", lambda s: stub_query(s, {}))
    monkeypatch.setattr(pe, "get_dag_status_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_last_dagrun_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_dag_duration_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_task_status_info", lambda s: stub_query(s, []))

    try:
        response = pe.metrics()
        assert response.status_code == 200
        assert counts["checkout"] == 1
        assert counts["checkin"] == 1
        assert counts["commit"] == 1
    finally:
        engine.dispose()


def test_concurrent_metrics_scrapes_close_all_sessions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine(
        "sqlite:///:memory:", connect_args={"check_same_thread": False}
    )
    counts = {"checkout": 0, "checkin": 0, "commit": 0}
    for ev in list(counts):
        event.listens_for(engine, ev)(
            lambda *_args, _ev=ev: counts.__setitem__(_ev, counts[_ev] + 1)
        )

    factory = sessionmaker(
        bind=engine, autocommit=False, autoflush=False, expire_on_commit=False
    )
    monkeypatch.setattr(settings, "NonScopedSession", factory)

    def stub_query(session: Session, result: Any) -> Any:
        session.execute(text("SELECT 1")).scalar()
        return result

    monkeypatch.setattr(pe, "get_all_dag_labels", lambda s: stub_query(s, {}))
    monkeypatch.setattr(pe, "get_dag_status_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_last_dagrun_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_dag_duration_info", lambda s: stub_query(s, []))
    monkeypatch.setattr(pe, "get_task_status_info", lambda s: stub_query(s, []))

    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(lambda _: pe.metrics(), range(8)))

        assert all(r.status_code == 200 for r in responses)
        assert counts["checkout"] == 8
        assert counts["checkin"] == 8
        assert counts["commit"] == 8
    finally:
        engine.dispose()


def test_collect_passes_scoped_false_to_create_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[bool] = []

    @contextmanager
    def fake_create_session(scoped: bool = True) -> Generator[Any, None, None]:
        calls.append(scoped)
        yield object()

    monkeypatch.setattr(pe, "create_session", fake_create_session)
    monkeypatch.setattr(pe, "get_all_dag_labels", lambda _s: {})
    monkeypatch.setattr(pe, "get_dag_status_info", lambda _s: [])
    monkeypatch.setattr(pe, "get_last_dagrun_info", lambda _s: [])
    monkeypatch.setattr(pe, "get_dag_duration_info", lambda _s: [])
    monkeypatch.setattr(pe, "get_task_status_info", lambda _s: [])

    metrics = list(pe.MetricsCollector().collect())

    assert len(metrics) == 4
    assert calls == [False]
