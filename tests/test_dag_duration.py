from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from sqlalchemy import create_engine  # type: ignore
from sqlalchemy.orm import sessionmaker  # type: ignore

from airflow.models import DagModel, DagRun
from airflow.utils.state import DagRunState

from airflow_exporter import prometheus_exporter as pe


def _make_mock_session(driver: str, rows: list[SimpleNamespace]) -> MagicMock:
    session = MagicMock()
    session.bind.driver = driver
    query = session.query.return_value
    query.group_by.return_value.filter.return_value.join.return_value.all.return_value = rows
    return session


def test_get_dag_duration_info_postgres_preserves_days_and_subseconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        SimpleNamespace(
            dag_id="long_running_dag",
            duration=timedelta(days=1, hours=1, seconds=5, microseconds=500_000),
        ),
        SimpleNamespace(
            dag_id="short_running_dag",
            duration=timedelta(minutes=5, microseconds=250_000),
        ),
        SimpleNamespace(dag_id="null_duration_dag", duration=None),
    ]
    monkeypatch.setattr(pe, "Session", _make_mock_session("psycopg2", rows))

    result = pe.get_dag_duration_info()

    assert result == [
        pe.DagDurationInfo(dag_id="long_running_dag", duration=90005.5),
        pe.DagDurationInfo(dag_id="short_running_dag", duration=300.25),
    ]


@pytest.mark.parametrize("driver", ["mysqldb", "mysqlconnector"])
def test_get_dag_duration_info_mysql_passthrough(
    monkeypatch: pytest.MonkeyPatch, driver: str
) -> None:
    rows = [SimpleNamespace(dag_id="mysql_dag", duration=90000)]
    monkeypatch.setattr(pe, "Session", _make_mock_session(driver, rows))

    result = pe.get_dag_duration_info()

    assert result == [pe.DagDurationInfo(dag_id="mysql_dag", duration=90000)]


def test_get_dag_duration_info_sqlite_computes_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    engine = create_engine("sqlite:///:memory:")
    DagModel.__table__.create(engine)
    DagRun.__table__.create(engine)
    session = sessionmaker(bind=engine)()

    try:
        now = datetime.now(timezone.utc)
        start_25h_ago = now - timedelta(hours=25)

        session.add(DagModel(dag_id="sqlite_dag", is_stale=False, bundle_name="dags-folder"))
        dag_run = DagRun(
            dag_id="sqlite_dag",
            run_id="manual__1",
            state=DagRunState.RUNNING,
            start_date=start_25h_ago,
            run_type="manual",
        )
        dag_run.log_template_id = 1
        session.add(dag_run)
        session.commit()

        monkeypatch.setattr(pe, "Session", session)

        result = pe.get_dag_duration_info()

        assert len(result) == 1
        assert result[0].dag_id == "sqlite_dag"
        assert 90000.0 - 10.0 <= result[0].duration <= 90000.0 + 10.0
    finally:
        session.close()
        engine.dispose()
