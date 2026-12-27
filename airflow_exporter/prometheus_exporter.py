import itertools
import json
import logging
import threading
import zlib
from collections.abc import Generator
from dataclasses import dataclass
from typing import Any

from airflow.models import DagModel, DagRun, TaskInstance
from airflow.models.serialized_dag import SerializedDagModel
from airflow.plugins_manager import AirflowPlugin
from airflow.serialization.serialized_objects import BaseSerialization
from airflow.utils.session import create_session
from airflow.utils.state import State

# Support for airflow 3.X using a local fastapi app
from fastapi import APIRouter, FastAPI
from fastapi.responses import Response

# Importing base classes that we need to derive
from prometheus_client import REGISTRY, generate_latest
from prometheus_client.core import GaugeMetricFamily, Metric
from prometheus_client.registry import Collector
from prometheus_client.samples import Sample
from sqlalchemy import func, text
from sqlalchemy.orm import Session

log = logging.getLogger(__name__)


@dataclass
class DagStatusInfo:
    dag_id: str
    status: str
    cnt: int
    paused: str
    owner: str


def get_dag_status_info(session: Session) -> list[DagStatusInfo]:
    """get dag info
    :return dag_info
    """
    dag_status_query = (
        session.query(
            DagRun.dag_id, DagRun.state, func.count(DagRun.state).label("cnt")
        )
        .group_by(DagRun.dag_id, DagRun.state)
        .subquery()
    )

    sql_res = (
        session.query(
            dag_status_query.c.dag_id,
            dag_status_query.c.state,
            dag_status_query.c.cnt,
            DagModel.is_paused,
            DagModel.owners,
        )
        .join(DagModel, DagModel.dag_id == dag_status_query.c.dag_id)
        .filter(~DagModel.is_stale)
        .all()
    )

    res = [
        DagStatusInfo(
            dag_id=i.dag_id,
            status=i.state,
            cnt=i.cnt,
            paused=str(i.is_paused).lower(),
            owner=i.owners,
        )
        for i in sql_res
    ]

    return res


def get_last_dagrun_info(session: Session) -> list[DagStatusInfo]:
    """get last_dagrun info
    :return last_dagrun_info
    """
    last_dagrun_query = (
        session.query(
            DagRun.dag_id,
            DagRun.state,
            func.row_number()
            .over(
                partition_by=DagRun.dag_id,
                order_by=DagRun.updated_at.desc().nullslast(),
            )
            .label("row_number"),
        )
        .subquery()
    )

    sql_res = (
        session.query(
            last_dagrun_query.c.dag_id,
            last_dagrun_query.c.state,
            last_dagrun_query.c.row_number,
            DagModel.is_paused,
            DagModel.owners,
        )
        .filter(last_dagrun_query.c.row_number == 1, ~DagModel.is_stale)
        .join(DagModel, DagModel.dag_id == last_dagrun_query.c.dag_id)
        .all()
    )

    res = [
        DagStatusInfo(
            dag_id=i.dag_id,
            status=i.state,
            cnt=1,
            paused="true" if i.is_paused else "false",
            owner=i.owners,
        )
        for i in sql_res
    ]

    return res


@dataclass
class TaskStatusInfo:
    dag_id: str
    task_id: str
    status: str
    cnt: int
    owner: str


def get_task_status_info(session: Session) -> list[TaskStatusInfo]:
    """get task info
    :return task_info
    """
    task_status_query = (
        session.query(
            TaskInstance.dag_id,
            TaskInstance.task_id,
            TaskInstance.state,
            func.count(TaskInstance.dag_id).label("cnt"),
        )
        .group_by(TaskInstance.dag_id, TaskInstance.task_id, TaskInstance.state)
        .subquery()
    )

    sql_res = (
        session.query(
            task_status_query.c.dag_id,
            task_status_query.c.task_id,
            task_status_query.c.state,
            task_status_query.c.cnt,
            DagModel.owners,
        )
        .join(DagModel, DagModel.dag_id == task_status_query.c.dag_id)
        .filter(~DagModel.is_stale)
        .order_by(task_status_query.c.dag_id)
        .all()
    )

    res = [
        TaskStatusInfo(
            dag_id=i.dag_id,
            task_id=i.task_id,
            status=i.state or "none",
            cnt=i.cnt,
            owner=i.owners,
        )
        for i in sql_res
    ]

    return res


@dataclass
class DagDurationInfo:
    dag_id: str
    duration: float


def get_dag_duration_info(session: Session) -> list[DagDurationInfo]:
    """get duration of currently running DagRuns
    :return dag_info
    """
    driver = session.get_bind().dialect.driver
    durations = {
        "pysqlite": (
            func.julianday(func.current_timestamp()) - func.julianday(DagRun.start_date)
        )
        * 86400.0,
        "mysqldb": func.timestampdiff(text("second"), DagRun.start_date, func.now()),
        "mysqlconnector": func.timestampdiff(
            text("second"), DagRun.start_date, func.now()
        ),
        "pyodbc": func.sum(
            func.datediff(text("second"), DagRun.start_date, func.now())
        ),
        "default": func.now() - DagRun.start_date,
    }
    duration = durations.get(driver, durations["default"])

    sql_res = (
        session.query(DagRun.dag_id, func.max(duration).label("duration"))
        .group_by(DagRun.dag_id)
        .filter(DagRun.state == State.RUNNING, ~DagModel.is_stale)
        .join(DagModel, DagModel.dag_id == DagRun.dag_id)
        .all()
    )

    res = []

    for i in sql_res:
        if i.duration is not None:
            if driver in ("mysqldb", "mysqlconnector", "pysqlite"):
                dag_duration = i.duration
            else:
                dag_duration = i.duration.total_seconds()

            res.append(DagDurationInfo(dag_id=i.dag_id, duration=dag_duration))

    return res


DAG_LABELS_BATCH_SIZE = 50

# dag_id -> (dag_hash, labels), so a Dag is only decoded again
# when its serialized version changes
_dag_labels_cache: dict[str, tuple[str, dict[str, str]]] = {}
_dag_labels_cache_lock = threading.Lock()


def _extract_labels(serialized_data: Any) -> dict[str, str]:
    if isinstance(serialized_data, str):
        serialized_data = json.loads(serialized_data)

    encoded_params = (serialized_data or {}).get("dag", {}).get("params")
    if not encoded_params:
        return {}

    # Decode only the Dag-level params instead of the whole Dag.
    # Use dump() to safely get params (suppresses validation errors)
    params_dict = BaseSerialization._deserialize_params_dict(encoded_params).dump()
    labels = params_dict.get("labels", {})

    if hasattr(labels, "items"):
        labels = {k: v for k, v in labels.items() if not k.startswith("__")}
    else:
        labels = {}

    return labels


def get_all_dag_labels(session: Session) -> dict[str, dict[str, str]]:
    """get labels of all active dags
    :return labels by dag_id
    """
    latest_created_query = (
        session.query(
            SerializedDagModel.dag_id,
            func.max(SerializedDagModel.created_at).label("created_at"),
        )
        .group_by(SerializedDagModel.dag_id)
        .subquery()
    )

    latest_versions = (
        session.query(
            SerializedDagModel.id,
            SerializedDagModel.dag_id,
            SerializedDagModel.dag_hash,
        )
        .join(
            latest_created_query,
            (SerializedDagModel.dag_id == latest_created_query.c.dag_id)
            & (SerializedDagModel.created_at == latest_created_query.c.created_at),
        )
        .join(DagModel, DagModel.dag_id == SerializedDagModel.dag_id)
        .filter(~DagModel.is_stale)
        .all()
    )

    with _dag_labels_cache_lock:
        changed_ids = [
            i.id
            for i in latest_versions
            if i.dag_id not in _dag_labels_cache
            or _dag_labels_cache[i.dag_id][0] != i.dag_hash
        ]

    updates: dict[str, tuple[str, dict[str, str]]] = {}
    for start in range(0, len(changed_ids), DAG_LABELS_BATCH_SIZE):
        batch_ids = changed_ids[start : start + DAG_LABELS_BATCH_SIZE]
        sql_res = (
            session.query(
                SerializedDagModel.dag_id,
                SerializedDagModel.dag_hash,
                SerializedDagModel._data,
                SerializedDagModel._data_compressed,
            )
            .filter(SerializedDagModel.id.in_(batch_ids))
            .all()
        )

        for dag_id, dag_hash, data, data_compressed in sql_res:
            if data_compressed:
                data = json.loads(zlib.decompress(data_compressed))

            updates[dag_id] = (dag_hash, _extract_labels(data))

    active_dag_ids = {i.dag_id for i in latest_versions}
    with _dag_labels_cache_lock:
        _dag_labels_cache.update(updates)
        for dag_id in list(_dag_labels_cache):
            if dag_id not in active_dag_ids:
                _dag_labels_cache.pop(dag_id, None)

        return {dag_id: labels for dag_id, (_, labels) in _dag_labels_cache.items()}


def _add_gauge_metric(metric, labels, value):
    metric.samples.append(Sample(metric.name, labels, value, None))


class MetricsCollector(Collector):
    """collection of metrics for prometheus"""

    def describe(self):
        return []

    def collect(self) -> Generator[Metric, None, None]:
        """collect metrics"""
        with create_session(scoped=False) as session:
            labels_by_dag_id = get_all_dag_labels(session)
            dag_info = get_dag_status_info(session)
            last_dagrun_info = get_last_dagrun_info(session)
            dag_duration_info = get_dag_duration_info(session)
            task_status_info = get_task_status_info(session)

        # Dag Metrics
        dag_status_metric = GaugeMetricFamily(
            "airflow_dag_status",
            "Shows the number of dag starts with this status",
            labels=["dag_id", "owner", "status", "paused"],
        )

        for dag in dag_info:
            labels = labels_by_dag_id.get(dag.dag_id, {})

            _add_gauge_metric(
                dag_status_metric,
                {
                    "dag_id": dag.dag_id,
                    "owner": dag.owner,
                    "status": dag.status,
                    "paused": dag.paused,
                    **labels,
                },
                dag.cnt,
            )

        yield dag_status_metric

        # Last DagRun Metrics
        dag_last_status_metric = GaugeMetricFamily(
            "airflow_dag_last_status",
            "Shows the status of last dagrun",
            labels=["dag_id", "owner", "status", "paused"],
        )

        for dag in last_dagrun_info:
            labels = labels_by_dag_id.get(dag.dag_id, {})

            for status in State.dag_states:
                _add_gauge_metric(
                    dag_last_status_metric,
                    {
                        "dag_id": dag.dag_id,
                        "owner": dag.owner,
                        "status": status,
                        "paused": dag.paused,
                        **labels,
                    },
                    int(dag.status == status),
                )

        yield dag_last_status_metric

        # DagRun metrics
        dag_duration_metric = GaugeMetricFamily(
            "airflow_dag_run_duration",
            "Maximum duration of currently running dag_runs for each DAG in seconds",
            labels=["dag_id"],
        )
        for dag_duration in dag_duration_info:
            labels = labels_by_dag_id.get(dag_duration.dag_id, {})

            _add_gauge_metric(
                dag_duration_metric,
                {"dag_id": dag_duration.dag_id, **labels},
                dag_duration.duration,
            )

        yield dag_duration_metric

        # Task metrics
        task_status_metric = GaugeMetricFamily(
            "airflow_task_status",
            "Shows the number of task starts with this status",
            labels=["dag_id", "task_id", "owner", "status"],
        )

        for dag_id, tasks in itertools.groupby(
            task_status_info, lambda x: x.dag_id
        ):
            labels = labels_by_dag_id.get(dag_id, {})

            for task in tasks:
                _add_gauge_metric(
                    task_status_metric,
                    {
                        "dag_id": task.dag_id,
                        "task_id": task.task_id,
                        "owner": task.owner,
                        "status": task.status,
                        **labels,
                    },
                    task.cnt,
                )

        yield task_status_metric


REGISTRY.register(MetricsCollector())
log.info("Registered prom-export")

fastapi_app = FastAPI()
metrics_router = APIRouter()

@metrics_router.get("/", include_in_schema=False)
@metrics_router.get("", include_in_schema=False)
def metrics():
    return Response(generate_latest(), media_type="text/plain")

fastapi_app.include_router(metrics_router, prefix="/metrics")

FASTAPI_APP: Any = {
    "app": fastapi_app,
    "name": "Prometheus metrics",
    "url_prefix": "/admin",
}

class AirflowPrometheusPlugins(AirflowPlugin):
    """plugin for show metrics"""

    name = "airflow_prometheus_plugin"
    fastapi_apps = [FASTAPI_APP]
