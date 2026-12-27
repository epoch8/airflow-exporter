# Changelog
All notable changes to this project will be documented in this file.

## 2.2.3

- Make `/admin/metrics/` a synchronous FastAPI endpoint (avoiding blocking the
  asyncio event loop during SQLAlchemy queries) and guard the DAG labels cache
  with a lock for concurrent scrapes
  [#158](https://github.com/epoch8/airflow-exporter/pull/158)
- Switch type checker from `mypy` to `ty`, add `ruff` linting, and modernize
  codebase to Python 3.9 standards

## 2.2.2

- Fix leaked DB sessions/transactions on `/admin/metrics/` scrapes in Airflow 3
  (which could leave connections `idle in transaction` and block
  `airflow db migrate`): switch from the global scoped session to
  `create_session(scoped=False)`. Reported and originally proposed in
  [#156](https://github.com/epoch8/airflow-exporter/pull/156) by @Aakcht.

## 2.2.1

- Fix `airflow_dag_run_duration` losing whole days on Postgres (use
  `total_seconds()` instead of `.seconds`) and returning empty/`NULL` on SQLite
  (subtract two `julianday()` calls). Reported and suggested by Jeetu SK.

## 2.2.0

- Fix API server workers getting stuck on large DAGs: read DAG labels from the
  serialized DAG params once per scrape, cached by `dag_hash`, instead of
  deserializing every DAG for every metric
  [#145](https://github.com/epoch8/airflow-exporter/pull/145) by @bbarbieru
- Test against Airflow 3.3 and 3.4
  [#148](https://github.com/epoch8/airflow-exporter/pull/148)

## 2.1.0

- Fix `airflow_dag_last_status` picking a manually triggered DAG run (which
  has `logical_date` set to `NULL`) over the actual latest run. Order by
  `updated_at` instead of `logical_date` when determining the last DAG run
  [#137](https://github.com/epoch8/airflow-exporter/pull/137) by
  @pierresouchay, fixes
  [#136](https://github.com/epoch8/airflow-exporter/issues/136)

## 2.0.0

- Drop support for Airflow < 3.0
- Use SerializedDagModel for dag labels instead of DagBag
  [#131](https://github.com/epoch8/airflow-exporter/pull/131) by @ktaborski
- Fix duplicate metrics
  [#128](https://github.com/epoch8/airflow-exporter/pull/128) by @logan-hcg

## 1.7.0

- Add `paused` label to DAG status metrics to indicate whether DAGs are paused
  or active [#106](https://github.com/epoch8/airflow-exporter/pull/106) by
  @danielcmessias

## 1.6.0

- Make airflow-exporter compatible with Airflow 3 by @drshott

## 1.5.4

- Fix the problem where customised dag.params.labels Dict cannot be considered
  in the dag labels [#118](https://github.com/epoch8/airflow-exporter/pull/118)
  by @zemin-piao
- Set the correct mimetype
  [#121](https://github.com/epoch8/airflow-exporter/pull/121) by @digitamo

## 1.5.3

- Fix Airflow 2.2.* compatiblity
  [#108](https://github.com/epoch8/airflow-exporter/issues/108)
- (post1) Restrict Airflow version to less than 3

## 1.5.2

- Fix DAG not found in serialized_dag table
  [#98](https://github.com/epoch8/airflow-exporter/issues/98) by @sawaca96

## 1.5.1

- Add compatibility with `mysqlconnector` DB connection
  [#94](https://github.com/epoch8/airflow-exporter/pull/94) by @lxxstc

## 1.5.0

- Add `airflow_dag_last_status`
  [#96](https://github.com/epoch8/airflow-exporter/pull/96) by @nvn01234

## 1.4.2

- Fix for duplicated #HELP entries

## 1.4.0 + 1.4.1

- Add support for Airflow 2.0
  [#90](https://github.com/epoch8/airflow-exporter/pull/90) by @dimon222

## 1.3.2

- Remove 'hostname' from airflow_task_status by @cansjt see
  [#77](https://github.com/epoch8/airflow-exporter/issues/77) for details

## 1.3.0

- Add 'hostname' to airflow_task_status by @forthgate
- Added pyodbc to dag duration calc by @baolsen

## 1.2.0

- Add custom labels to DAG-related metrics

## 1.1.0

- Fix [#59](https://github.com/epoch8/airflow-exporter/issues/59) Limit
  cardinality of `airflow_dag_run_duration`

## 1.0 - 2019-06-08

Breaking compatibility with Airflow versions prior to 1.10.3

- Fix [#46](https://github.com/epoch8/airflow-exporter/issues/46) Airflow 1.10.3
  compatiblity by @sockeye44
- Fix [#44](https://github.com/epoch8/airflow-exporter/issues/44) Deliver plugin
  as a python package by @maxbrunet

## 0.5.4 - 2019-03-05

- Move Metrics to Admin View

## 0.5.3 - 2019-01-11

- Fix import error for dummy operator
  [#39](https://github.com/epoch8/airflow-exporter/pull/39) by @msumit
- Fix requirements.txt issue
  [#41](https://github.com/epoch8/airflow-exporter/pull/41) by @slash-cyberpunk

## 0.5.2 - 2018-12-10

- Fix for negative values with MySQL backend by @ebartels

## 0.5.1 - 2018-11-28

- Fix [#36](https://github.com/epoch8/airflow-exporter/issues/36): Exporter
  fails with Sqlite DB used in development environment by @ryan-carlson

## 0.5 - 2018-11-23

- Fix [#28](https://github.com/epoch8/airflow-exporter/issues/28): Add support
  to show prometheus metrics when rbac is enabled in airflow by @phani8996
- Fix [#34](https://github.com/epoch8/airflow-exporter/issues/34): fix run 1.8
  and 1.9 by @cleverCat

## 0.4.4 - 2018-11-21

- Fix [#29](https://github.com/epoch8/airflow-exporter/issues/29): fix run with
  mysql by @cleverCat

## 0.4.3 - 2018-11-21

- Fix [#23](https://github.com/epoch8/airflow-exporter/issues/23): Airflow
  database CPU usage by @cleverCat

## 0.4.2 - 2018-11-19

- Fix [#13](https://github.com/epoch8/airflow-exporter/pull/20): Added test
  script and travis file by @hydrosquall
- Fix [#13](https://github.com/epoch8/airflow-exporter/pull/27): fix run test in
  travis @cleverCat

## 0.4.1 - 2018-11-13

- Fix [#24](https://github.com/epoch8/airflow-exporter/issues/24): Unsupported
  mime-type by @szyn

## 0.4 - 2018-10-15

- Fix [#14](https://github.com/epoch8/airflow-exporter/issues/14): Airflow 1.10
  compatibility by @jmcarp
- Fix [#16](https://github.com/epoch8/airflow-exporter/issues/16): Exception
  during scrape

## 0.3 - 2018-09-12

- [#11](https://github.com/epoch8/airflow-exporter/pull/11): Added metric for
  duration of DagRuns by @hydrosquall

## 0.2 - 2018-09-10 more labels

Added:
- `owner` label in metrics `dag_status` and `task_status`
- explicit 0 metric for each state in `dag_status`

## 0.1 - 2018-08-07 initial release
