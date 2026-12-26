# 04 · Branching, trigger rules, setup/teardown, sensors, retries

## 1. Branching

A branch task returns the `task_id` (or a list of ids) to follow. Its other **direct** downstream tasks are skipped.

```python
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task

with DAG("branch_demo", schedule=None):

    @task.branch
    def choose():
        return "full_load"

    full = EmptyOperator(task_id="full_load")
    delta = EmptyOperator(task_id="delta_load")
    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")

    choose() >> [full, delta] >> join
```

```mermaid
flowchart LR
  C[choose: success] --> F[full_load: success]
  C --> D[delta_load: skipped]
  F --> J["join: success<br/>none_failed_min_one_success"]
  D --> J
```

Results on 3.4.1:

| Branch returns | Result |
|---|---|
| `"full_load"`, join has the default rule | join is **skipped** |
| `"full_load"`, join has `none_failed_min_one_success` | join runs |
| `None` | all direct downstream tasks are skipped |
| `None`, join has `none_failed` | join runs |
| `None`, join has `none_failed_min_one_success` | join is skipped |
| `["a", "b"]` out of a, b, c | c is skipped |
| an id that does not exist | the branch task **fails** |
| an id that exists but is not directly downstream | everything directly downstream is skipped |
| `"x"` while the task lives in group `g` | fails; return `"g.x"` |
| a TaskGroup id `"g"` | the group's first tasks run |
| `"a"`, with edges `br >> a >> j` and `br >> j` | j is not skipped, because it is also downstream of `a` |

| Tool | Use |
|---|---|
| `@task.branch` / `BranchPythonOperator` | choose a path |
| `@task.short_circuit` / `ShortCircuitOperator` | false value: skip **everything** downstream, ignoring trigger rules; with `ignore_downstream_trigger_rules=False` only the direct tasks are skipped |
| `LatestOnlyOperator` | skip downstream unless this is the latest scheduled run; manual runs pass |
| `@task.run_if`, `@task.skip_if` | skip one task |
| `raise AirflowSkipException` | the task marks itself as skipped |
| Bash exit code 99 | skipped |
| `BaseBranchOperator` | custom branch: implement `choose_branch(context)` |

## 2. Trigger rules

A trigger rule looks only at **direct** upstream tasks. The default is `all_success`.

Two experiments. A: upstream = one success, one **failed**. B: upstream = one success, one **skipped**.

| Rule | A: success + failed | B: success + skipped |
|---|---|---|
| `all_success` | upstream_failed | **skipped** |
| `all_failed` | skipped | skipped |
| `all_done` | runs | runs |
| `all_done_min_one_success` | runs | **skipped** |
| `one_success` | runs | runs |
| `one_failed` | runs | skipped |
| `one_done` | runs | runs |
| `none_failed` | upstream_failed | runs |
| `none_failed_min_one_success` | upstream_failed | runs |
| `none_skipped` | runs | skipped |
| `all_skipped` | skipped | skipped |
| `always` | runs | runs |

- `one_success` and `one_failed` do not wait for all upstream tasks.
- `one_done` needs one success or failure; a skipped task does not count.
- `all_done_min_one_success` is stricter than its name: a skipped upstream task means skipped.
- After a branch, use `none_failed_min_one_success`.

### State of the Dag run

The run's state comes from the **leaf** tasks, those with nothing downstream.

```python
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG

with DAG("hidden_failure", schedule=None):
    BashOperator(task_id="bad", bash_command="exit 1") >> EmptyOperator(
        task_id="cleanup", trigger_rule="all_done"
    )
```

`bad` fails, `cleanup` succeeds, and the run is **success**. Fix: make cleanup a *teardown*, or add a watcher task with `trigger_rule="one_failed"` that raises an error.

## 3. Setup and teardown

```python
from airflow.sdk import DAG, setup, task, teardown

with DAG("cluster_demo", schedule=None):

    @setup
    def create_cluster():
        return "c-1"

    @task
    def query():
        ...

    @teardown
    def delete_cluster(cluster_id):
        ...

    cluster = create_cluster()
    cluster >> query() >> delete_cluster(cluster)
```

Classic operators: `delete.as_teardown(setups=create)`. That call also works as a context manager (`with … :`).

| Situation | Setup | Work | Teardown | Run |
|---|---|---|---|---|
| Work fails | success | failed | **success** | failed |
| Teardown fails | success | success | failed | **success** |
| Teardown fails, `on_failure_fail_dagrun=True` | success | success | failed | failed |
| Setup fails | failed | upstream_failed | upstream_failed | failed |

- The teardown runs when its setup succeeded, whatever the work did.
- `group >> next_task` ignores teardowns: `next_task` runs even if the teardown failed.
- Clearing a work task also clears its setup and teardown.

## 4. Sensors and deferrable operators

| `mode` | While waiting | Good for |
|---|---|---|
| `poke` (default) | holds a worker slot | short waits, checks every few seconds |
| `reschedule` | frees the slot between checks (`up_for_reschedule`) | waits of minutes or more |
| `deferrable=True` | one async trigger in the **triggerer** (`deferred`) | many long waits |

| Parameter | Default | Note |
|---|---|---|
| `poke_interval` | 60 s | |
| `timeout` | 7 days | total waiting time; then the sensor **fails without retry** |
| `soft_fail` | `False` | `True`: skipped instead of failed on timeout |
| `exponential_backoff` | `False` | longer pauses between checks |

```python
from airflow.sdk import DAG, PokeReturnValue, task

with DAG("sensor_demo", schedule=None):

    @task.sensor(poke_interval=30, timeout=600, mode="reschedule", soft_fail=True)
    def wait_for_file() -> PokeReturnValue:
        found = True
        return PokeReturnValue(is_done=found, xcom_value="s3://shop/a.csv")

    @task
    def use(path):
        print(path)

    use(wait_for_file())
```

```mermaid
sequenceDiagram
  participant W as Worker
  participant T as Triggerer
  participant S as Scheduler
  W->>T: self.defer(trigger, method_name)
  Note over W: slot is free, state = deferred
  T->>T: async wait
  T->>S: TriggerEvent
  S->>W: resume in method_name(context, event)
```

- Deferral needs a running `triggerer`. The operator starts again from `method_name`; local variables are lost.
- `run()` of a trigger must be asynchronous. A blocking call such as `time.sleep` stops all triggers in that process.
- A deferred task does not use a pool slot by default.

**Dags that depend on Dags**

| Tool | Note |
|---|---|
| Assets | loose, data-driven; first choice |
| `TriggerDagRunOperator` | push; `wait_for_completion=False` by default |
| `ExternalTaskSensor` | pull; looks for the **same logical date** unless `execution_delta` or `execution_date_fn` is set |

If the two Dags have different schedules and no delta is set, `ExternalTaskSensor` waits until its timeout.

## 5. Retries, timeouts, history

```python
from datetime import timedelta

from airflow.sdk import DAG, task
from airflow.sdk.exceptions import AirflowFailException

with DAG("retry_demo", schedule=None, dagrun_timeout=timedelta(hours=1), max_consecutive_failed_dag_runs=3):

    @task(
        retries=3,
        retry_delay=timedelta(minutes=1),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=10),
        execution_timeout=timedelta(minutes=5),
    )
    def call_api(status=200):
        if status == 401:
            raise AirflowFailException("wrong credentials: do not retry")

    call_api()
```

| Item | Meaning |
|---|---|
| `retries=3` | up to **4** tries |
| `AirflowFailException` | fail now, skip remaining retries |
| `execution_timeout` | limit for one try of a task |
| `dagrun_timeout` | limit for the whole run |
| `depends_on_past=True` | the same task in the previous run must have succeeded or been skipped |
| `wait_for_downstream=True` | also the tasks directly after it in the previous run |
| `fail_fast=True` on the Dag | the first failure stops the running tasks |
| `max_consecutive_failed_dag_runs` | pauses the Dag after N failed runs |
| Callbacks | `on_success_callback`, `on_failure_callback`, `on_retry_callback`, `on_skipped_callback` |

## What the exam asks / traps

- [ ] A join after a branch with the default rule is skipped.
- [ ] `all_done` also runs after failures; `none_failed` does not.
- [ ] A branch returns task ids with the group prefix.
- [ ] `@task.short_circuit` skips everything downstream; a branch skips only what was not chosen.
- [ ] An `all_done` leaf can hide a failure. A teardown does not.
- [ ] A failed teardown does not fail the run by default.
- [ ] `reschedule` and deferrable both free the worker; only deferrable needs the triggerer.
- [ ] `soft_fail=True` gives skipped, and then `all_success` tasks after it are skipped too.
- [ ] `retries=3` means four tries.

## Sources

- [Dags: branching and trigger rules](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html) · [Setup and teardown](https://airflow.apache.org/docs/apache-airflow/stable/howto/setup-and-teardown.html) · [Sensors](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html) · [Deferrable operators](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/deferring.html) · [Tasks](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/tasks.html)
- [ExternalTaskSensor](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/external_task_sensor.html) · [TriggerDagRunOperator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/trigger_dag_run.html)
- Astronomer: [Branching](https://www.astronomer.io/docs/learn/airflow-branch-operator) · [Trigger rules](https://www.astronomer.io/docs/learn/airflow-trigger-rules)
