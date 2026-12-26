# 05 · Dag versioning, bundles, testing and best practices

## 1. Dag versioning

Two different things are easy to mix up:

| | Dag version | Bundle version |
|---|---|---|
| Versions | the **structure** of one Dag (its serialized form) | the **code** of all files in a bundle |
| Set up | automatic in Airflow 3, with every bundle | only with a bundle that supports it, such as `GitDagBundle` |
| New one when | the structure changed **and** the last version already has task instances | for example every Git commit |
| Gives you | correct graph, code and history per run in the UI | a run executes the code it started with |

Structural changes: Dag or task arguments, task ids, dependencies, added or removed tasks. If a Dag changes five times and never runs in between, there is still one version: it is updated in place.

**What a running or cleared Dag run executes**

| | `LocalDagBundle` (default) | `GitDagBundle` |
|---|---|---|
| Code changes during a run | later tasks use the **new** code | the run finishes on the **old** commit |
| Clear an old run | newest code | the original commit by default, unless "latest bundle version" is chosen |
| New run | newest | newest |
| Backfill | newest | newest by default |

```mermaid
flowchart TB
  C1["commit A: Dag v1"] --> R1["run 1 pinned to A"]
  C2["commit B: Dag v2"] --> R2["run 2 pinned to B"]
  R1 -- "clear (default)" --> A2["rerun with A"]
  R1 -- "clear with latest" --> B2["rerun with B"]
```

**Exam vs today.** Since 3.3 the default can be set with `rerun_with_latest_version`. Order: explicit request → Dag argument → `[core]` setting → fallback (`False` for clearing, `True` for backfills). `disable_bundle_versioning=True` on a Dag makes its runs always use the latest code. For clearing one task in the UI, the Astronomer guide says the "latest version" box is ticked by default, while the Airflow docs give `False` as the fallback for clearing. We did not test the UI (unverified).

**Version inflation.** `start_date=datetime.now()`, random task ids or unsorted loops change the structure at every parse. The version number then keeps growing.

## 2. Dag bundles

A bundle is a named source of Dag files. It replaces the idea of one Dags folder.

| Bundle | Versioned | Provider |
|---|---|---|
| `LocalDagBundle` | no | core |
| `GitDagBundle` | **yes** | git |
| `S3DagBundle` | no | amazon |
| `GCSDagBundle` | no | google |

```ini
[dag_processor]
dag_bundle_config_list = [
    {
      "name": "dags-folder",
      "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
      "kwargs": {}
    },
    {
      "name": "team-git",
      "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
      "kwargs": {"tracking_ref": "main", "git_conn_id": "git_default", "subdir": "dags", "refresh_interval": 60}
    }
  ]
```

- Several bundles can work side by side. If you set the list, the default local bundle is there only if you list it.
- Credentials belong in the connection, never in `kwargs`.
- `refresh_interval` (default 300 s) says how often the source is checked.
- For your own source, subclass `BaseDagBundle`.

## 3. Testing

| Level | How | Finds |
|---|---|---|
| Loads at all | `python my_dag.py`, `airflow dags list-import-errors`, `astro dev parse` | syntax and import errors |
| Dag test in pytest | `DagBag` | wrong structure, broken rules |
| Unit test | call your function or `operator.execute(context={})` | wrong logic |
| One task | `airflow tasks test my_dag my_task 2026-01-01` | errors in a task; no dependencies |
| Whole Dag | `dag.test()` or `airflow dags test my_dag` | errors between tasks |

```python
from airflow.sdk import dag, task


def add_vat(price, rate=0.21):          # plain function: easy to unit test
    return round(price * (1 + rate), 2)


@dag(schedule=None)
def testable():
    @task
    def vat(price):
        return add_vat(price)

    vat(100)


dag_object = testable()

if __name__ == "__main__":
    dag_object.test()
```

`dag.test()`:

- runs the whole Dag in **one process**, without scheduler or executor (`use_executor=True` changes that), so a debugger works;
- needs an initialised metadata database, and the Dag file must be in a configured bundle;
- accepts `logical_date` (must have a time zone), `run_conf`, `conn_file_path`, `variable_file_path`, and `mark_success_pattern` to skip sensors.

```python
from airflow.dag_processing.dagbag import DagBag


def test_no_import_errors():
    assert DagBag().import_errors == {}


def test_structure():
    dag = DagBag().get_dag("testable")
    assert dag.task_ids == ["vat"]
    assert dag.get_task("vat").downstream_task_ids == set()
```

## 4. Best practices

### Idempotent and deterministic

A task is **idempotent** when running it again for the same run leaves the same final state.

| Not idempotent | Idempotent |
|---|---|
| `INSERT INTO sales …` | delete the day and insert again in one transaction, or `MERGE` / upsert |
| `WHERE day = CURRENT_DATE` | `WHERE day = '{{ ds }}'` |
| `datetime.now()` inside the task | `logical_date`, `data_interval_start` |
| append to a file | overwrite the partition `…/2026-01-01/` |

A plain `SELECT` changes nothing, so running it again is safe. If its result may vary, the query is not *deterministic*, and that is a separate question. A candidate report says the exam looks at the date filter on `{{ ds }}` in such cases (candidate report, not documentation).

### Light top-level code

The Dag processor runs the whole file again and again (`min_file_process_interval`, default 30 s). Import timeout is 30 s.

| Avoid at top level | Instead |
|---|---|
| database or API calls | inside a task |
| `Variable.get()` | `{{ var.value.x }}` or inside a task |
| `import pandas` | import inside the task |
| `datetime.now()` for `start_date` | fixed date |

```python
from airflow.sdk import DAG, Variable, task

with DAG("light_top_level", schedule=None):

    @task
    def good():
        import json                       # heavy imports belong here as well

        limit = Variable.get("limit", default="10")
        return json.loads(limit)

    good()
```

### More rules

- One task, one job: a retry then repeats only the failed part.
- Tasks may run on different machines. Do not pass local files; pass a path in shared storage.
- Keep secrets in Connections or a secrets backend.
- Let the warehouse or Spark process big data; Airflow orchestrates.
- Put repeated arguments into `default_args`.
- Use pools to protect a weak system from too many parallel tasks.
- Set `retries` for anything that calls a network.
- Changing `dag_id` creates a new Dag; the old history stays under the old id.

## What the exam asks / traps

- [ ] Dag versioning needs no setup; running **old code** needs a versioned bundle.
- [ ] Only `GitDagBundle` of the four is versioned.
- [ ] Changing only the body of a task does not change the structure, so it makes no new Dag version by itself.
- [ ] `LocalDagBundle`: a change in the middle of a run affects tasks that have not started.
- [ ] `dag.test()` needs a database but no scheduler.
- [ ] Idempotency is about the final state after a repeat.
- [ ] `Variable.get()` at top level runs at every parse.

## Sources

- [Dag bundles](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html) · [Git bundle](https://airflow.apache.org/docs/apache-airflow-providers-git/stable/bundles/index.html) · [FAQ: version inflation](https://airflow.apache.org/docs/apache-airflow/stable/faq.html)
- [Debugging and dag.test()](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/debug.html) · [Best practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- Astronomer: [Dag versioning](https://www.astronomer.io/docs/learn/airflow-dag-versioning) · [Testing](https://www.astronomer.io/docs/learn/testing-airflow)
