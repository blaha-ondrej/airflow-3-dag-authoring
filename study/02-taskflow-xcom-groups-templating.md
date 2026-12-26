# 02 · TaskFlow, XCom, TaskGroups and templating

## 1. TaskFlow API

Calling a `@task` function inside a Dag does **not** run it. It creates a task and returns an `XComArg`: a promise of the future value. Passing that promise to another task creates the dependency.

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def taskflow_demo():
    @task
    def extract() -> dict[str, int]:
        return {"rows": 3, "errors": 1}

    @task(retries=2)
    def load(rows: int):
        print(rows)

    stats = extract()
    load(stats["rows"])                                   # extract >> load
    load.override(task_id="load_errors")(stats["errors"])


taskflow_demo()
```

| Topic | Behaviour |
|---|---|
| Task id | function name; a second call gives `load__1`, then `load__2` |
| `.override(task_id=…, retries=…)` | changes operator arguments for one call |
| Mixing with classic operators | use `operator.output` as the `XComArg` |
| `@task` + Jinja | plain arguments are **not** templated: `f("{{ ds }}")` receives the text itself |
| Context | declare parameters such as `ti=None`, `ds=None`, or `**context`; or call `get_current_context()` in the task |
| Python `if extract():` in the Dag body | runs at **parse** time on the promise, not on the value: always true |
| Variants | `@task.bash`, `@task.branch`, `@task.short_circuit`, `@task.sensor`, `@task.virtualenv`, `@task.external_python`, `@task.docker`, `@task.kubernetes` |
| `@task.run_if(cond)` / `@task.skip_if(cond)` | skip one task by a condition on the context |

```python
from airflow.sdk import DAG, task

with DAG("conditional_task", schedule=None):

    @task.run_if(lambda context: context["dag_run"].run_type == "scheduled")
    @task
    def only_scheduled():
        ...

    @task.bash
    def show_date() -> str:
        return "echo {{ ds }}"       # the returned command IS templated

    only_scheduled() >> show_date()
```

### `multiple_outputs`

With `multiple_outputs=True`, each dictionary key becomes its own XCom **and** the whole dictionary stays under `return_value`. A return annotation of `dict` switches it on automatically.

| Function | XCom keys pushed (run on 3.4.1) |
|---|---|
| `@task(multiple_outputs=True)` returning `{"a": 1, "b": 2}` | `a`, `b`, `return_value` |
| `@task def n() -> dict[str, int]` | `a`, `return_value` |
| `@task def u()` without annotation | `return_value` only |
| `multiple_outputs=True` returning a list | task **fails** |
| `return 1, 2` without it | one XCom, a tuple |

## 2. XCom

| Rule | Detail |
|---|---|
| Purpose | small messages between tasks; stored in the metadata database by default |
| Big data | store a file or table, pass its path; or use an object-storage backend |
| Default key | `return_value` |
| Return `None` | no XCom is stored |
| Retry | XComs of the task are **cleared** before the next try |
| Identity | Dag id, run id, task id, map index, key |

### `xcom_pull`: the Airflow 3 change

`make` returned `{"a": 1, "b": 2}` with `multiple_outputs`; `plain` returned `{"a": 1}` without it. Real results inside a downstream task:

| Call | Result |
|---|---|
| `ti.xcom_pull(task_ids="make")` | `{'a': 1, 'b': 2}` |
| `ti.xcom_pull(task_ids="make", key="a")` | `1` |
| `ti.xcom_pull(key="a")` | **`None`**: looks only at the current task |
| `ti.xcom_pull(task_ids="plain", key="a")` | `None`: no such key |
| `ti.xcom_pull(task_ids=["make", "plain"])` | list of both values |
| `ti.xcom_pull(task_ids="missing_task")` | `None`, no error |

In Airflow 2, `xcom_pull(key="a")` searched all tasks. That difference is a classic question.

For a mapped task, `xcom_pull(task_ids="mapped")` gives all values as a sequence and `map_indexes=1` gives one.

### Custom backend

Set `[core] xcom_backend` to a class based on `BaseXCom` that overrides `serialize_value` and `deserialize_value`. For S3, GCS or Azure use the ready object-storage backend in the `common.io` provider. It has a size threshold in bytes: smaller values stay in the database, larger ones go to object storage. The default `-1` keeps everything in the database, so you must set it.

## 3. TaskGroups

A TaskGroup groups tasks in the UI and in dependencies. It is not a separate Dag, and it does not limit parallelism.

```python
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task, task_group

with DAG("groups_demo", schedule=None, default_args={"retries": 1}):

    @task_group(default_args={"retries": 3})
    def etl():
        @task
        def extract():
            return 1

        @task(retries=0)
        def load(x):
            ...

        load(extract())

    EmptyOperator(task_id="start") >> etl() >> EmptyOperator(task_id="end")
```

| Topic | Behaviour |
|---|---|
| Task id | `etl.extract`; nested groups give `outer.inner.b` |
| `prefix_group_id=False` | no prefix; ids must then be unique in the whole Dag |
| Pull from outside or inside | full id: `xcom_pull(task_ids="etl.extract")` |
| `default_args` | task argument > group > Dag. Above: `extract` 3, `load` 0, `start` 1 |
| Calling a `@task_group` twice | second group is `etl__1` |
| Two `with TaskGroup("g")` | `DuplicateTaskIdFound` |
| Return value | `@task_group` may return an `XComArg` for later tasks |
| Leave and re-enter a group (`g.a >> c >> g.b`) | deprecated since 3.4 |

```mermaid
flowchart LR
  start --> E
  subgraph etl
    E[etl.extract] --> L[etl.load]
  end
  L --> fin[end]
```

## 4. Templating

Airflow renders Jinja only in an operator's **`template_fields`**, just before the task runs.

| Expression | Value |
|---|---|
| `{{ ds }}` / `{{ ds_nodash }}` | `2026-01-01` / `20260101` |
| `{{ logical_date }}`, `{{ data_interval_start }}` | date-time objects |
| `{{ params.x }}` | Dag params (values in the run's `conf` override them) |
| `{{ var.value.my_var }}`, `{{ var.json.cfg.key }}` | Variables |
| `{{ conn.my_db.host }}` | Connection |
| `{{ ti.xcom_pull(task_ids="a") }}` | XCom |
| `{{ macros.ds_add(ds, -7) }}` | date maths |

```python
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, literal

with DAG("template_demo", schedule=None, params={"limit": Param(5, type="integer", minimum=1)}):
    table = "orders"
    BashOperator(task_id="in_fstring", bash_command=f"echo {table} {{{{ ds }}}}")
    BashOperator(task_id="kept_as_text", bash_command=literal("echo {{ ds }}"))
    BashOperator(task_id="with_param", bash_command="echo {{ params.limit }}")
```

| Trap | What happens |
|---|---|
| `f"echo {{ ds }}"` in an f-string | Python turns it into `echo { ds }`; you need four braces |
| `bash_command="cat script.sh"` | the value ends in `.sh`, so Airflow looks for a template *file*: `TemplateNotFound`. Add a trailing space or use `literal()` |
| Undefined name such as `{{ execution_date }}` | the task fails with an undefined error |
| `{"a": 1}` from XCom through Jinja | becomes the **string** `"{'a': 1}"`; with `render_template_as_native_obj=True` it stays a `dict` |
| Template in a non-template field | not rendered |

More options: `template_searchpath` (folders for SQL files), `user_defined_macros`, `user_defined_filters`, and a callable `(context, jinja_env)` instead of a string.

## What the exam asks / traps

- [ ] Calling a task returns an `XComArg`; the function body has not run yet.
- [ ] `multiple_outputs=True` keeps `return_value` as well.
- [ ] `xcom_pull(key=…)` without `task_ids` reads only the current task.
- [ ] XComs disappear on retry. They are not for state between tries.
- [ ] TaskGroup prefix is part of the task id, also in branches and pulls.
- [ ] Precedence of `default_args`: task > group > Dag.
- [ ] Jinja works only in template fields and not in `@task` arguments.
- [ ] Four braces in an f-string.
- [ ] XCom with Jinja is a string unless native rendering is on.

## Sources

- [TaskFlow](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/taskflow.html) · [TaskFlow tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial/taskflow.html) · [XComs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/xcoms.html)
- [Object-storage XCom backend](https://airflow.apache.org/docs/apache-airflow-providers-common-io/stable/xcom_backend.html)
- [Dags: TaskGroups](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html) · [Operators: Jinja](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/operators.html) · [Templates reference](https://airflow.apache.org/docs/apache-airflow/stable/templates-ref.html) · [Params](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/params.html)
- Astronomer: [TaskGroups](https://www.astronomer.io/docs/learn/task-groups) · [Templating](https://www.astronomer.io/docs/learn/templating) · [Passing data](https://www.astronomer.io/docs/learn/airflow-passing-data-between-tasks)
