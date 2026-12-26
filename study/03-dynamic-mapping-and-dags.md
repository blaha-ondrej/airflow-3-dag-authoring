# 03 · Dynamic task mapping and dynamic Dags

## 1. The idea

Mapping creates task **instances** at run time from data. The number of tasks in the Dag stays the same.

```python
from airflow.sdk import dag, task


@dag(schedule=None)
def mapping_demo():
    @task
    def list_files():
        return ["a.csv", "b.csv", "c.csv"]

    @task
    def size(folder, file):
        return len(folder + file)

    @task
    def total(sizes):
        return sum(sizes)

    total(size.partial(folder="in/").expand(file=list_files()))


mapping_demo()
```

```mermaid
flowchart LR
  L[list_files returns 3 items] --> S0["size [0]"]
  L --> S1["size [1]"]
  L --> S2["size [2]"]
  S0 --> T[total]
  S1 --> T
  S2 --> T
```

This Dag has 3 tasks and 5 task instances. `total` receives all results together (the *reduce* step).

| Method | Use |
|---|---|
| `expand(x=…, y=…)` | map over lists or dicts; several arguments give the **cross product** |
| `partial(z=…)` | constant arguments |
| `expand_kwargs([{…}, {…}])` | one dictionary of arguments per instance; no cross product |

Rules:

- Keyword arguments only: `add.expand([1, 2])` raises `TypeError`.
- Values must be a list, a dict or an `XComArg`. A literal string raises `ValueError` while parsing. A task that *returns* a string fails at run time.
- Operator settings (`task_id`, `retries`, `pool`) go to `partial()` for classic operators, not to `expand()`: `BashOperator.partial(task_id="b").expand(bash_command=[…])`.
- The same classic argument in both `partial` and `expand` raises `TypeError`.
- Do not depend on the order in which instances run.

## 2. How many instances?

All rows were run on 3.4.1.

| Code | Mapped instances |
|---|---|
| `add.expand(x=[2, 4, 8], y=[5, 10])` | 6 (3 × 2) |
| `f.expand(kv={"a": 1, "b": 2})` | 2; each gets a `(key, value)` tuple |
| `add.expand_kwargs([{"x": 1, "y": 2}, {"x": 3}])` | 2 |
| `f.partial(z=1000).expand(x=two(), y=three())` | 6 |
| `f.expand(p=a.zip(b))`, lengths 3 and 2 | **2** (shortest) |
| `f.expand(p=a.zip(b, fillvalue="?"))` | 3 |
| `f.expand(p=a.concat(b))` | 5 |
| `f.expand(x=[])` | 0: the task is **skipped** |
| `f.expand(x=empty(), y=[1, 2])` | 0: skipped |

## 3. Empty, failed and skipped

| Situation | Mapped task | Downstream `all_success` | Downstream `none_failed` / `all_done` |
|---|---|---|---|
| Empty list | skipped | skipped | runs, gets an empty sequence |
| 1 of 3 instances fails | others still finish | `upstream_failed` | `all_done` runs with the 2 good values |
| 1 of 3 instances skips | others still finish | **skipped** | runs with the 2 good values |
| Upstream mapped task returns `None` for 1 of 3 | – | next mapping has **2** instances | – |

- A trigger rule sees every mapped instance. `one_failed` after a mapped task with one failure runs.
- `trigger_rule="always"` with task-generated mapping raises `ValueError` while parsing. With a literal list it is allowed.

## 4. Transforming before mapping

| Method | Meaning |
|---|---|
| `xcom.map(func)` | apply a plain function to each item |
| `a.zip(b)` | pairs |
| `a.concat(b)` | one after another |

```python
from airflow.sdk import DAG, task
from airflow.sdk.exceptions import AirflowSkipException

with DAG("transform_demo", schedule=None):

    @task
    def ids():
        return [1, 2, 3]

    @task
    def load(path):
        return path

    def to_path(i):
        if i == 2:
            raise AirflowSkipException("not needed")
        return f"s3://shop/{i}.csv"

    load.expand(path=ids().map(to_path))     # 3 instances: success, skipped, success
```

- The function for `.map()` is a normal function with one positional argument. A `@task` raises `ValueError`.
- It is not a task. It runs inside the *downstream* task, just before it.
- Returning `None` in `.map()` does **not** filter: the task runs with `None`. Raise `AirflowSkipException` instead.
- Only `return_value` can be mapped. `f.expand(x=stats["files"])` raises `ValueError` while parsing: custom key.

## 5. Names and limits

```python
from airflow.sdk import DAG, get_current_context, task

with DAG("named_mapping", schedule=None):

    @task(map_index_template="{{ region }}", max_active_tis_per_dagrun=2)
    def sync(name):
        get_current_context()["region"] = f"region-{name}"

    sync.expand(name=["eu", "us", "asia"])
```

The label is rendered **after** the task ran, so it can use values set inside it. By default the UI shows the number.

| Limit | Meaning |
|---|---|
| `[core] max_map_length` = 1024 | a task that returns more items than this **fails itself**; the mapped task becomes `upstream_failed` |
| `max_active_tis_per_dag` | parallel instances of the task across all runs |
| `max_active_tis_per_dagrun` | the same, inside one run |

Mapped arguments and Jinja: `f.expand(v=["{{ ds }}"])` with a **literal** list is rendered. The same text coming from an upstream task is not.

## 6. Mapped TaskGroups

```python
from airflow.sdk import dag, task, task_group


@dag(schedule=None)
def mapped_group():
    @task_group
    def process(n):
        @task
        def plus_one(x):
            return x + 1

        @task
        def double(x):
            return x * 2

        return double(plus_one(n))

    @task
    def collect(values):
        print(list(values))        # [4, 6, 8]

    collect(process.expand(n=[1, 2, 3]))


mapped_group()
```

- Runs **depth first**: `double[0]` waits only for `plus_one[0]`. With two separate mapped tasks, every `double` waits for all of `plus_one`.
- The group function runs at parse time, so `for i in n:` or `if n > 1:` inside it does not work.
- `.expand()` inside a mapped group is not supported: `NotImplementedError`.

## 7. Dynamic Dags

| | Dynamic task mapping | Dynamic Dags |
|---|---|---|
| What varies | task instances in a run | number or shape of Dags |
| Decided at | run time | **parse** time |
| Source | output of earlier tasks | files, environment variables, code |

```python
from airflow.sdk import dag, task

CUSTOMERS = {"acme": "@daily", "globex": "@hourly"}


def create_dag(customer, schedule):
    @dag(dag_id=f"load_{customer}", schedule=schedule)
    def load():
        @task
        def run():
            print(customer)

        run()

    return load()


for name, cron in sorted(CUSTOMERS.items()):
    create_dag(name, cron)
```

| Rule | Why |
|---|---|
| Unique `dag_id` | with a duplicate only one Dag survives, and in one file Airflow reports no import error |
| Sort the input | changing order looks like a new Dag version |
| No database or API calls at top level | they repeat at every parse; Variables too |
| `get_parsing_context()` | inside a task, build only the Dag that is needed |
| Loop variable in a callable | bind it (`lambda n=n: …`), or every task sees the last value |

One file that builds many Dags is parsed as a whole. An alternative is a script that *generates* one Python file per Dag before deployment: slower to change, faster to parse.

## What the exam asks / traps

- [ ] `expand` with two lists multiplies; `expand_kwargs` and `zip` do not.
- [ ] `zip` stops at the shortest input unless `fillvalue` is given.
- [ ] Empty input: the mapped task is skipped, not failed.
- [ ] Too many items: the *upstream* task fails.
- [ ] `None` filters in task output, not in `.map()`.
- [ ] `partial` for constants, keyword arguments everywhere.
- [ ] No nested mapping in a mapped TaskGroup.
- [ ] Mapping decides at run time; dynamic Dags at parse time.

## Sources

- [Dynamic task mapping](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/dynamic-task-mapping.html) · [Dynamic Dag generation](https://airflow.apache.org/docs/apache-airflow/stable/howto/dynamic-dag-generation.html)
- Astronomer: [Dynamic tasks](https://www.astronomer.io/docs/learn/dynamic-tasks) · [Dynamically generating Dags](https://www.astronomer.io/docs/learn/dynamically-generating-dags)
