# 01 · Dag basics, scheduling and assets

## 1. Declaring a Dag

| Style | Note |
|---|---|
| `with DAG("my_dag"):` | Operators inside the block join the Dag |
| `@dag` on a function | The Dag exists only after you **call** the function |
| `DAG("my_dag")` + `dag=my_dag` | Plain constructor; the object must be at module top level |

```python
import pendulum
from airflow.sdk import dag, task


@dag(schedule="@daily", start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), tags=["demo"])
def daily_report():
    @task
    def build():
        return "ok"

    build()          # without this call the Dag has zero tasks


daily_report()       # without this call Airflow finds no Dag
```

Defaults worth knowing (checked on 3.4.1):

| Argument / setting | Default |
|---|---|
| `schedule` | `None` (only manual or API runs) |
| `start_date` | optional; **required** if `catchup=True` |
| `catchup` | `False` |
| `max_active_runs` / `max_active_tasks` | 16 / 16 |
| new Dags are paused (`dags_are_paused_at_creation`) | `True` |
| `retries` / `retry_delay` | 0 / 5 minutes |

**Discovery.** With safe mode on (the default), Airflow parses only Python files that contain both strings `airflow` and `dag`, in any case. `.airflowignore` excludes files; in Airflow 3 its default syntax is **glob**, not regexp.

### Dependencies

| Code | Result |
|---|---|
| `a >> [b, c]` | b and c after a |
| `[a, b] >> [c, d]` | `TypeError`: two lists |
| `cross_downstream([a, b], [c, d])` | every left task before every right task |
| `chain(a, [b, c], [d, e], f)` | a→b, a→c, **b→d, c→e**, d→f, e→f (pairs) |
| `chain(a, [b, c], [d, e, f])` | `ValueError`: neighbouring lists differ in length |
| `chain_linear([a, b], [c, d, e])` | every element before every element of the next list |

## 2. Schedules and timetables

| `schedule=` | Timetable |
|---|---|
| `None` | never automatic |
| `"@once"` | one run |
| `"@continuous"` | next run as soon as the last ends; needs `max_active_runs=1`, else `ValueError` |
| `"0 6 * * *"`, `"@daily"`, `"@weekly"` (Sunday midnight) | `CronTriggerTimetable` |
| `timedelta(hours=6)` | `DeltaTriggerTimetable` |
| asset, list of assets, asset expression | `AssetTriggeredTimetable` |
| any timetable object | itself, e.g. `MultipleCronTriggerTimetable`, `EventsTimetable`, `CronDataIntervalTimetable` |

### Trigger vs data interval: the key difference

`@daily`, first automatic run for `start_date` = 21 December 2026, `catchup=True` (run on 3.4.1):

| | `CronTriggerTimetable` (default in 3) | `CronDataIntervalTimetable` (Airflow 2 style) |
|---|---|---|
| Runs after | **21 Dec 00:00** | **22 Dec 00:00** |
| `logical_date` | 21 Dec 00:00 | 21 Dec 00:00 (interval start) |
| `data_interval_start` → `end` | 21 Dec → 21 Dec (zero width) | 21 Dec → 22 Dec |

```mermaid
flowchart TB
  subgraph T[CronTriggerTimetable]
    t1["tick 21 Dec 00:00"] --> t2["run starts now<br/>logical_date = 21 Dec"]
  end
  subgraph I[CronDataIntervalTimetable]
    i1["interval 21 Dec to 22 Dec"] --> i2["run starts 22 Dec 00:00<br/>logical_date = 21 Dec"]
  end
```

- To process "yesterday" with intervals, use `CronDataIntervalTimetable("@daily", timezone="UTC")`, or give the trigger timetable an `interval=timedelta(days=1)`.
- `[scheduler] create_cron_data_intervals=True` brings back the Airflow 2 meaning of cron strings.
- A wrong cron string such as `"0 0 * *"` did not fail when the `DAG` object was created in our test. The error came when the next run was calculated.
- `start_date=datetime.now()` is wrong: it moves on every parse and creates new Dag versions.

### Catchup and backfill

A `@daily` Dag, `start_date` five days ago, is switched on today at 22:28:

| `catchup` | Runs created at once |
|---|---|
| `False` (default) | 1: the latest tick (today 00:00) |
| `True` | 6: every tick since `start_date` |

For a `@daily` Dag with **no** `start_date`, the first run was the *next* midnight.

```bash
airflow backfill create --dag-id daily_report \
  --from-date 2026-01-01 --to-date 2026-01-31 \
  --reprocess-behavior failed --max-active-runs 3 --run-backwards --dry-run
```

| `--reprocess-behavior` | UI name | Creates |
|---|---|---|
| `none` (default) | Missing Runs | only dates without a run |
| `failed` | Missing and Errored Runs | also failed runs |
| `completed` | All Runs | everything again |

A backfill needs a time-based schedule and works even when `catchup=False`. Its `max_active_runs` is separate from the Dag's. `--run-backwards` does not work with `depends_on_past`.

**Catchup vs backfill:** catchup is a Dag setting the scheduler applies automatically. A backfill is a request by a person for a date range.

### Runs without a logical date

Asset-triggered runs, and API-triggered runs by default, have `logical_date=None`. Then `ds`, `ts` and the data-interval fields are missing. Use `dag_run.run_after` or the triggering events instead.

## 3. Assets

An asset is a **logical grouping of data**. It is identified by name and URI. Airflow does not open the URI or watch the real file. It records an **asset event** when a task that lists the asset in `outlets` **succeeds**.

```python
import pendulum
from airflow.sdk import DAG, Asset, task

orders = Asset("s3://shop/orders.parquet")
customers = Asset(name="customers", uri="s3://shop/customers.parquet")

with DAG("asset_producer", schedule="@daily", start_date=pendulum.datetime(2026, 1, 1, tz="UTC")):

    @task(outlets=[orders, customers])
    def load():
        ...

    load()

with DAG("asset_consumer", schedule=[orders, customers]):

    @task
    def report(triggering_asset_events=None):
        for asset, events in triggering_asset_events.items():
            print(asset.uri, len(events))

    report()
```

| Rule | Detail |
|---|---|
| Producer failed or skipped | no event |
| Consumer Dag paused | events that arrive meanwhile are not queued for it |
| URI | case sensitive, no wildcards; the `airflow://` scheme is reserved |
| Only a name given | `uri` equals the name, and the other way round |
| `extra` on the asset | static, stored as plain text, so no secrets |

### Conditions

| `schedule=` | Consumer runs when |
|---|---|
| `[a, b]` or `(a & b)` | both updated at least once since the last run |
| `(a \| b)` | any one updated |
| `(a \| (b & c))` | a, or both b and c |
| `AssetOrTimeSchedule(timetable=…, assets=…)` | the clock fires **or** the assets are updated |
| `AssetAndTimeSchedule(…)` (3.4) | the clock fires **and** the assets were updated |

Use `&` and `|`. Python `and` / `or` do not build a condition: `a and b` just returns `b`.

```python
from airflow.sdk import DAG, Asset, AssetOrTimeSchedule, CronTriggerTimetable, task

a, b = Asset("s3://shop/a"), Asset("s3://shop/b")

with DAG(
    "weekly_or_on_update",
    schedule=AssetOrTimeSchedule(
        timetable=CronTriggerTimetable("0 1 * * 3", timezone="UTC"),
        assets=(a & b),
    ),
):

    @task
    def go():
        ...

    go()
```

### Worked example: how many consumer runs?

`schedule=[a, b]`. Events arrive in this order: a, a, b, a, b.

| Event | Waiting for | Run? |
|---|---|---|
| a, a | b | no |
| b | nothing | **run 1** |
| a | b | no |
| b | nothing | **run 2** |

**Exam vs today.** For a *single* asset or an OR condition, queued events of 3.0–3.3 were consumed together: three quick updates could give one run. Since 3.4 the default is **one run per event**. `batch_asset_events=True` brings the old behaviour back. AND conditions still batch.

### `@asset`

```python
from airflow.sdk import Metadata, asset


@asset(schedule="@daily", uri="s3://shop/raw.json")
def raw_orders(self):
    yield Metadata(self, {"rows": 120})


@asset(schedule=raw_orders)
def clean_orders(context, raw_orders):
    # the parameter name "raw_orders" refers to the inlet asset
    print(context["inlet_events"][raw_orders][-1].extra)      # {'rows': 120}
```

One `@asset` function creates **three things** with the function's name: an asset, a Dag and a task. You do not call the function. Only `self`, `context` and `outlet_events` are special parameter names; every other parameter without a default is read as the name of an inlet asset. `@asset.multi(outlets=[…])` updates several assets from one task.

### Metadata on events

| Direction | Code |
|---|---|
| Write | `yield Metadata(my_asset, {"rows": 3})` |
| Write | `outlet_events[my_asset].extra = {"rows": 3}` |
| Read any earlier event | `@task(inlets=[my_asset])`, then `inlet_events[my_asset][-1].extra` |
| Read the events that started this run | `triggering_asset_events` |

An inlet gives access to information. It does **not** create a schedule or a dependency.

### AssetAlias and AssetWatcher

```python
from airflow.sdk import DAG, Asset, AssetAlias, task

with DAG("alias_producer", schedule=None):

    @task(outlets=[AssetAlias("daily_files")])
    def write(*, outlet_events):
        day = "2026-01-01"           # known only at run time
        outlet_events[AssetAlias("daily_files")].add(Asset(f"s3://shop/{day}.csv"))

    write()

with DAG("alias_consumer", schedule=AssetAlias("daily_files")):

    @task
    def read():
        ...

    read()
```

- **AssetAlias**: the real asset is decided at run time. If the task adds nothing, no event is created.
- **AssetWatcher**: a trigger in the *triggerer* listens to an outside system (for example a queue) and updates the asset. Only triggers based on `BaseEventTrigger` are allowed.
- Events can also be created in the UI or through the REST API.

```mermaid
flowchart LR
  P[Producer task succeeds] --> E((asset event))
  W[AssetWatcher in triggerer] --> E
  R[REST API or UI] --> E
  E --> C{condition met?}
  C -- yes --> D[Consumer Dag run]
  C -- no --> Q[wait]
```

## What the exam asks / traps

- [ ] `catchup` is `False` by default, and `catchup=True` without `start_date` raises `ValueError`.
- [ ] A cron string means a trigger timetable in Airflow 3: `logical_date` = the time it runs.
- [ ] `@continuous` needs `max_active_runs=1`.
- [ ] A list of assets means AND, not OR.
- [ ] A failed or skipped producer creates no event. Airflow does not check the file.
- [ ] `inlets` do not trigger anything.
- [ ] `@asset` creates a Dag; do not call it.
- [ ] `[a, b] >> [c, d]` fails; `chain` pairs equal lists.
- [ ] Several updates of one asset: one run (3.0–3.3) or one run each (3.4 default).
- [ ] A backfill works with `catchup=False`, but not with `schedule=None` or an asset schedule.

## Sources

- [Dags](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html) · [Dag runs](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html) · [Backfill](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/backfill.html)
- [Timetables](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timetable.html) · [Cron and presets](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/cron.html)
- [Asset definitions](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/assets.html) · [Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html) · [Event-driven scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/event-scheduling.html)
