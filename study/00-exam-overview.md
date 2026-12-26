# 00 · Exam overview: Apache Airflow 3 DAG Authoring

Prepared on 26 December 2026. All code samples were loaded, and the marked results were run, on **Airflow 3.4.1**.

## Exam facts

| Item | Value |
|---|---|
| Name | Astronomer Certification: DAG Authoring for Apache Airflow 3 (level 2) |
| Questions / time | 75 multiple-choice questions / 60 minutes, so 48 seconds per question |
| Pass mark | 70 %, which means 53 of 75 |
| Price / language | $150 / English |
| Window | 30 days to take it after you enrol |
| Recommended experience | 6+ months of hands-on Airflow |
| Preparation | [Academy learning path](https://academy.astronomer.io/path/airflow-dag-authoring) |

Source: [astronomer.io/certification](https://www.astronomer.io/certification/), read on 26 December 2026. Check price and rules there again before you pay. The Academy pages refuse automated reading, so their content is not used here (unverified).

## There is no official public study guide

Astronomer publishes no public study guide for this exam. The topic list below is **compiled**, not official:

1. topics named on the [certification page](https://www.astronomer.io/certification/),
2. a third-party [11-topic outline](https://ravikirans.com/astronomer-dag-authoring-airflow-3-study-guide/),
3. the [Airflow Summit 2026 session](https://airflowsummit.org/sessions/2026/get-certified-dag-authoring-for-apache-airflow-3/) about this certification,
4. two candidate reports (below).

Astronomer publishes no topic weights. The weights in the quiz are estimates based on how often a topic appears in these sources.

## Topic → chapter map

| Topic | Chapter | Quiz |
|---|---|---|
| Dag basics, scheduling, timetables, catchup, backfill | [01](01-scheduling-and-assets.md) | T1 |
| Assets and asset-aware scheduling | [01](01-scheduling-and-assets.md) | T1 |
| TaskFlow API, XComs, TaskGroups, templating | [02](02-taskflow-xcom-groups-templating.md) | T2 |
| Dynamic task mapping, dynamic Dags | [03](03-dynamic-mapping-and-dags.md) | T3 |
| Branching, trigger rules, setup/teardown, sensors, retries | [04](04-control-flow.md) | T4 |
| Dag versioning, bundles, testing, best practices | [05](05-versioning-testing-best-practices.md) | T5 |

```mermaid
flowchart LR
  A[01 Scheduling and assets] --> B[02 TaskFlow, XCom, groups, templates]
  B --> C[03 Dynamic mapping and Dags]
  C --> D[04 Control flow]
  D --> E[05 Versioning, testing, practices]
  E --> Q[quiz.html: exam simulation]
```

## What candidates say

These are **candidate reports**, not documentation. Each is one person's experience.

| Report | What to take from it |
|---|---|
| [Sibence Digital](https://sibencedigital.com/blog/airflow-dag-authoring-certificate) | Dag versioning and bundles, and XCom `map`/`zip`, were new to the author. Asset metadata was too. They found questions on what an asset *is* and on idempotency tricky. |
| [gabrielh.dev](https://gabrielh.dev/articles/airflow-3-dag-authoring.html) (passed November 2025) | Focus on TaskFlow, dynamic mapping, assets, branching with trigger rules, deferrable sensors, idempotency and `dag.test()`. |

How to act on that:

- Practise reading code. Ask of each snippet: does it parse, how many task instances run, which are skipped?
- Read "select all" questions option by option.
- When a query filters on `{{ ds }}`, think about idempotency first (chapter 05).
- Remember that `@asset` creates an asset, a task **and** a Dag (chapter 01).

## Version note: exam vs today

The exam says "Airflow 3". Both candidate-era sources describe 3.0/3.1. Where 3.4 behaves differently, the chapters show both.

| Feature | Since | Meaning for the exam |
|---|---|---|
| Assets, `airflow.sdk`, Dag versioning, bundles, backfill in the scheduler, `AssetWatcher` | 3.0 | Core exam material |
| Deadline alerts (`deadline=`) | 3.1 | Possible, low priority |
| Asset partitions | 3.2 | Unlikely |
| `rerun_with_latest_version`, `retry_policy` | 3.3 | Unlikely; know that a cleared run keeps its bundle version by default |
| **One run per asset event** by default (`batch_asset_events`) | 3.4 | **Conflict.** In 3.0–3.3 several queued events of one asset gave *one* run |
| `AssetAndTimeSchedule`, `ChainRetryPolicy` | 3.4 | Not in older material |

Version sources: [release notes](https://airflow.apache.org/docs/apache-airflow/stable/release_notes.html) and `versionadded` marks in the docs. The 3.3 date for `retry_policy` is inferred from release-note entries.

## Airflow 2 → 3 changes that make good distractors

| Airflow 2 habit | Airflow 3 |
|---|---|
| `schedule_interval=`, `timetable=` | Only `schedule=`; the old argument raises `TypeError` |
| `Dataset` | `Asset` |
| `from airflow import DAG`, `airflow.decorators` | `from airflow.sdk import DAG, dag, task` |
| `catchup=True` by default | `catchup=False` by default |
| `execution_date` in templates | Removed; use `logical_date`, `ds` |
| Cron string = data interval, runs at the end | Cron string = `CronTriggerTimetable`, runs at the tick |
| `xcom_pull(key="k")` searches all tasks | Without `task_ids` it looks only at the current task |
| SubDags, SLAs | Removed; use TaskGroups, deadline alerts |
| `airflow dags backfill` | `airflow backfill create` |

## Study plan

1. Read chapters 01 → 05 in order. Run at least one sample per chapter with `astro dev start`.
2. After each chapter: its flashcards, then its quiz, in `quiz.html`.
3. Rebuild the "what does this produce" tables from memory (chapters 03 and 04).
4. Take two exam simulations (75 questions, 60 minutes). Aim for a steady 85 %, because these questions are estimates of the real ones.
5. The day before: the "traps" lists and the version table above.

Rebuild the trainer after editing the JSON files: `python3 study/tools/build_quiz.py`.

## Sources

- [Astronomer certification](https://www.astronomer.io/certification/)
- [Third-party topic outline](https://ravikirans.com/astronomer-dag-authoring-airflow-3-study-guide/)
- [Airflow documentation](https://airflow.apache.org/docs/apache-airflow/stable/index.html)
- [Task SDK reference](https://airflow.apache.org/docs/task-sdk/stable/api.html)
