# GitHub Activity Lakehouse

[![Checks](https://github.com/tahmid2509/gharchive-lakehouse-project/actions/workflows/ci.yml/badge.svg)](https://github.com/tahmid2509/gharchive-lakehouse-project/actions/workflows/ci.yml)

A data pipeline that turns the raw public activity of GitHub into six tables that answer questions about repositories, with a dashboard on top of them. It is built with Python, AWS S3, Databricks, Spark and Delta Lake.

The first week, 1 to 7 February 2024, is loaded: 38,555,222 raw JSON events. The pipeline is not tied to that week. It looks in S3 for files of any date in 2024 and processes the days that are not in Databricks yet.

The raw data is messy in ordinary ways: every event type has its own nested structure, some events are delivered twice, some fields are missing, and some values are impossible. The work in this repository is about ending up with numbers that can be trusted and explained. Every run is counted, checked and logged, and every step can be run again without creating duplicates.

**Every check has passed.** On the full week, all 77 quality gates and all 33 checks of the final audit passed. All 18 test notebooks, with 2,396 checks, pass as well, and they run again on every change. [What was checked, and where](#every-check-has-passed)

![Dashboard overview: 33.62 million events, 2.71 million repositories, events per day and share by kind](docs/images/dashboard_overview.png)

This is the first of four dashboard pages. The other three are under [Results](#2-results).

## At a glance

| Topic | Summary |
|---|---|
| **Data** | [GH Archive](https://www.gharchive.org/), 1 to 7 February 2024 (UTC), 168 hourly files, about 16 GB compressed |
| **Volume** | 38,555,222 raw events, 33,623,791 cleaned events of nine types, 2,713,169 repositories |
| **Output** | Nine Silver tables, six Gold tables, one dashboard |
| **Tools** | Python (`requests`, `boto3`), AWS S3, Databricks (Unity Catalog, Jobs, AI/BI dashboard), PySpark, Spark SQL, Delta Lake, GitHub Actions |
| **Orchestration** | Two Databricks Jobs. One builds Silver and Gold with 19 notebook tasks, the other finds new days and starts the first one for each of them |
| **Run time** | About one hour for Silver and Gold of all seven days, on the free edition of Databricks |
| **Data quality** | 77 named quality gates in the six Gold tables, and a final audit of 33 checks |
| **Testing and delivery** | 18 test notebooks run on every pull request. The Jobs are defined in files and deployed from this repository |

**Where to find what**

| If you want to see | Go to |
|---|---|
| The outcome | [Results](#2-results) |
| How a run loads only what is new | [Bronze](#bronze-keep-what-arrived), notebook [`03_bronze_ingestion`](Notebooks/Bronze_layer/03_bronze_ingestion.ipynb) |
| How a step can run twice without duplicates | [Silver](#silver-make-single-events-correct), notebook [`01_push_events`](Notebooks/Silver_layer/01_push_events.ipynb) |
| How late events change a finished result | [Gold](#gold-answer-questions), notebook [`02_repository_issue_flow`](Notebooks/Gold_layer/02_repository_issue_flow.ipynb) |
| The most involved table, with time windows and missing hours | Notebook [`05_release_activity_shift`](Notebooks/Gold_layer/05_release_activity_shift.ipynb) |
| How bad data is handled | [Data quality](#7-data-quality) |
| Scheduling, deployment and reruns | [Orchestration and reruns](#8-orchestration-and-reruns) |
| Tests and automatic checks | [Testing](#9-testing), workflow [`ci.yml`](.github/workflows/ci.yml) |
| Why it was built this way, and what it cannot do | [Design decisions](#10-design-decisions) and [Limits](#11-limits) |
| The written rule behind every Gold column | [`docs/gold_contracts.md`](docs/gold_contracts.md) |

<details>
<summary><b>All sections</b></summary>

<br/>

1. [What the project answers](#1-what-the-project-answers)
2. [Results](#2-results)
3. [Architecture](#3-architecture)
4. [One event from start to end](#4-one-event-from-start-to-end)
5. [The data](#5-the-data)
6. [How each layer works](#6-how-each-layer-works)
7. [Data quality](#7-data-quality)
8. [Orchestration and reruns](#8-orchestration-and-reruns)
9. [Testing](#9-testing)
10. [Design decisions](#10-design-decisions)
11. [Limits](#11-limits)
12. [Repository layout](#12-repository-layout)
13. [How to run it](#13-how-to-run-it)
14. [What I would do next](#14-what-i-would-do-next)
15. [Data source and license](#15-data-source-and-license)

</details>

## 1. What the project answers

GitHub publishes an event for almost everything that happens in a public repository: a push, a pull request, an issue, a comment, a review, a star, a fork, a release. GH Archive records these events and publishes one file per hour. Such a file holds about 230,000 events of 15 types as JSON text, so even a simple question needs a lot of preparation. This project does the preparation and answers six questions, with one Gold table for each.

| | Question | Gold table |
|---|---|---|
| G1 | What share of closed pull requests were merged, and how long did it take? | `repository_delivery_metrics` |
| G2 | How many issues were opened and closed, and how long did the closed ones stay open? | `repository_issue_flow` |
| G3 | How many accounts did the work in a repository, and how much came from the busiest ones? | `repository_contributor_concentration` |
| G4 | How much reviewing and discussing happened, and on what? | `repository_collaboration_metrics` |
| G5 | Is a repository more or less active in the 24 hours after a release than in the 24 hours before? | `release_activity_shift` |
| G6 | How much activity did a repository have, and how is it split over the nine event types? | `repository_activity_profile` |

## 2. Results

The dashboard reads only the Gold tables. All numbers describe what was observed from 1 to 7 February 2024 (UTC). They are not lifetime figures for GitHub or for any repository. Click a picture to open it in full size.

Some numbers are per **repository-day**, which is one repository on one UTC day. It is the unit of five of the six Gold tables.

**Main findings**

- **Most public activity is pushing code.** Pushes are 78.92% of the 33.6 million events.
- **Most closed pull requests were merged.** 77.53% of 1,031,728 closed events. The median time to merge was about 13 minutes, while the average was 131 hours, because a few very old pull requests pull the average up.
- **Most repositories have one active account on a given day.** This is true for 88.46% of the 4,318,172 repository-days with development activity. An account can be a person or a bot.
- **Repositories often go quieter after a release.** Of 108,295 releases, 51.84% were followed by less activity than before, 22.37% by more, and 25.79% by the same amount.

### Pull requests and issues

![Pull requests and issues: merge share, daily pull request and issue actions, daily tables](docs/images/dashboard_pull_requests_issues.png)

- 1,126,806 pull requests were opened. There were 1,031,728 close events, and 799,855 of them were merges.
- 322,476 issues were opened and 217,898 closed. The median time to close was about 4 days and the average 119 days.
- Pull request activity per day was 46% lower on the weekend (3 and 4 February) than on the other five days.

**How to read it.** The merge share counts closed pull request *events* of the week. Durations belong to the day of the close, so a pull request that was opened years ago and closed in this week adds a very long duration. That is why the Gold tables always hold the median next to the average.

### People and collaboration

![People and collaboration: concentration of activity, review states, where comments were written](docs/images/dashboard_people_collaboration.png)

Development events are pushes, pull requests, issues, comments and reviews.

- The busiest account of each repository-day did 91.15% of all development events, and the three busiest did 97.62%.
- 61.75% of the comments in issue and pull request conversations were on pull requests.
- Of 717,277 reviews, 47.28% approved, 45.07% only commented and 6.01% asked for changes.

**How to read it.** A repository-day with one account has a top share of 100% by definition. Bots are kept: logins that end in `[bot]` made 17.5% of the development events. One event is not one unit of work, because a push with 100 commits is still one event.

### Releases

![Releases: activity 24 hours after a release compared with 24 hours before](docs/images/dashboard_releases.png)

- A typical release had 3 events in the 24 hours before it and 1 in the 24 hours after it (medians).
- Prereleases followed a similar pattern: 51.95% had less activity afterwards, against 51.83% of normal releases.

**How to read it.** This is a comparison of two time windows, not proof that the release caused the change. A release often comes with its own pushes, and the windows of releases that are close together overlap. 7 February has only one release with two complete windows, so its bar says nothing.

## 3. Architecture

![Data flow: GH Archive, Python script, AWS S3, Bronze, Silver, staging with quality gates, Gold, dashboard, with quarantine, hour manifest and audit next to it](docs/images/architecture.svg)

The tables are organised in three layers, a layout that Databricks calls the medallion architecture. Each layer has one purpose.

| Layer | Purpose | What is stored | Rows |
|---|---|---|---|
| **Bronze** | Keep what arrived | One table. The JSON text of every event, unchanged, with the file it came from and the time it was loaded | 38,555,222 |
| **Silver** | Make single events correct | Nine tables, one per event type. Typed columns, one row per event, bad values marked | 33,623,791 |
| **Gold** | Answer questions | Six tables. Five have one row per repository per day, one has one row per release | 108,295 to 5,000,573 per table |

Next to the layers there are three supporting schemas: `quarantine` for rejected rows, `gold_staging` for results that have not been checked yet, and `audit` for the run logs. Everything lives in the Unity Catalog catalog `github_lakehouse`.

## 4. One event from start to end

This example follows one closed pull request through the pipeline. The values are made up. The structure is the real one.

**Bronze** keeps the text as it came. GH Archive events have many more fields than this.

```json
{
  "id": "35000000001",
  "type": "PullRequestEvent",
  "created_at": "2024-02-03T10:30:00Z",
  "actor": { "id": 101, "login": "alice" },
  "repo": { "id": 201, "name": "octo/repo" },
  "payload": {
    "action": "closed",
    "number": 42,
    "pull_request": {
      "id": 9001,
      "created_at": "2024-02-03T08:00:00Z",
      "closed_at": "2024-02-03T10:30:00Z",
      "merged_at": "2024-02-03T10:30:00Z",
      "merged": true,
      "commits": 3, "additions": 10, "deletions": 2, "changed_files": 1
    }
  }
}
```

**Silver** turns it into one typed row in `silver.pull_request_events`. Some of its columns:

| repo_id | pr_action | pr_created_at | pr_merged_at | pr_merged | quarantine_warning |
|---|---|---|---|---|---|
| 201 | closed | 2024-02-03 08:00 | 2024-02-03 10:30 | true | NULL |

**Gold** adds it to the row of repository 201 on 3 February in `gold.repository_delivery_metrics`. If it were the only pull request event of that day:

| repo_id | activity_date | eligible_closed_rows | merge_share_pct | p50_merge_hours |
|---|---|---|---|---|
| 201 | 2024-02-03 | 1 | 100.00 | 2.50 |

`eligible_closed_rows` is there on purpose. It says how many rows the percentage rests on, so a reader can see that this 100% comes from a single event.

## 5. The data

Bronze holds 15 event types. Nine of them have a Silver table, because the six questions need them. The tables are named after the event type: `PushEvent` becomes `push_events`. An action means that something was opened, closed or reopened.

| Silver table | One row is | Bronze rows | Repeats removed | Silver rows |
|---|---|---:|---:|---:|
| `push_events` | A push | 26,537,024 | 57 | 26,536,967 |
| `pull_request_events` | An action on a pull request | 2,173,964 | 6 | 2,173,958 |
| `watch_events` | A new star | 1,380,565 | 6 | 1,380,559 |
| `issue_comment_events` | A comment | 1,357,327 | 3 | 1,357,324 |
| `pull_request_review_events` | A review | 717,285 | 8 | 717,277 |
| `issue_events` | An action on an issue | 548,959 | 3 | 548,956 |
| `pull_request_review_comment_events` | A comment on code | 422,917 | 0 | 422,917 |
| `fork_events` | A fork | 326,419 | 2 | 326,417 |
| `release_events` | A release | 159,416 | 0 | 159,416 |
| **Total** | | **33,623,876** | **85** | **33,623,791** |

The other 4,931,346 Bronze rows are of six types that no question needs: CreateEvent, DeleteEvent, PublicEvent, MemberEvent, GollumEvent and CommitCommentEvent. They stay in Bronze and can be modelled later without downloading anything again.

## 6. How each layer works

### Ingestion: GH Archive to S3

[`src/ingestion/ingest_to_s3.py`](src/ingestion/ingest_to_s3.py) copies the hourly files of the dates you choose. It accepts any date in 2024.

- **It copies only what is missing.** It asks S3 once which files are already there, so it can be stopped and started again at any time.
- **It uploads only complete files.** It compares the size of each download with the size that the server announced.
- **One failed hour does not stop the others.** The summary at the end names the files that failed, and the script ends with an error code, so an automatic run shows up as failed.
- **It needs little memory and disk space.** It downloads in chunks of 8 MB and deletes each local copy after the upload, also after an error.

The files are stored by date and hour, for example `raw/github/year=2024/month=02/day=01/hour=00/2024-02-01-0.json.gz`.

The script runs on your own computer or on GitHub's computers. The workflow [`load_files.yml`](.github/workflows/load_files.yml) has a button for it, and a daily run that is described in [section 8](#new-days-and-the-daily-schedule).

### Bronze: keep what arrived

[`03_bronze_ingestion`](Notebooks/Bronze_layer/03_bronze_ingestion.ipynb) loads the files that are in S3 but not yet in `bronze.github_events_raw`. No date is written into the code.

1. **List the files of 2024 in S3.** Only the names are read, not the content.
2. **Compare them with Bronze, file by file.** Every Bronze row has the name of its file. So a file is never loaded twice, and an hour that arrives late is loaded alone.
3. **Load the oldest open days**, with one write per day and at most three days per run. The limit is a parameter. It is there because the free edition of Databricks has a daily limit for compute.
4. **Tell the Job which days Silver and Gold have to process.** These are the new days, and also days that an earlier run loaded but did not finish.
5. **Write one row** to `audit.bronze_pipeline_runs`, with the status, the files it found and the days it loaded.

The JSON is stored as text and is not parsed. If a parsing rule changes later, Silver can be rebuilt from Bronze without reading S3 again. Each row also has the path of its file, the source date and the load time, so every number can be traced back to one file.

| What can go wrong | What the notebook does |
|---|---|
| S3 cannot be reached | It prints the error and continues with the data that is already in Bronze |
| S3 cannot be reached and Bronze is empty | It stops with an error, because there is nothing to continue with |
| A file is damaged | Its day is not loaded and leaves no rows behind. The other days continue, and the next run tries that day again |
| A day has fewer than 24 files | The files that exist are loaded, with a warning. The manifest marks the other hours as not complete |

### Silver: make single events correct

There is one notebook per event type, and all nine follow the same steps:

1. **Filter by type first, then parse.** Only the fields that are needed are read, and all of them as text.
2. **Cast safely.** `try_cast` gives NULL for a value that cannot be converted, and the original text is kept next to it. So "the value was missing" and "the value was there but wrong" are two different findings.
3. **Apply the NULL and quarantine rules**, described below.
4. **Remove repeated events.** One row per `event_id`. The winner is the latest load, then the largest file path, then a hash of the JSON, so the same input always gives the same result.
5. **Check the columns.** Names, order and types must match the target table before anything is written.
6. **Write with an insert-only `MERGE`** on `event_id`. An event is a fact that does not change, so existing rows are never updated or deleted. A second run inserts nothing.
7. **Count again and compare.** The notebook counts the input a second time, on its own path, and compares the result with the number of rows the `MERGE` really received. Then it writes one row to `audit.silver_pipeline_runs`. If the numbers differ, the run fails.

**Quarantine or warning?** A row is rejected only when it cannot be identified. Everything else stays, with a note.

| Situation | What happens | Example |
|---|---|---|
| The JSON cannot be parsed, or the event ID, event type or repository ID is missing or invalid | The row goes to the quarantine table of its type, with the reason, the raw JSON and the original values | `MISSING: repo_id` |
| Another field is missing or invalid | The row stays in Silver, the field is NULL, and `quarantine_warning` says why | `INVALID_CAST: actor_id` |
| A value is impossible | The row stays, only the impossible value becomes NULL, with a warning | A merge time before the creation time, or a negative commit count |

The reason for this split: a push with an unknown author is still a push. Dropping it would make the push counts wrong in order to protect a column that most questions do not use.

### Gold: answer questions

A Gold row is a summary, so one new event has to change a row that already exists. Gold is therefore rebuilt by day and not appended to. Each run does the same six steps:

1. **Find the affected days** from the Silver rows in the scope of the run.
2. **Build** those days from *all* their Silver rows, not only from the new ones.
3. **Write to a staging copy** in `gold_staging`.
4. **Run the quality gates** on the staging copy. If one fails, nothing is published and the task fails.
5. **Publish** by replacing exactly those days, in one Delta commit. Nobody ever reads a half-written table.
6. **Write one row** to `audit.gold_pipeline_runs`.

`release_activity_shift` is the exception. A new day can complete the time window of an older release, so this table is always rebuilt as a whole. [Section 8](#silver-and-gold) lists the Silver tables behind each Gold table.

| | Gold table | One row is | Rows |
|---|---|---|---:|
| G1 | [`repository_delivery_metrics`](docs/gold_contracts.md#9-g1-repository_delivery_metrics) | A repository on a day with a pull request event | 700,486 |
| G2 | [`repository_issue_flow`](docs/gold_contracts.md#10-g2-repository_issue_flow) | A repository on a day with an issue event | 194,627 |
| G3 | [`repository_contributor_concentration`](docs/gold_contracts.md#11-g3-repository_contributor_concentration) | A repository on a day with a development event | 4,318,172 |
| G4 | [`repository_collaboration_metrics`](docs/gold_contracts.md#12-g4-repository_collaboration_metrics) | A repository on a day with a comment or a review | 444,720 |
| G5 | [`release_activity_shift`](docs/gold_contracts.md#13-g5-release_activity_shift) | A release with a complete 24-hour window on both sides | 108,295 |
| G6 | [`repository_activity_profile`](docs/gold_contracts.md#14-g6-repository_activity_profile) | A repository on a day with any event | 5,000,573 |

<details>
<summary><b>What each Gold table measures, and what it does not mean</b></summary>

<br/>

| | Measures | What it does not mean |
|---|---|---|
| G1 | Events by action, merge share, average and median hours to merge and to close, average size (commits, added lines, deleted lines, changed files) | It is not the lifetime acceptance rate of a repository |
| G2 | Issues opened, closed and reopened, the number of different issues, average and median hours from creation to close | It does not show how many issues are open in total |
| G3 | The number of accounts, the share of the busiest account and of the busiest three, and the Herfindahl index (HHI). The index is 1 when one account did everything and gets closer to 0 as the work spreads out | It does not measure how much work somebody did |
| G4 | Comments on issues, comments in pull request conversations, inline code comments, reviews by state, the number of accounts that took part | An approving review event is not the same as an approved pull request, and more comments do not mean better collaboration |
| G5 | Events in the 24 hours before and after a release, in total and per type, the change, and the change in percent | It does not show that the release caused the change |
| G6 | Events per type and their shares, the number of accounts, the active hours of the day, the commits in pushes | It does not measure the health of a project |

</details>

Every rule, column and expected value of the Gold layer is written down in [`docs/gold_contracts.md`](docs/gold_contracts.md). A rule was changed there first and in the code second.

## 7. Data quality

### What protects each step

| Step | What is checked | If it fails |
|---|---|---|
| S3 to Bronze | Every file of 2024 in S3 is in Bronze, and every loaded day has 24 files | A missing file is loaded by the next run. A day with fewer files gives a warning, and the manifest below marks the hour as not complete |
| Bronze to Silver | Identity fields, casts, impossible values, column contract, two independent row counts | Bad rows go to quarantine. A wrong count stops the task |
| Bronze to manifest | Every hour from the first to the last day has its file in Bronze, with at least one row | Releases whose windows touch a missing hour are left out and counted |
| Silver to Gold | 77 named gates in the six tables: unique keys, no NULL counts, parts that add up to their total, percentages between 0 and 100, event totals equal to Silver | Nothing is published, and the audit row names the failed gate |
| After Gold | A final audit of 33 checks: 12 on the keys, 12 of Gold against Silver, 9 of Gold tables against each other | The Job fails |

### What was found in the real data

These are measured facts of this week. Each one could lead to a wrong number or a wrong reading.

| Finding | Count | How it is handled |
|---|---:|---|
| The same event was recorded twice | 85 rows | One row per event ID is kept |
| Pull request events that are not `closed` but already say `merged = true`, because the event carries a slightly later state | 4,904 | Merges are counted only on the action `closed`. Otherwise one merge could count twice |
| Closed pull requests and closed issues without a close time | 148 and 32 | They count as closed, but not in the durations |
| Pushes that report more distinct commits than commits | 611 | The push counts, both commit numbers become NULL |
| Repositories that had more than one name in the week | 18,436 | IDs are the keys. Names are only labels |
| Names that were used by more than one repository ID | 24,041 | The same rule |
| Releases with more than one event, for example a `nightly` release that is published again and again | 408 | Only the first publication of the week is compared |
| Release drafts without a publication time | 278 | Left out of the release comparison and counted |
| An hour with 54% of the events of its neighbours: 5 February, 19:00 UTC | 1 of 168 | Kept and documented. It makes that day about 2% low |

In the nine Silver tables, no row had to be quarantined in this week. The quarantine path is covered by the tests, with rows that are broken on purpose.

### Rules for every number

- **NULL is not zero.** NULL means "could not be measured". Zero means "measured, and it was zero". A percentage of nothing is NULL.
- **Every average and percentage has its base next to it**, as a column with the number of rows it was calculated from.
- **Events and things are counted separately.** Four events about one pull request are four events and one pull request, and the column name says which one it is.
- **Tables are stacked, not joined, to combine event types.** Joining raw events of two types on the repository would multiply the rows.
- **Medians are exact**, so the same input always gives the same value.

## 8. Orchestration and reruns

Two Databricks Jobs run the pipeline on serverless compute.

| Job | What it does | Tasks |
|---|---|---|
| [`gharchive_lakehouse`](resources/gharchive_lakehouse.job.yml) | Builds Silver and Gold from Bronze, for one day or for all days | 19 notebooks |
| [`gharchive_new_days`](resources/gharchive_new_days.job.yml) | Finds new files in S3, loads them into Bronze, and starts the first Job once for each day that needs it | A notebook, a condition and a loop |

### Silver and Gold

```mermaid
flowchart LR
    SA["Silver setup<br/>11_silver_audit_table"]
    SI["Nine Silver tasks<br/>01 to 09, side by side"]
    GA["Gold setup<br/>08_gold_audit_table"]
    MA["Source-hour manifest<br/>07_source_hour_manifest"]
    GD["Five daily Gold tables<br/>G1, G2, G3, G4, G6"]
    G5["Release table<br/>G5"]
    FA["Final audit<br/>09_gold_final_audit<br/>33 checks"]

    SA --> SI
    SI --> GD
    SI --> G5
    GA --> GD
    GA --> MA
    MA --> G5
    GD --> FA
    G5 --> FA
```

Each Gold task waits only for the Silver tasks it reads. For example, G2 needs only the issue events and can start while the pushes are still being processed.

<details>
<summary><b>All Gold tasks and what each one waits for</b></summary>

<br/>

| Notebook | Task | Waits for |
|---|---|---|
| `08` | `setup_gold_audit_table` | Nothing |
| `07` | `source_hour_manifest` | `setup_gold_audit_table` |
| `01` | `gold_repository_delivery_metrics` | Gold setup; Silver pull requests |
| `02` | `gold_repository_issue_flow` | Gold setup; Silver issues |
| `03` | `gold_repository_contributor_concentration` | Gold setup; Silver pushes, pull requests, issues, issue comments, reviews, review comments |
| `04` | `gold_repository_collaboration_metrics` | Gold setup; Silver issue comments, reviews, review comments |
| `05` | `gold_release_activity_shift` | Gold setup; `source_hour_manifest`; Silver releases, pushes, pull requests, issues, stars, forks |
| `06` | `gold_repository_activity_profile` | Gold setup; all nine Silver tasks |
| `09` | `gold_final_audit` | The six Gold table tasks |

The other ten tasks are the Silver setup and the nine Silver notebooks. Each Silver notebook waits only for the setup.

</details>

### New days and the daily schedule

```mermaid
flowchart LR
    LO["GitHub Actions<br/>copies the next<br/>missing day"]
    S3[("AWS S3")]
    BR["Databricks<br/>loads new files<br/>into Bronze"]
    IF{"a day to<br/>process?"}
    FE["Databricks<br/>runs Silver, Gold<br/>and the final audit"]

    LO --> S3
    S3 --> BR
    BR --> IF
    IF -- "yes, once<br/>per day" --> FE
```

**When is a day finished?** Only when the final Gold audit passed for it after its last file was loaded. So a day comes back in the next run when Silver or Gold failed, when the daily compute limit stopped the run, or when a missing hour arrived in the meantime. The days run one after the other, because two runs would share the staging tables.

**The daily schedule is ready and switched off.** The files are from 2024, but with the schedule the pipeline works like a live one and receives one more day of data every day. At 06:17 in Dhaka, GitHub copies the next missing day to S3. At 08:00, Databricks loads and processes it.

- **The two parts are not connected to each other.** The Job looks at the files in S3 and not at the clock. When GitHub is late, the day is processed one day later and nothing is lost.
- **No AWS key is stored in GitHub.** GitHub proves to AWS that a run belongs to the `main` branch of this repository, and AWS gives it a login for one hour. This login can list the file names and write files under `raw/github/`. It cannot read or delete them.
- **A failed day is tried again.** Databricks sends an email, and the next run takes the same day again. A run that hangs is stopped by a time limit.

[The daily schedule](docs/daily_schedule.md) has the setup, a test that copies no data, and the way to switch it on and off.

### How a change reaches Databricks

1. The change is made on a branch and opened as a pull request.
2. GitHub runs all checks of [section 9](#9-testing).
3. After the merge, the Git folder in Databricks is updated and the button **Deploy** is pressed.
4. Databricks updates both Jobs from the files in [`resources/`](resources) and copies the notebooks that they run.

So a Job is reviewed like any other code, and it can be rebuilt if it is ever deleted. Databricks calls such a set of files a bundle.

### Parameters and reruns

All notebooks that write a Silver or Gold table take the same three parameters:

| Parameter | Meaning |
|---|---|
| `source_date` | `YYYY-MM-DD` processes one day. Blank processes all days. Anything else stops the notebook before it reads a table |
| `test_schema` | Blank uses the production tables. A name such as `test_gold_g2` sends every read and write to that schema |
| `run_id` | The Job passes `{{job.run_id}}`, so every audit row can be matched to a Job run |

**What a rerun does.** Bronze loads only files that are not there yet. Silver inserts only events that are not there yet. Gold replaces whole days. So a failed run is repaired by starting it again, and there is nothing to clean up first.

## 9. Testing

### Every check has passed

This is the state of 23 December 2026. "Databricks" means the real workspace. "GitHub" means open-source Spark on GitHub's computers, where the tests run again on every pull request.

| What was checked | Where | Result |
|---|---|---|
| Quality gates of the six Gold tables, full week | Databricks | 77 of 77 passed |
| Final audit of all Gold tables, full week | Databricks | 33 of 33 passed |
| Row counts of the nine Silver tables, full week, counted in two separate ways | Databricks | 9 of 9 match |
| Checks in the test notebook for Bronze | Databricks, GitHub | 58 of 58 passed |
| Checks in the nine test notebooks for Silver | GitHub | 1,010 of 1,010 passed |
| Checks in the eight test notebooks for Gold, with the manifest and the final audit | Databricks, GitHub | 1,328 of 1,328 passed |
| Tests of the ingestion script | GitHub | 14 of 14 passed |
| All notebooks, both Job files, and a search for private data | GitHub | 0 problems found |

The badge at the top of this page shows the newest result from GitHub.

### What was shown on the real data

- **A second run adds nothing.** The Silver tasks ran twice for 1 February. The second run inserted 0 rows in all nine tables.
- **No event is counted twice.** After the run for all dates, each Silver table had as many rows as different event IDs.
- **One day gives the same result as the whole week.** Each daily Gold table was built for 3 February alone and then for the whole week. The values of 3 February were the same both times.
- **The Jobs work from the files in this repository.** They were deployed from them on 23 December 2026. The Job for Silver and Gold then ran for all dates, and all 19 tasks succeeded. The Job for new days found nothing to do and ended without an error.

### How the test notebooks work

All 18 test notebooks work the same way:

1. Create a separate schema whose name starts with `test_`.
2. Insert a few hand-made rows whose correct result was worked out by hand.
3. Run the **real** notebook on them with `test_schema` set. The code is not copied into the test.
4. Compare the output with the expected values, cell by cell.
5. Check that no production table changed.

They cover the cases that a normal run never shows:

- Missing, invalid and impossible values, and events that arrive twice
- A second run, which must change nothing
- An event that arrives late, and an event that is removed
- S3 that cannot be reached, with and without data in Bronze, a damaged file, and a file of another year
- A quality gate that fails, after which the Gold table must be unchanged
- A write that fails halfway, and the run that recovers from it
- Invalid parameters, which must stop the notebook before it writes

A test must also be able to fail. For the final audit, each of the 33 checks is made to fail once, on a table that was broken on purpose. A cell that is meant to fail must fail with the error that the test announces.

### Checks on every pull request

GitHub Actions checks every pull request, and `main` again after a merge. The checks need no login and never connect to Databricks or AWS.

| Check | What it finds |
|---|---|
| [`check_private_data.py`](tools/check_private_data.py) | Keys, passwords and email addresses, also in the saved output of a notebook |
| [`check_notebooks.py`](tools/check_notebooks.py) | A damaged notebook, a syntax error, a `%run` that points to nothing |
| [`check_jobs.py`](tools/check_jobs.py) | A Job task that points to a missing notebook, or that starts before the table it reads is ready. It compares the Job files with the code of the notebooks |
| [`run_notebook_tests.py`](tests/local/run_notebook_tests.py) | A wrong result. It runs all 18 test notebooks, unchanged, on open-source Spark and Delta |
| [`test_ingest_to_s3.py`](tests/unit/test_ingest_to_s3.py) | A mistake in the ingestion script. It uses a pretended S3 and pretended downloads |

Open-source Spark is not the same product as Databricks. A green check shows that the logic is right on the small rows of the tests. The proof on real data is still a run in Databricks.

## 10. Design decisions

### Storing and cleaning the events

| Decision | Alternative | Why |
|---|---|---|
| Keep the raw JSON as text in Bronze | Parse while loading | A parsing mistake can be corrected from Bronze. Nothing has to be downloaded or read from S3 again |
| One Silver table per event type | One wide table for all events | Each type has its own fields, so one wide table would be mostly empty cells. Nine tasks can also run side by side, and a failure in one does not stop the others |
| Read all fields as text, then cast | Let the parser assign the types | The parser would not say which field was wrong. This way every bad value is recorded with its own reason |
| Warn about most problems, quarantine few | Reject every row with a problem | Counting events stays correct. Only rows that cannot be identified are useless |
| Insert-only `MERGE` in Silver | Append, or overwrite the day | An append would duplicate rows on a rerun. An event never changes, so there is nothing to update |

### Building the results

| Decision | Alternative | Why |
|---|---|---|
| Rebuild whole days in Gold | Add new numbers to existing rows | Medians and distinct counts cannot be corrected by adding. A rebuilt day takes in a late event and drops a removed one |
| Staging copy and gates before publishing | Check after writing | A wrong result never replaces a good table |
| A manifest of source hours for G5 | Trust the first and last timestamp | One missing hour would compare 23 hours with 24, and nobody would notice |
| Gold tables without partitions | Partition by day | With seven days and about 5 million rows at most, partitions would add work and no benefit |

### Loading and running

| Decision | Alternative | Why |
|---|---|---|
| Compare S3 with Bronze by file name | A list of dates in the code, or the last loaded date | Any day of 2024 can be added in any order, and an hour that was missing is found later |
| Continue when S3 cannot be reached | Stop the run | The data in Bronze is still good, and days that wait for Silver and Gold can be finished. The error is printed and stays in the audit table |
| One Silver and Gold run per new day | Process all of Bronze again | The work of a run depends on the new data and not on everything that was loaded before |
| Jobs in files, deployed with a button in Databricks | Build the Jobs by hand, or let GitHub deploy them | Files can be reviewed, compared and rebuilt. An automatic deployment without a stored token needs the Databricks account console, which the free edition does not have. A personal token in GitHub would open the whole workspace |
| GitHub copies the files, and the Job finds them in S3 | One Job that does both, or GitHub starts the Job | The free edition limits which internet addresses a notebook can reach. To start a Job, GitHub would need a Databricks token |
| A login for one hour, given to one branch | An AWS key stored in GitHub | A stored key works for everybody who gets it, until somebody deletes it |

## 11. Limits

### Limits of the results

- **They describe one week.** Nothing here says how a repository behaves over months.
- **Bots are included.** Many of the most active accounts are automation, also under ordinary names, so a filter on `[bot]` would not remove them all.
- **Many rows are small.** Between 59% and 77% of the rows of the daily Gold tables are built from one or two events. A share on such a row is correct but says little. The count columns are there to filter by.
- **Stars are only additions.** GitHub publishes an event for a new star, not for a removed one.
- **One hour is thin.** On 5 February from about 19:24 to 20:00 UTC the source has far fewer events than usual.

### Limits of the pipeline

- **Only 2024.** In October 2025 GitHub removed many fields from its public events, for example the merge time of a pull request and the number of commits in a push. The tables need these fields.
- **Only the first week went through Databricks.** The code for other days is tested, but no further day was loaded into the real tables. The daily schedule is switched off and has not run yet.
- **Deploying is a step by hand.** After a merge, somebody has to press Deploy in Databricks. Until then the Jobs run the previous version.
- **There is one environment.** A test uses its own schema, but there is no second workspace in which the whole pipeline runs before it reaches the real tables.
- **Bronze was not compared with S3 line by line.** All 168 files are present and were loaded once. The comparison of row counts exists as an option but was not used, because it reads every raw file again.
- **A file is known by its name.** If a file in S3 is replaced by another one with the same name, Bronze keeps the rows of the first one.

### What would change with a whole year

2024 has about 821 GB of compressed files and, estimated from the first week, 1.95 billion events. The logic would stay the same, but some steps read a whole table in every run and would become slow:

- Bronze reads the file names of all its rows to find out what is loaded.
- The `MERGE` in Silver looks for each new event ID among all rows of the table.
- The release table G5 and the manifest are rebuilt as a whole.
- The final audit checks the keys of the whole Gold tables.

I would keep a small table of loaded files, limit the other steps to the days around the new data, and cluster the large tables by date.

## 12. Repository layout

```text
.
├── README.md
├── LICENSE
├── requirements.txt                     Python packages for the ingestion script
├── requirements-dev.txt                 Open-source Spark and Delta, for the tests
├── .github/workflows/
│   ├── ci.yml                           The checks of every pull request
│   └── load_files.yml                   Copies files to S3, with a button or every day
├── databricks.yml                       What Databricks deploys from this repository
├── resources/                           The two Jobs
├── tools/                               Checks for notebooks, Jobs and private data
├── tests/
│   ├── local/                           Runs the test notebooks without Databricks
│   └── unit/                            Tests of the ingestion script
├── docs/
│   ├── gold_contracts.md                Rules, columns, gates and measured results of Gold
│   ├── daily_schedule.md                Setup of the daily runs, and how to switch them on
│   └── images/                          Dashboard pictures and the data flow diagram
├── src/ingestion/
│   ├── ingest_to_s3.py                  GH Archive to S3, for the dates you choose
│   └── download_one_file.py             First small trial, not part of the pipeline
└── Notebooks/
    ├── Bronze_layer/
    │   ├── 01_s3_connection_test        First look at the files in S3
    │   ├── 02_creating_catalog_...      Catalog and schemas
    │   ├── 03_bronze_ingestion          Finds new files in S3 and loads them
    │   ├── 04_bronze_schema_profiling   Which event types and fields exist
    │   └── tests/                       One test notebook
    ├── Silver_layer/
    │   ├── 00_silver_data_profiling     Measurements the Silver rules are based on
    │   ├── 01 to 09                     One notebook per event type
    │   ├── 11_silver_audit_table        Creates the Silver run log
    │   └── tests/                       One test notebook per event type
    └── Gold_layer/
        ├── 00_gold_data_profiling       Measurements the Gold rules are based on
        ├── 01 to 06                     The six Gold tables, G1 to G6
        ├── 07_source_hour_manifest      Which source hours are complete
        ├── 08_gold_audit_table          Creates the staging schema and the Gold run log
        ├── 09_gold_final_audit          33 checks over all Gold tables
        └── tests/                       Eight test notebooks
```

## 13. How to run it

**You need** Python 3, an AWS account with an S3 bucket, and a Databricks workspace with Unity Catalog. The free edition of Databricks was enough for the week shown here. The files of that week take about 16 GB in S3, which costs less than one US dollar per month.

### Step 1: Copy the raw files to S3

```bash
git clone https://github.com/tahmid2509/gharchive-lakehouse-project.git
cd gharchive-lakehouse-project

python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Give your AWS credentials to `boto3` in the usual way, for example with `aws configure`. Do not write them into a file of this repository. The AWS user needs `s3:ListBucket` on the bucket, and `s3:PutObject` and `s3:AbortMultipartUpload` on its files.

Then name your bucket and choose a date:

```bash
python src/ingestion/ingest_to_s3.py --bucket your-bucket --start-date 2024-02-01
```

This copies one day, which is about 1.4 to 2.9 GB. Add `--end-date 2024-02-07` to copy the whole first week. The end date is included.

GitHub can run the same script with a button, without an AWS key. [The daily schedule](docs/daily_schedule.md) explains the setup.

### Step 2: Load Bronze

1. Add this repository to Databricks as a Git folder.
2. Create a Unity Catalog external location that can read your bucket. Read access is enough.
3. Run the first two cells of `02_creating_catalog_and_building`. They create the catalog and the schemas.
4. Set `S3_BASE_PATH` in `03_bronze_ingestion` to your bucket and run the notebook. It loads at most three days per run. Set the parameter `max_days` to load more, for example `7` for the first week.

The table at the end of the notebook shows the days in Bronze with their files and events.

### Step 3: Deploy the Jobs

1. In the Databricks Git folder, open `databricks.yml`.
2. Click the deployment icon next to the editor, choose the target `prod` and press **Deploy**.

This creates both Jobs and starts neither of them. It needs no token, because you are already logged in. With the Databricks command line tool, `databricks bundle deploy` does the same. After a change in the repository, pull `main` and press Deploy again. That updates the same two Jobs.

### Step 4: Run them

- **For the data that is already in Bronze,** run `gharchive_lakehouse`. Leave `source_date` blank to process everything, or enter one date.
- **For new days,** copy more dates to S3 and run `gharchive_new_days`. When S3 has more than three new days, run it again until `open_days_left` in the audit table is 0.
- **For one more day every day,** follow [the daily schedule](docs/daily_schedule.md).

The notebooks also work by hand, in this order:

1. `Silver_layer/11_silver_audit_table`, then `01` to `09` in any order
2. `Gold_layer/08_gold_audit_table`, then `07_source_hour_manifest`, then `01` to `06`, and `09_gold_final_audit` last

### Step 5: Check the run

```sql
-- Bronze: which days were loaded, and whether S3 could be read
SELECT run_started_at, status, files_in_s3, files_loaded,
       dates_loaded, dates_to_process, open_days_left
FROM github_lakehouse.audit.bronze_pipeline_runs
ORDER BY run_started_at DESC;

-- Silver: every row should say SUCCEEDED and true
SELECT pipeline_name, status, bronze_input_rows, duplicate_rows_removed,
       silver_rows_inserted, quarantine_rows_inserted, reconciliation_passed
FROM github_lakehouse.audit.silver_pipeline_runs
ORDER BY run_finished_at DESC;

-- Gold: every row should say SUCCEEDED and true
SELECT pipeline_name, status, gold_rows_published, checks_passed, failed_checks
FROM github_lakehouse.audit.gold_pipeline_runs
ORDER BY run_finished_at DESC;
```

For the first week, the row counts should be those in this README and in the [contract](docs/gold_contracts.md#18-measured-facts).

### Run the tests

Open a notebook in one of the `tests/` folders and run it. The tables it copies its columns from must exist first, and the text at the top of the test says which ones. Some cells are meant to fail, because they test failures. The text before such a cell says so. Run the test from the next cell on.

The same tests run on a computer without Databricks. They need Java 17 or 21:

```bash
pip install -r requirements-dev.txt
python tests/local/run_notebook_tests.py                # all 18 test notebooks
python tests/local/run_notebook_tests.py Silver_layer   # only one layer

pip install -r requirements.txt
python -m unittest discover -s tests/unit               # the ingestion script
```

## 14. What I would do next

1. Add a date filter to the dashboard, so that it can show more than the first week.
2. Switch on the daily schedule and load more days of 2024.
3. Change the steps that read whole tables, before more months are loaded ([section 11](#what-would-change-with-a-whole-year)).
4. Mark automated accounts, so that every result can be shown with and without them.

## 15. Data source and license

The data comes from [GH Archive](https://www.gharchive.org/), a project that records the public GitHub timeline. This repository does not contain the dataset.

The code is released under the [MIT License](LICENSE).
