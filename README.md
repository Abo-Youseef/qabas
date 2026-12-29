# QABAS | University feedback analytics

**Data engineering extension** · A local Python and PySpark pipeline turns university complaint records into a PostgreSQL reporting warehouse. It processes a synthetic university independently or reads the team application through a restricted PostgreSQL account.

[Pipeline](data-engineering/README.md) · [Team application](application/README.md) · [Data model](docs/data-model/README.md) · [Benchmarks](docs/benchmarks/README.md) · [Tests](data-engineering/tests/)

## What the system measures

Administrators need to see where complaints accumulate, how quickly cases reach a documented resolution and how volume compares with course enrollment. Counting rows after joining categories and history overstates demand. QABAS keeps current cases, events and category memberships at separate grains.

The **team graduation application** combines an Angular student and administrator interface with FastAPI, SQLModel and PostgreSQL. The **analytics extension** reads selected fields, removes direct identifiers and publishes reconciled reporting tables without requiring a paid platform.

```mermaid
flowchart LR
    A["Angular → FastAPI"] --> O[(QABAS)]
    S[Python generator] --> D[(Synthetic DB)]
    O & D -->|Read only| B["Bronze · Parquet"]
    B --> C["Silver · Spark and Delta"]
    C --> G["Gold · Arrow and Delta"]
    G --> W[(PostgreSQL warehouse)]
    W --> R[SQL reports]
```

## Quick start · synthetic mode

Use PowerShell 7 and Docker Compose v2 with Linux containers. Run from the repository root. The launcher generates private local settings. The demo requires no application accounts, external database or AI key.

```powershell
./data-engineering/run.ps1 doctor
./data-engineering/run.ps1 demo
./data-engineering/run.ps1 simulate-changes
./data-engineering/run.ps1 run
./data-engineering/run.ps1 report
./data-engineering/run.ps1 stop
```

This public edition runs independently using synthetic records. The team application and its private settings are excluded. Optional Airflow orchestration runs the demo on demand.

## Data engineering decisions

- **Medallion layers.** Bronze holds projected Parquet snapshots. Spark validates Silver entities and events. Gold contains six dimensions, two facts and a category bridge in Delta Lake.
- **Incremental loading.** A full consistent snapshot catches changes to old cases. Keys and fingerprints limit writes to changed records. Explicit soft deletes preserve history. Identical inputs can reuse the previous Gold versions.
- **Quality and privacy.** Pseudonymous student keys, validation rules, quarantine and primary and foreign keys protect reporting quality. Free-text complaints stay outside the lake.
- **Recovery.** A per-source lock prevents overlapping refreshes. Version manifests let a retry resume. PostgreSQL commits changes and the release pointer together.

## Measured results

| Synthetic pass | Stage time | Case rows | History rows |
|---|---:|---:|---:|
| Initial load with generation | 134.970 s | 100,000 | 300,000 |
| Replay | 53.258 s | 100,000 | 300,000 |
| Simulated edits and refresh | 99.439 s | 100,001 | 300,005 |
| Final replay | 56.818 s | 100,001 | 300,005 |

The fixture included 20,000 students, 500 courses and 200 instructors. One soft deletion left 100,000 active cases. Both replays produced zero business changes. [Benchmark details](docs/benchmarks/README.md) cover resource sampling, previous timings and scope.

## Testing and limitations

The [contract tests](data-engineering/tests/test_contract.py) cover duplicate keys, time conversion and configuration. See the [pipeline tests](data-engineering/tests/test_pipeline.py) for integration checks. Benchmark figures are from a separate local run, not hosted CI.

The pipeline scans the source on every refresh. Driver memory, snapshot retention and single-host execution limit scale. Roster counts reflect current assignments. Physical deletion cannot be inferred from missing rows.

## Repository and contribution

| Location | Contents |
|---|---|
| [application](application/) | Team project overview and integration boundary |
| [data-engineering](data-engineering/) | Generator, reader, transformations, SQL, DAG and tests |
| [docs](docs/) | Architecture, data model and local benchmark results |


**My contribution.** The university complaint management system was a team graduation project. My portfolio extension focuses on local analytics, synthetic data, dimensional modeling, incremental reconciliation and validation. Implementation, integration fixes, testing and documentation were developed with AI coding assistance. The measurements describe controlled local exercises.

**Future improvements.** Verify the complete Docker Desktop workflow, establish retention rules for pinned snapshots and evaluate a reliable source change feed if full scans become expensive.
