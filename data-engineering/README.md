# Local complaint analytics

Two inputs share one implementation in [qabas_local](src/qabas_local/). Demo builds an independent PostgreSQL fixture. Application mode reads a separate QABAS schema with a restricted login. Only synthetic data is required to explore the warehouse.

## PowerShell quick start

Run from this directory with Docker Desktop using Linux containers and Compose v2. Use a clean project name and free ports. The first installation downloads images and Python packages. Keep enough disk space for Java, Spark, the image build cache and local volumes.

```powershell
./run.ps1 doctor
./run.ps1 test
./run.ps1 demo
./run.ps1 simulate-changes
./run.ps1 run
./run.ps1 run
./run.ps1 report
./run.ps1 stop
```

The first test or demo generates random credentials and HMAC material in .env if missing. Do not pre-create a file with empty values. Keep the file with its persistent volumes. Tests use an independent memory-backed database. The demo database and lake persist after stop. A simulation is applied once. Re-running the demo on populated storage does not reset it.

| Action | Behavior |
|---|---|
| demo | Seed 1,000 cases with 3,000 events, process and report on port 55432 |
| demo -Large | Seed the larger persistent project on 55435 |
| benchmark | Use a **fresh** large project for initial load, replay, changes and final replay. Run before using demo -Large. Existing source rows cause a safe refusal. |
| stop -Large | Stop the large database and scheduler without deleting data |
| airflow then trigger | Start the optional scheduler, unpause and manually trigger the seeded demo DAG |
| qabas | Explicit standalone reader for a separately provisioned local test schema |

The integrated fixture is outside the public demo. Use synthetic mode for the standalone pipeline.

## How refresh works

1. Obtain a source lock. Read a consistent PostgreSQL snapshot. Pseudonymize submitters before writing Parquet.
2. Validate manifests, keys, categories, timestamps, statuses and parent references. Retain safe rejection reasons. Spark handles the cleaning rules. delta-rs persists Silver.
3. Compute dimensions, category memberships, events and current cases with Arrow. A changed business fingerprint triggers reconciliation. Reuse a committed Gold model only when the pinned inputs, output versions and model version agree.
4. Publish to qa_reporting with a separate writer in one SQL transaction. Reconcile keys and fingerprints, then commit the release pointer. Use qa_bi for read access.
5. Inspect run_log, releases and current_batch. Each source directory also has metrics.jsonl, version manifests and the latest successful state. Retry a failed refresh using the same command and storage before simulating further changes. Preserve pending.json for recovery.

Source reads remain full snapshots because historical updates can arrive without a reliable modification timestamp. This approach trades scan cost for correctness. Absence alone never implies complaint deletion. The bridge reflects current memberships. Spark and Arrow run on one host and large comparisons consume driver memory. Plan retention for snapshots and pinned versions before repeated use.

[Data dictionary](docs/dictionary.md) · [Power BI setup](docs/power-bi.md) · [Performance](../docs/benchmarks/README.md) · [Model](../docs/data-model/README.md) · Test matrix
