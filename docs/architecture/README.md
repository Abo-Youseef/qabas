# Architecture

## Complete system

```mermaid
flowchart LR
  subgraph App["Graduation application"]
    UI["Angular 17 · nginx"] --> API[FastAPI]
    API --> OP[(Operational PostgreSQL)]
  end
  subgraph Analytics["Local data engineering"]
    G[Python generator] --> D[(qa_demo)]
    D -->|qa_read| E[Python extraction]
    OP -->|qabas_analytics_ro| E
    E --> B[Bronze Parquet]
    B --> S[Silver Delta]
    S --> T[Gold Delta]
    T -->|qa_load| W[(qa_reporting)]
    W -->|qa_bi| V[SQL reports]
    A[Airflow · demo only] -.-> E
  end
```

The application runs without analytics. The worker has its own warehouse credentials. The application connector uses a dedicated reader and never calls the generator. The two source names partition lake paths and SQL keys. The campus launcher also isolates its warehouse from the synthetic Compose projects.

## End-to-end data flow

```mermaid
sequenceDiagram
    participant API as FastAPI
    participant DB as Operational database
    participant ETL as Worker
    participant Lake as Local lake
    participant SQL as Reporting database
    API->>DB: Write complaint and audit events
    ETL->>DB: Verify reader and open repeatable-read snapshot
    DB-->>ETL: Projected fields and course aggregates
    ETL->>Lake: Save pseudonymized snapshot and manifest
    ETL->>Lake: Validate, reconcile and pin Silver and Gold versions
    ETL->>SQL: Stage changes and check reconciliation
    SQL->>SQL: Commit tables, release and pointer together
    ETL->>Lake: Promote pending manifest to last
```

## Medallion processing

```mermaid
flowchart TD
  B["Bronze · courses, categories, complaints, events"] --> C["Verify manifest, hashes and row counts"]
  C --> V["Local Spark · normalize and validate"]
  V -->|invalid| Q["Quarantine · reason and keyed identifier"]
  V -->|valid| S["Silver · current entities and audit events"]
  S --> G["Arrow · first resolution, calendar and memberships"]
  G --> D["Gold · six dimensions"]
  G --> F["Gold · two facts and a bridge"]
  D & F --> P["Transactional PostgreSQL release"]
```

PySpark handles transformations. Python and Arrow prepare the model and delta-rs writes versioned tables locally. No cluster is required. Multiple tables commit separately in Delta. The reader-facing consistency boundary is PostgreSQL.

## Airflow

```mermaid
flowchart LR
    T["Manual trigger · qabas_local"] --> R["extract_silver_gold_publish"]
    R --> C["check_release · qa_bi"]
    C --> Y["Demo pointer exists"]
```

The [DAG](../../data-engineering/dags/) is initially paused with no schedule, one active run and two retries. Seed the demo first. The first task holds the source lock through publication. The second checks pointer existence. Full data reconciliation happens inside the publisher.

## Incremental refresh and recovery

```mermaid
flowchart TD
    L[Acquire source lock] --> P{Pending manifest?}
    P -->|No| B[New full snapshot]
    P -->|Already published| Done[Finalize local state]
    P -->|Incomplete| R[Resume first incomplete stage]
    B --> S[Compare keys and fingerprints]
    R --> S
    S --> V{Committed Silver pins, model and Gold versions match?}
    V -->|Yes| U[Reuse committed Gold]
    V -->|No| G[Recompute and merge changed records]
    U & G --> A[Reconcile warehouse keys and fingerprints]
    A -->|Commit| Done
    A -->|Failure| F[Roll back SQL and retain pending batch]
    F -. Retry .-> L
```

The diagram shows the decision points. Recovery skips stages already recorded as complete. A full source read catches changes to old rows even with no reliable update clock. A late event can move the first documented resolution earlier. Keep manifests, Delta versions and HMAC key together. Increment the model version when transformation semantics change. Avoid manual edits or pruning pinned files.
