# Full synthetic benchmark

The generator created 20,000 students, 200 instructors, 500 courses, 100,000 enrollments, 100,000 complaints and 300,000 events. The source check found zero complaints outside their course roster. All four passes completed. The original application database was outside this experiment.

## Current run and previous verified run

| Pass | Current seconds | Previous seconds | Change | CPU seconds | Peak RSS MiB | Lake MiB | Reporting MiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| Initial including seed | 134.970 | 156.019 | -13.5% | 137.34 | 1309.6 | 93.5 | 111.93 |
| Unchanged replay | 53.258 | 113.511 | -53.1% | 59.86 | 1582.4 | 102.58 | 112.01 |
| Changes including simulation | 99.439 | 150.402 | -33.9% | 107.81 | 1861.6 | 139.87 | 112.23 |
| Final replay | 56.818 | 122.370 | -53.6% | 62.54 | 1793.6 | 148.95 | 112.26 |

Stage sums exclude setup, SQL report printing, assertions and idle time. The previous run used the earlier analytics implementation. Both replays now reused committed Gold versions. The publisher converted only changed rows for staging. Cache state, temporary disk performance and concurrent work varied, so the difference between individual observations cannot establish a general speedup.

## Reconciliation

| Pass | Facts | Unique complaint IDs | Active | Events | Added cases | Updated cases | Added events | Rejected |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Initial including seed | 100,000 | 100,000 | 100,000 | 300,000 | 100000 | 0 | 300000 | 0 |
| Unchanged replay | 100,000 | 100,000 | 100,000 | 300,000 | 0 | 0 | 0 | 0 |
| Changes including simulation | 100,001 | 100,001 | 100,000 | 300,005 | 1 | 4 | 5 | 0 |
| Final replay | 100,001 | 100,001 | 100,000 | 300,005 | 0 | 0 | 0 | 0 |

The benchmark checked count against distinct complaint IDs on each release. There were zero duplicate complaint keys. Event keys are constrained by the warehouse primary key. One case was inserted and one was soft-deleted. Three source complaints changed. An additional fact changed when an earlier event moved case 1 from 12 to 6 hours to first resolution. Both replays retained Silver and Gold versions and wrote no business changes. Invalid input was tested separately in the small fixture.

## Measured stages

| Pass | Stage | Wall s | CPU s | Peak RSS MiB | Input rows¹ | Added | Updated | Rejected |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Initial including seed | seed | 7.676 | 2.16 | 100.3 | 520,700 | 520,700 | 0 | 0 |
| Initial including seed | bronze | 2.134 | 1.43 | 123.9 | 400,506 | 400,506 | 0 | 0 |
| Initial including seed | silver | 54.386 | 72.23 | 1124.3 | 400,506 | 400,506 | 0 | 0 |
| Initial including seed | gold | 26.946 | 27.73 | 1309.6 | 400,506 | 528,714 | 0 | 0 |
| Initial including seed | publish | 43.828 | 33.79 | 1306.4 | 528,714 | 528,714 | 0 | 0 |
| Unchanged replay | bronze | 2.236 | 1.53 | 1194.3 | 400,506 | 400,506 | 0 | 0 |
| Unchanged replay | silver | 43.026 | 53.26 | 1582.4 | 400,506 | 0 | 0 | 0 |
| Unchanged replay | gold | 0.021 | 0.03 | 1444.9 | 0 | 0 | 0 | 0 |
| Unchanged replay | publish | 7.975 | 5.04 | 1569.9 | 528,714 | 0 | 0 | 0 |
| Changes including simulation | simulate | 0.081 | 0.02 | 1439.9 | 0 | 6 | 3 | 0 |
| Changes including simulation | bronze | 3.615 | 2.40 | 1443.3 | 400,512 | 400,512 | 0 | 0 |
| Changes including simulation | silver | 52.395 | 62.72 | 1804.4 | 400,512 | 6 | 3 | 0 |
| Changes including simulation | gold | 36.632 | 38.18 | 1861.6 | 400,512 | 7 | 4 | 0 |
| Changes including simulation | publish | 6.716 | 4.49 | 1769.1 | 528,721 | 7 | 4 | 0 |
| Final replay | bronze | 2.517 | 1.54 | 1621.6 | 400,512 | 400,512 | 0 | 0 |
| Final replay | silver | 48.093 | 56.86 | 1792.2 | 400,512 | 0 | 0 | 0 |
| Final replay | gold | 0.015 | 0.01 | 1646.4 | 0 | 0 | 0 | 0 |
| Final replay | publish | 6.193 | 4.13 | 1793.6 | 528,721 | 0 | 0 | 0 |

¹ Stage counters have different grains. Seed counts entities and enrollments, Bronze counts four projected datasets, Gold and publish include dimensions and memberships. A reused Gold stage has zero input. Simulation writes changes directly.

### Extraction inside Bronze

| Pass | Snapshot s | Arrow conversion and write s |
|---|---:|---:|
| Initial including seed | 2.1256 | 0.6313 |
| Unchanged replay | 2.2298 | 0.6371 |
| Changes including simulation | 3.6072 | 1.0567 |
| Final replay | 2.5104 | 0.679 |

Extraction streams into Parquet. Snapshot time includes the Arrow work and file checksums. Bronze also covers manifest finalization. These times overlap. A standalone SQL-only timer was not recorded.

## Environment and reproduction

Linux, two CPU quota, 8 GiB memory limit, Spark local[2], Python 3.12 and PostgreSQL 16.8 in Docker with temporary memory-backed storage. The worker ran on the Linux host. CPU seconds and 200 ms RSS samples cover Python and child processes including the JVM. They exclude PostgreSQL and the Docker engine. Shared pages can be counted twice and short peaks may be missed. Lake size accumulates across batches. These figures do not predict Windows or production performance.

Run `./data-engineering/run.ps1 benchmark` in a fresh large project. See [benchmark assertions](../../data-engineering/src/qabas_local/benchmark.py) and test coverage.
