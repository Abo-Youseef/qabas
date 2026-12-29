# Data and KPI dictionary

## Inventory

The key always starts with source (demo or qabas). Select one source for an analysis. Timestamps are instants in UTC. Calendar keys use Asia/Amman, including the date change at midnight. No real name, contact field, complaint, keyword, note, classification text, raw history value or raw student identifier is a reporting field.

| Table | Grain and business fields |
| --- | --- |
| fact_complaint | One current row per complaint_id. Original created_at, current status, course_id, student_key, urgency, escalation flag, deleted_at, current due_at, earliest valid first_resolved_at, local created_day, due_day and resolved_day. category_set is the ordered membership list used for change detection. |
| fact_complaint_event | One history row per event_id with complaint_id, action, occurred_at and verified from_status / to_status when applicable. Unknown actions map to other. Creation and audit events do not supply a resolution time. |
| bridge_complaint_category | One pair per complaint_id and category_id. Explicit links take priority, then legacy ID, then 0. Duplicate links collapse. A rejected complaint preserves its existing links. |
| dim_course | One course_id, code, department, semester, academic_year, current unique registrations and count of assigned admins. ID 0 is an unassigned legacy course. In demo an assigned admin models an instructor. In live QABAS a course admin is not necessarily a teacher. |
| dim_student | One pseudonym per observed complainant. HMAC-SHA256 uses a local key plus source and purpose. No roster of identifiable students. Pseudonyms still require access controls. |
| dim_date | Every local day from the earliest to latest observed fact date, with month_start. |
| dim_status | Seven stored codes. Pending, classifying, classified, error and in_progress form the open bucket. Resolved and closed stay separate. |
| dim_category and dim_urgency | Category ID and urgency score. ID 0 means unclassified. Urgency 1–5 is valid. Null means pending classification and maps to 0 only in Gold. A supplied 0 or 9 is rejected. |
| releases, current_batch, run_log | Committed pins and table counts, source release pointer, and per-attempt stage metrics. fp is a deterministic business fingerprint. Timestamps and batch IDs used for extraction are excluded. |

Bronze includes the above source fields, the nullable legacy category ID and ordered link array, source, batch_id and extracted_at. Course roster and staffing counts are aggregated in the same transaction. Silver keeps cleaned current entities and events. The snapshot compares all allowed fields. Free-text-only edits are intentionally invisible to the complaint fingerprint. The text_edited audit event can still be counted.

## Measures

The reporting population is the latest committed snapshot per source. Active means deleted_at IS NULL, including resolved and closed complaints. The two fact tables retain soft deletions for reconciliation. Events for deleted cases are excluded from active KPIs through their parent. The demo clock is fixed at 2025-04-01 00:00 UTC. A real snapshot uses its extraction time.

| SQL view | Calculation and interpretation |
| --- | --- |
| v_active | One nondeleted complaint. Use this grain for totals. Joining events or categories first multiplies rows. |
| v_monthly / v_daily | Counts by creation month, course and current status, or local creation day. These are creation cohorts classified by current state, not a historical backlog. |
| v_enrollment | 100 × all active complaints for a course / current distinct course_students rows. Zero enrollment gives NULL. It measures volume per 100 current registrations, never a historical monthly rate or a percentage of unique complainants. |
| v_urgency | Active count by current score, including unclassified 0. |
| v_categories | Distinct active complaint IDs inside each category. Totals across categories can exceed the number of complaints because an ID can belong to more than one. |
| v_service.escalation_pct | 100 × currently escalated active complaints / all active complaints. A null flag contributes only to the denominator. |
| documented_resolutions and mean_first_resolution_hours | Count of active complaints with a valid status_changed into resolved, and mean elapsed hours since creation among those complaints. Include reopened cases with a documented first solution. A bulk close, note or last edit contributes no solution time. No evidence yields NULL for the mean. |
| eligible, excluded, resolved_late, on_time_vs_current_due_pct | Eligible means first resolution at or after creation and current due time at or after creation. Excluded equals active minus eligible. Count late when the first resolution exceeds the deadline. Percentage equals 100 × first resolutions on or before due / eligible, NULL at zero. This compares against the currently recorded deadline. No deadline history is inferred. |
| open_overdue | Current open bucket with a valid recorded deadline strictly before the snapshot clock. A reopened case may also have a historical first solution. |

An invalid time sequence or invalid transition is quarantined with a reason and HMAC key. A missing or pre-creation deadline does not disqualify a complaint from base counts. It only excludes it from deadline calculations. There is no inference of hard deletes. Stale retained rows must be reconciled operationally if the source physically removes records.
