# Source contract and dimensional model

## Operational schema

Analytics-relevant subset of the SQLModel definitions. The displayed roles share one user table.

```mermaid
erDiagram
    users ||--o{ course_students : enrolls
    courses ||--o{ course_students : includes
    users ||--o{ course_admins : administers
    courses ||--o{ course_admins : assigns
    users ||--o{ complaints : submits
    courses o|--o{ complaints : concerns
    urgency_levels o|--o{ complaints : referenced
    categories o|--o{ complaints : legacy
    complaints ||--o{ complaint_categories : has
    categories ||--o{ complaint_categories : labels
    complaints ||--o{ complaint_history : records
    users ||--o{ complaint_history : acts
```

## Source to target

| Operational fields | Reporting transformation |
|---|---|
| complaints.user_id joined to users.id | Keyed SHA-256 HMAC scoped to source and purpose. dim_student represents observed submitters. No roster of personal details. |
| courses.id, code, department, semester, academic_year | Current dim_course attributes. Null course assignment uses the unknown course member. |
| course_students.student_id, course_admins.admin_id grouped by course_id | Count distinct current registrations and assigned admins. The latter is an instructor proxy. No individual instructor dimension. |
| complaints.id, status, is_escalated, deleted_at | Current fact, status bucket and active filter. Seven accepted status codes. Soft-deleted facts stay available. |
| complaints.urgency_score | Score 1–5. Null becomes unknown 0 in Gold. A supplied out-of-range score is invalid. The urgency_id foreign key is independent. |
| complaint_categories and complaints.category_id | Distinct link set, then legacy fallback, then unclassified member. Count distinct complaints per category. |
| complaint_history.id, complaint_id, action_type, timestamp, old_value, new_value | Event key, parent, action, occurrence and recognized transitions. Only a documented status_changed into resolved establishes a first resolution. No history text in the lake. |
| created_at, due_date, deleted_at and history timestamp | Interpret naive values using the configured source zone. Store UTC instants. Build calendar days in Asia/Amman. |

See the [projection](../../data-engineering/src/qabas_local/extract.py), grants and [KPI dictionary](../../data-engineering/docs/dictionary.md).

## Reporting model

```mermaid
erDiagram
    dim_course ||--o{ fact_complaint : course_id
    dim_student ||--o{ fact_complaint : student_key
    dim_status ||--o{ fact_complaint : status
    dim_urgency ||--o{ fact_complaint : urgency
    dim_date ||--o{ fact_complaint : created_day
    dim_date o|--o{ fact_complaint : due_day
    dim_date o|--o{ fact_complaint : resolved_day
    fact_complaint ||--o{ fact_complaint_event : complaint_id
    fact_complaint ||--o{ bridge_complaint_category : complaint_id
    dim_category ||--o{ bridge_complaint_category : category_id
    fact_complaint {
        text source PK
        int complaint_id PK
        text student_key FK
        int course_id FK
        text status FK
        int urgency FK
        timestamptz first_resolved_at
        timestamptz deleted_at
    }
    fact_complaint_event {
        text source PK
        int event_id PK
        int complaint_id FK
        text action
        timestamptz occurred_at
    }
    bridge_complaint_category {
        text source PK
        int complaint_id PK
        int category_id PK
    }
```

Every join includes source. Most keys retain the source business ID. The student key is pseudonymous and stable while the key material stays fixed. Dimensions describe the current state. The complaint fact holds one current case, the event fact one recorded action and the bridge one membership. Aggregate facts before joining them to avoid multiplying rows. Current deadlines and rosters cannot reconstruct earlier service commitments or enrollment.
