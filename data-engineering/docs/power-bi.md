# Optional Power BI Desktop page

Setup guide only. Power BI Desktop has not been validated. Integrated releases use port 55438.

Open Get Data → PostgreSQL database. Use server `127.0.0.1:55432` (large project `127.0.0.1:55435`), database `qa_reporting`, database user `qa_bi`, and the local BI_PASSWORD from data-engineering/.env. Keep credentials in the desktop credential store. Refresh after a successful publication. Do not publish synthetic or user data to Power BI Service.

Use Import. In Power Query apply the same single-source filter to every query before creating relationships. Load v_active as Cases, fact_complaint_event as Events, bridge_complaint_category as Memberships, dim_category as Categories, dim_course as Courses, dim_date as Dates, dim_status as Statuses and dim_urgency as Urgencies. Use v_enrollment, v_categories and v_service as separate ready-made summary tables when you want to match the SQL release. Only use a single source with these single-column relationships.

Use one-to-many, single-direction filters from Courses, Statuses, Urgencies and Dates to Cases on course_id, status, urgency and created_day. Mark Dates[day] as the date column. Add inactive relationships for due_day and resolved_day. Link Cases to Events and Memberships by complaint_id and Categories to Memberships by category_id. For strict active-only event counts, use an inner join to Cases in Power Query before loading Events. Keep fact tables separate. Do not enable both-direction relationships merely to count categories.

```dax
Active complaints = COUNTROWS(Cases)

Escalated % =
DIVIDE(CALCULATE([Active complaints], Cases[escalated] = TRUE()), [Active complaints])

First solution hours =
AVERAGEX(
    FILTER(Cases, NOT ISBLANK(Cases[first_resolved_at])),
    24 * (Cases[first_resolved_at] - Cases[created_at])
)

On time vs current deadline % =
VAR Eligible =
    FILTER(Cases, NOT ISBLANK(Cases[first_resolved_at])
        && NOT ISBLANK(Cases[due_at]) && Cases[due_at] >= Cases[created_at])
RETURN DIVIDE(COUNTROWS(FILTER(Eligible, Cases[first_resolved_at] <= Cases[due_at])), COUNTROWS(Eligible))

Cases by category =
CALCULATE(DISTINCTCOUNT(Memberships[complaint_id]), TREATAS(VALUES(Cases[complaint_id]), Memberships[complaint_id]))
```

Use course and creation-month slicers. Show four cards for active complaints, escalation, first solution hours and on-time rate. Place an open/resolved/closed stacked column chart by month beside a horizontal category chart. Use the lower strip for urgency and current-enrollment rates. Keep enrollment rates disconnected from month filters and label them as current. Show exclusions and release ID in a footer. Compare the unfiltered cards with sql/report.sql. Desktop rendering was not part of the Linux test.
