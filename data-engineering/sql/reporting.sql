CREATE TABLE dim_course(source text, course_id int, code text, department text, semester text,
 academic_year text, instructors int, enrolled int CHECK(enrolled>=0), fp text NOT NULL, PRIMARY KEY(source,course_id));
CREATE TABLE dim_student(source text, student_key text, fp text NOT NULL, PRIMARY KEY(source,student_key));
CREATE TABLE dim_status(source text, status text, bucket text NOT NULL, fp text NOT NULL, PRIMARY KEY(source,status));
CREATE TABLE dim_urgency(source text, urgency int CHECK(urgency BETWEEN 0 AND 5), fp text NOT NULL, PRIMARY KEY(source,urgency));
CREATE TABLE dim_category(source text, category_id int, fp text NOT NULL, PRIMARY KEY(source,category_id));
CREATE TABLE dim_date(source text, day date, month_start date NOT NULL, fp text NOT NULL, PRIMARY KEY(source,day));
CREATE TABLE fact_complaint(
 source text, complaint_id int, course_id int NOT NULL, student_key text NOT NULL, status text NOT NULL, urgency int NOT NULL,
 created_at timestamptz NOT NULL, deleted_at timestamptz, due_at timestamptz, first_resolved_at timestamptz,
 created_day date NOT NULL, due_day date, resolved_day date, escalated boolean, category_set text NOT NULL,
 fp text NOT NULL, PRIMARY KEY(source,complaint_id),
 FOREIGN KEY(source,course_id) REFERENCES dim_course, FOREIGN KEY(source,student_key) REFERENCES dim_student,
 FOREIGN KEY(source,status) REFERENCES dim_status, FOREIGN KEY(source,urgency) REFERENCES dim_urgency,
 FOREIGN KEY(source,created_day) REFERENCES dim_date, FOREIGN KEY(source,due_day) REFERENCES dim_date,
 FOREIGN KEY(source,resolved_day) REFERENCES dim_date);
CREATE TABLE fact_complaint_event(
 source text, event_id int, complaint_id int NOT NULL, action text NOT NULL, occurred_at timestamptz NOT NULL,
 from_status text, to_status text, fp text NOT NULL, PRIMARY KEY(source,event_id),
 FOREIGN KEY(source,complaint_id) REFERENCES fact_complaint,
 FOREIGN KEY(source,from_status) REFERENCES dim_status, FOREIGN KEY(source,to_status) REFERENCES dim_status);
CREATE TABLE bridge_complaint_category(
 source text, complaint_id int, category_id int, fp text NOT NULL, PRIMARY KEY(source,complaint_id,category_id),
 FOREIGN KEY(source,complaint_id) REFERENCES fact_complaint, FOREIGN KEY(source,category_id) REFERENCES dim_category);
CREATE TABLE releases(source text, batch_id uuid, published_at timestamptz DEFAULT clock_timestamp(),
 as_of timestamptz NOT NULL, versions jsonb NOT NULL, stats jsonb NOT NULL, PRIMARY KEY(source,batch_id));
CREATE TABLE current_batch(source text PRIMARY KEY, batch_id uuid NOT NULL, FOREIGN KEY(source,batch_id) REFERENCES releases);
CREATE TABLE run_log(run_id uuid, source text, batch_id uuid, stage text, started_at timestamptz,
 finished_at timestamptz, rows_read bigint, added bigint, updated bigint, soft_deleted bigint, rejected bigint,
 state text, PRIMARY KEY(run_id,stage));
GRANT SELECT,INSERT,UPDATE ON ALL TABLES IN SCHEMA public TO qa_load;
GRANT DELETE ON bridge_complaint_category TO qa_load;
GRANT SELECT ON dim_course,dim_student,dim_status,dim_urgency,dim_category,dim_date,
 fact_complaint,fact_complaint_event,bridge_complaint_category,current_batch TO qa_bi;
CREATE VIEW v_active AS
 SELECT f.*, s.bucket, c.code, d.month_start, r.as_of
 FROM fact_complaint f JOIN dim_status s USING(source,status)
 JOIN dim_course c USING(source,course_id) JOIN dim_date d ON d.source=f.source AND d.day=f.created_day
 JOIN current_batch b ON b.source=f.source JOIN releases r ON (r.source,r.batch_id)=(b.source,b.batch_id)
 WHERE f.deleted_at IS NULL;
CREATE VIEW v_monthly AS SELECT source,month_start,course_id,code,bucket,status,count(*) AS complaints
 FROM v_active GROUP BY 1,2,3,4,5,6;
GRANT SELECT ON v_active,v_monthly TO qa_bi;
CREATE VIEW v_enrollment AS
 SELECT c.source,c.course_id,c.code,c.enrolled,c.instructors,count(f.complaint_id) complaints,
 round(100.0*count(f.complaint_id)/nullif(c.enrolled,0),2) AS per_100_current_enrollments
 FROM dim_course c LEFT JOIN v_active f USING(source,course_id) GROUP BY 1,2,3,4,5;
CREATE VIEW v_categories AS
 SELECT b.source,b.category_id,count(DISTINCT b.complaint_id) AS complaints
 FROM bridge_complaint_category b JOIN v_active a USING(source,complaint_id) GROUP BY 1,2;
CREATE VIEW v_urgency AS SELECT source,urgency,count(*) complaints FROM v_active GROUP BY 1,2;
CREATE VIEW v_service AS
 SELECT source,count(*) active,
 count(*) FILTER(WHERE bucket='open') AS open_count,
 count(*) FILTER(WHERE bucket='resolved') AS resolved,
 count(*) FILTER(WHERE bucket='closed') AS closed,
 count(*) FILTER(WHERE escalated) AS escalated,
 round(100.0*count(*) FILTER(WHERE escalated)/nullif(count(*),0),2) escalation_pct,
 count(first_resolved_at) documented_resolutions,
 round(avg(extract(epoch FROM first_resolved_at-created_at)/3600),2) mean_first_resolution_hours,
 count(*) FILTER(WHERE bucket='open' AND due_at>=created_at AND due_at<as_of) open_overdue,
 count(*) FILTER(WHERE eligible) eligible,
 count(*) FILTER(WHERE NOT eligible) excluded,
 count(*) FILTER(WHERE eligible AND first_resolved_at>due_at) resolved_late,
 round(100.0*count(*) FILTER(WHERE eligible AND first_resolved_at<=due_at)
       /nullif(count(*) FILTER(WHERE eligible),0),2) on_time_vs_current_due_pct
 FROM (SELECT *,first_resolved_at IS NOT NULL AND due_at IS NOT NULL AND due_at>=created_at AS eligible
       FROM v_active) a GROUP BY 1;
CREATE VIEW v_daily AS SELECT source,created_day,count(*) complaints FROM v_active GROUP BY 1,2;
GRANT SELECT ON v_categories,v_urgency,v_service,v_enrollment,v_daily TO qa_bi;
