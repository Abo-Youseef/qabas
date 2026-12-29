CREATE TABLE users(id int PRIMARY KEY, email text, role text);
CREATE TABLE courses(id int PRIMARY KEY, code text, department text, semester text, academic_year text);
CREATE TABLE course_students(course_id int REFERENCES courses, student_id int REFERENCES users, PRIMARY KEY(course_id,student_id));
CREATE TABLE course_admins(course_id int REFERENCES courses, admin_id int REFERENCES users, PRIMARY KEY(course_id,admin_id));
CREATE TABLE categories(id int PRIMARY KEY);
CREATE TABLE complaints(
  id int PRIMARY KEY, user_id int REFERENCES users, course_id int REFERENCES courses,
  created_at timestamp NOT NULL, deleted_at timestamp, due_date timestamp, status text,
  urgency_score int, is_escalated boolean, category_id int REFERENCES categories,
  text text, original_text text, summary text, satisfaction_comment text
);
CREATE TABLE complaint_categories(complaint_id int REFERENCES complaints, category_id int REFERENCES categories,
 PRIMARY KEY(complaint_id,category_id));
CREATE TABLE complaint_history(id int PRIMARY KEY, complaint_id int REFERENCES complaints,
 action_type text, old_value text, new_value text, timestamp timestamp NOT NULL);
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO qa_seed;
GRANT SELECT (id) ON users TO qa_read;
GRANT SELECT (id,user_id,course_id,created_at,deleted_at,due_date,status,urgency_score,is_escalated,category_id) ON complaints TO qa_read;
GRANT SELECT ON course_admins, courses, categories, course_students, complaint_categories, complaint_history TO qa_read;
