\getenv seed SEED_PASSWORD
\getenv reader READER_PASSWORD
\getenv loader LOADER_PASSWORD
\getenv bi BI_PASSWORD
CREATE ROLE qa_seed LOGIN PASSWORD :'seed';
CREATE ROLE qa_read LOGIN PASSWORD :'reader';
CREATE ROLE qa_load LOGIN PASSWORD :'loader';
CREATE ROLE qa_bi LOGIN PASSWORD :'bi';
ALTER ROLE qa_read SET default_transaction_read_only = on;
ALTER ROLE qa_bi SET default_transaction_read_only = on;
CREATE DATABASE qa_demo;
CREATE DATABASE qa_reporting;
REVOKE ALL ON DATABASE qa_demo,qa_reporting,postgres FROM PUBLIC;
GRANT CONNECT ON DATABASE qa_demo TO qa_read,qa_seed;
GRANT CONNECT,TEMP ON DATABASE qa_reporting TO qa_load;
GRANT CONNECT ON DATABASE qa_reporting TO qa_bi;
\connect qa_demo
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\i /setup/demo.sql
\connect qa_reporting
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\i /setup/reporting.sql
