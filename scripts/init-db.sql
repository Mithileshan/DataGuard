-- Dedicated Airflow metadata database in the same PostgreSQL instance.
-- DataGuard application tables are created by migrations/001_init.sql in the dataguard database.
CREATE DATABASE dataguard_airflow OWNER dataguard;
