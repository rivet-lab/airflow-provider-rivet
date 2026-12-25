CREATE ROLE airflow LOGIN PASSWORD 'airflow_demo';
CREATE DATABASE airflow OWNER airflow;
CREATE ROLE rivet_state LOGIN CREATEDB PASSWORD 'rivet_state_demo';
