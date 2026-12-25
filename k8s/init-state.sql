CREATE ROLE airflow LOGIN PASSWORD 'airflow_demo';
CREATE DATABASE airflow OWNER airflow;
CREATE ROLE rivet_state LOGIN CREATEDB PASSWORD 'rivet_state_demo';
CREATE DATABASE rivet_state_k8s_batch OWNER rivet_state;
CREATE DATABASE rivet_state_k8s_mysql_cdc OWNER rivet_state;
CREATE DATABASE rivet_state_k8s_big OWNER rivet_state;
CREATE DATABASE rivet_state_k8s_cdc_pvc OWNER rivet_state;
CREATE DATABASE rivet_state_k8s_cdc_eph OWNER rivet_state;
CREATE DATABASE rivet_state_k8s_cdc_ch OWNER rivet_state;
