# Kubernetes live check

`k8s/run.sh` builds the image (provider from this checkout, rivet-cli), starts a kind cluster, installs the official Airflow chart with the KubernetesExecutor (every task is its own pod), PostgreSQL (source and rivet state), MinIO and ClickHouse, and runs the DAGs in `k8s/dags`:

- batch twice (the second run reads only the changed rows);
- a 4-million-row export and load with a pod killed in the middle of the extract and of the load;
- PostgreSQL CDC on a pod with no `state_dir`, the pod killed in the middle of the drain and of the load; MySQL CDC on a pod with no volume (the run after the lost checkpoint file is refused with `RIVET_SOURCE_CDC_CHECKPOINT_INVALID`); CDC with `state_dir` on a persistent volume. CDC on a pod is allowed for every engine; SQL Server, MongoDB and Oracle were not run here.

Needs docker, kind, kubectl, helm, and `pip install pyarrow boto3`. CI: `.github/workflows/k8s.yml` (on changes under `k8s/`, or on demand).
