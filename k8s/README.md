# Kubernetes live check

`k8s/run.sh` builds the image (provider from this checkout, rivet-cli), starts a kind cluster, installs the official Airflow chart with the KubernetesExecutor (every task is its own pod), PostgreSQL (source and rivet state), MinIO and ClickHouse, and runs the DAGs in `k8s/dags`:

- batch twice (the second run reads only the changed rows);
- a 4-million-row export and load with a pod killed in the middle of the extract and of the load;
- CDC on a pod (refused), CDC with `state_dir` on a persistent volume, and PostgreSQL CDC with `state_dir` on the pod's own disk.

Needs docker, kind, kubectl, helm, and `pip install pyarrow boto3`. CI: `.github/workflows/k8s.yml` (on changes under `k8s/`, or on demand).
