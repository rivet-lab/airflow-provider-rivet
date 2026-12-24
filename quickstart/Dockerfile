# The official Airflow image plus the rivet binary (rivet-cli) and this provider, under Airflow's constraints.
# Built with the repository root as the context (the compose files say so): PROVIDER=<version> installs that release from
# PyPI (the default), PROVIDER=local installs the provider from this checkout.
ARG AIRFLOW_VERSION=2.10.5
FROM apache/airflow:${AIRFLOW_VERSION}
ARG AIRFLOW_VERSION
ARG RIVET_VERSION=0.34.0
ARG PROVIDER=0.4.0
COPY --chown=airflow:root pyproject.toml README.md LICENSE /tmp/provider/
COPY --chown=airflow:root airflow_provider_rivet /tmp/provider/airflow_provider_rivet
RUN PY=$(python -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")') \
 && if [ "${PROVIDER}" = local ]; then SPEC=/tmp/provider; else SPEC="airflow-provider-rivet==${PROVIDER}"; fi \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "rivet-cli==${RIVET_VERSION}" "${SPEC}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt" \
 && rm -rf /tmp/provider \
 && rivet --version && python -c "import airflow_provider_rivet as p; print('airflow-provider-rivet', p.__version__)"
