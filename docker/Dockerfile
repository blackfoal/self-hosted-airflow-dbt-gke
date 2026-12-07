# Airflow image: providers only. dbt is NOT installed here — dbt tasks run as
# separate KubernetesPodOperator pods using the dbt-project image built by the
# dbt repo's CD pipeline. That split is why a dbt change never rolls the
# scheduler. Build for linux/amd64 (GKE nodes are x86_64).
FROM apache/airflow:3.1.7

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-google==20.0.0 \
    apache-airflow-providers-cncf-kubernetes==10.13.0

COPY plugins/ /opt/airflow/plugins/
