# L'image tourne déjà avec l'utilisateur "airflow" : on ne repasse jamais en root.
FROM apache/airflow:2.9.3-python3.11

ENV AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////opt/airflow/state/airflow.db \
    AIRFLOW__CORE__EXECUTOR=SequentialExecutor

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Répertoires créés par "airflow" -> les volumes nommés héritent de ses droits
RUN mkdir -p /opt/airflow/state /opt/airflow/data-lake

COPY --chown=airflow:root entrypoint.sh /opt/airflow/entrypoint.sh

ENTRYPOINT ["/usr/bin/dumb-init", "--"]
CMD ["bash", "/opt/airflow/entrypoint.sh"]
