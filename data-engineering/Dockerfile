FROM eclipse-temurin:21.0.8_9-jre-jammy AS jre
FROM python:3.12.11-slim-bookworm AS runtime
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk PATH="/opt/java/openjdk/bin:${PATH}" \
    PYTHONPATH=/app/src SPARK_LOCAL_IP=127.0.0.1 TZ=UTC \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    TOKIO_WORKER_THREADS=2 RAYON_NUM_THREADS=2 LAKE=/lake
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && pip check
COPY --chown=50100:50100 . .
RUN useradd --uid 50100 --create-home runner && mkdir -p /lake /airflow && chown runner:runner /lake /airflow
USER runner
ENTRYPOINT ["python","-m","qabas_local"]

FROM runtime AS orchestrator
USER root
RUN pip install --no-cache-dir apache-airflow==2.11.0 -r requirements.txt && pip check
ENV AIRFLOW_HOME=/airflow AIRFLOW__CORE__DAGS_FOLDER=/app/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__EXECUTOR=SequentialExecutor \
    AIRFLOW__CORE__PARALLELISM=1 AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
USER runner
ENTRYPOINT ["/bin/sh","-ec"]
CMD ["airflow db migrate && exec airflow scheduler"]
