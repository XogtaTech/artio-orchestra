FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu

COPY --chown=185:185 runtime_images/spark_runner/runner.py /opt/artio-orchestra/spark_runner.py
COPY --chown=185:185 runtime_images/spark_runner/entrypoint.sh /opt/artio-orchestra/spark-runner

USER 185:185
WORKDIR /opt/spark/work-dir
ENTRYPOINT ["/opt/artio-orchestra/spark-runner"]