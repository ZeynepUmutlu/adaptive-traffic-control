# Spark Structured Streaming isi: trafik-ham -> trafik-metrikleri
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
# Surumler Spark 3.5 ile uyumlu olacak sekilde sabit (pyarrow 19+ ve pandas 3 bu Spark ile calismiyor)
RUN pip install --no-cache-dir pyyaml==6.0.2 pandas==2.2.3 pyarrow==18.1.0

# Kafka baglanti paketi build sirasinda bir kez indirilir; calisirken internet gerekmez
ENV KAFKA_PKG=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    IVY_DIR=/opt/ivy
COPY resolve_packages.py /opt/job/resolve_packages.py
RUN /opt/spark/bin/spark-submit --conf spark.jars.ivy=${IVY_DIR} --packages ${KAFKA_PKG} \
        /opt/job/resolve_packages.py \
    && chown -R spark:spark ${IVY_DIR}

COPY metrics_job.py /opt/job/metrics_job.py

USER spark
WORKDIR /app
ENV CONFIG_DIR=/app/config PYTHONUNBUFFERED=1

CMD ["/bin/bash", "-c", "exec /opt/spark/bin/spark-submit --master \"local[${SPARK_CORES:-2}]\" --driver-memory \"${SPARK_DRIVER_MEMORY:-1g}\" --driver-java-options '--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true' --conf spark.ui.enabled=false --conf spark.jars.ivy=${IVY_DIR} --packages ${KAFKA_PKG} /opt/job/metrics_job.py"]
