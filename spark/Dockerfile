# Image Spark officielle (l'ancienne apache/spark-py est dépréciée : les tags *-python3
# de apache/spark contiennent PySpark). Elle fournit l'utilisateur non privilégié "spark" (uid 185).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

ARG SPARK_VERSION=3.5.3
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# Connecteur Kafka pour Structured Streaming, téléchargé au build
# (évite de dépendre d'Internet au démarrage avec --packages)
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Le répertoire de checkpoint appartient à "spark" : un volume nommé vide hérite
# de ces droits à sa création, donc le job peut y écrire sans être root.
RUN mkdir -p /checkpoints /opt/spark/jobs /home/spark/.ivy2 \
    && chown -R spark:spark /checkpoints /opt/spark/jobs /home/spark

COPY --chown=spark:spark jobs/ /opt/spark/jobs/

USER spark
ENV HOME=/home/spark

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--conf", "spark.sql.shuffle.partitions=6", \
     "--conf", "spark.sql.session.timeZone=UTC", \
     "/opt/spark/jobs/streaming.py"]
