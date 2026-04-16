FROM apache/spark:3.5.5

USER root

RUN mkdir -p /opt/spark/extra-jars && \
    wget -q -P /opt/spark/extra-jars \
      https://jdbc.postgresql.org/download/postgresql-42.7.1.jar && \
    wget -q -P /opt/spark/extra-jars \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    wget -q -P /opt/spark/extra-jars \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Copy script and ensure /opt/spark/work is owned by the spark user
# so the worker can create executor subdirectories inside it
COPY --chown=spark:spark batch_job.py /opt/spark/work/batch_job.py
RUN chmod 775 /opt/spark/work

USER spark
