FROM ghcr.io/astral-sh/uv:0.13.8 AS uv
FROM apache/spark:3.5.10-scala2.12-java17-python3-ubuntu
USER root
COPY --from=uv /uv /usr/local/bin/uv
ARG ICEBERG_VERSION=1.9.2
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG GRAPHFRAMES_VERSION=0.11.0
ADD https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar /opt/spark/jars/iceberg-spark.jar
ADD https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar /opt/spark/jars/iceberg-aws.jar
ADD https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/hadoop-aws.jar
ADD https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar /opt/spark/jars/aws-sdk-v1.jar
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/graphframes/graphframes-spark3_2.12/${GRAPHFRAMES_VERSION}/graphframes-spark3_2.12-${GRAPHFRAMES_VERSION}.jar /opt/spark/jars/graphframes.jar
ADD --chmod=644 https://repo.maven.apache.org/maven2/io/graphframes/graphframes-graphx-spark3_2.12/${GRAPHFRAMES_VERSION}/graphframes-graphx-spark3_2.12-${GRAPHFRAMES_VERSION}.jar /opt/spark/jars/graphframes-graphx.jar

ENV UV_PYTHON_INSTALL_DIR=/opt/uv-python \
    PYSPARK_PYTHON=/opt/skl-venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/skl-venv/bin/python \
    PYTHONPATH=/opt/spark/python:/opt/skl-py4j.zip
WORKDIR /opt/skl
COPY pyproject.toml ./
RUN uv venv --python 3.12.16 /opt/skl-venv \
    && /opt/skl-venv/bin/python -c 'import tomllib; p = tomllib.load(open("pyproject.toml", "rb"))["project"]; print("\n".join([d for d in p["dependencies"] if not d.startswith("pyspark")] + p["optional-dependencies"]["cluster"]))' > /tmp/skl-requirements.txt \
    && uv pip install --no-cache --python /opt/skl-venv/bin/python -r /tmp/skl-requirements.txt \
        "graphframes-py==${GRAPHFRAMES_VERSION}" "numpy==1.26.4" "setuptools==80.9.0" \
    && chmod 644 /opt/spark/jars/iceberg-*.jar /opt/spark/jars/hadoop-aws.jar /opt/spark/jars/aws-sdk-v1.jar
COPY README.md ./
COPY src ./src
COPY configs ./configs
COPY sql/ddl ./sql/ddl
COPY sql/gold ./sql/gold
COPY scripts/kubernetes/spark_entry.py ./
COPY infra/k8s/spark/executor-template.yaml.example ./executor-template.yaml
RUN set -- /opt/spark/python/lib/py4j-*-src.zip; test -f "$1" && ln -s "$1" /opt/skl-py4j.zip
RUN uv pip install --no-cache --no-deps --python /opt/skl-venv/bin/python . \
    && /opt/skl-venv/bin/python -c 'import pyspark; assert pyspark.__version__ == "3.5.10"'
USER 185
