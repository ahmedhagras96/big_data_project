# The notebook driver and the Spark services use the same pinned Spark distribution.
ARG SPARK_IMAGE=apache/spark:3.5.10-scala2.12-java17-python3-ubuntu
FROM ${SPARK_IMAGE}

USER root

# Jupyter is the only extra notebook dependency in this starter environment.
RUN apt-get update \
    && apt-get install -y --no-install-recommends python3-pip \
    && python3 -m pip install --no-cache-dir jupyterlab==4.6.7 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace/project
EXPOSE 8888
