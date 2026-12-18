FROM python:3.11-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_LOCAL_IP=127.0.0.1
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless ca-certificates curl && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY scripts/fetch_connector.sh /tmp/fetch_connector.sh
RUN sh /tmp/fetch_connector.sh /opt/kafka-jars && rm /tmp/fetch_connector.sh
COPY ruangsuhu ./ruangsuhu
COPY data ./data
COPY tests ./tests
CMD ["python", "-m", "ruangsuhu.api"]
