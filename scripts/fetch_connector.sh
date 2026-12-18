#!/bin/sh
# Additional runtime dependencies for PySpark 3.5.5 / Scala 2.12. Other shared
# dependencies (Hadoop, LZ4, Snappy, SLF4J, jsr305, Spark tags) are bundled by PySpark.
set -eu
dest="${1:-/opt/kafka-jars}"
mkdir -p "$dest"
base=https://repo.maven.apache.org/maven2
for artifact in \
 org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/spark-sql-kafka-0-10_2.12-3.5.5.jar \
 org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/spark-token-provider-kafka-0-10_2.12-3.5.5.jar \
 org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar
do
  curl -fsSL --retry 3 --connect-timeout 15 --max-time 180 "$base/$artifact" -o "$dest/$(basename "$artifact")"
done
(cd "$dest" && sha256sum -c <<'CHECKSUMS'
ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83  commons-pool2-2.11.1.jar
9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6  kafka-clients-3.4.1.jar
26e2ada52ed32d9310960749da074f3bfa9c20354c282303d1bd87b78856814c  spark-sql-kafka-0-10_2.12-3.5.5.jar
475f1ba3d06afef4ab0ddb9e27f0490c07c1f5870212c7f178e7dfbbc433ec1d  spark-token-provider-kafka-0-10_2.12-3.5.5.jar
CHECKSUMS
)
