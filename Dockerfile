FROM flink:1.20.2-scala_2.12-java17 AS runtime
ADD --chmod=0644 --checksum=sha256:1086f3eee73d727e234860fcd03adafc0d76f2fc70a25d39c36427693fff749d https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/kafka.jar
ADD --chmod=0644 --checksum=sha256:157963d60ae66d607e09466e8c0cdf8087e9cb20d0159899ffca96bca2528460 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.7/postgresql-42.7.7.jar /opt/flink/lib/postgresql.jar

FROM maven:3.8-openjdk-17 AS build
COPY --from=runtime /opt/flink/lib/ /flink-lib/
COPY src/ /src/
RUN javac -encoding UTF-8 -cp '/flink-lib/*' -d /classes /src/main/java/lab/*.java && \
    jar --create --file /sales.jar --main-class lab.SalesJob -C /classes .

FROM runtime
COPY --from=build /sales.jar /opt/flink/usrlib/sales.jar
