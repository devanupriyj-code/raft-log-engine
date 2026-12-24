# Stage 1: Build runnable fat JAR with Maven & JDK 21
FROM maven:3.9.9-eclipse-temurin-21 AS builder
WORKDIR /workspace

COPY pom.xml .
COPY storage/pom.xml storage/pom.xml
COPY raft/pom.xml raft/pom.xml
COPY transport/pom.xml transport/pom.xml
COPY broker/pom.xml broker/pom.xml
COPY chaos/pom.xml chaos/pom.xml
COPY bench/pom.xml bench/pom.xml

COPY storage/src storage/src
COPY raft/src raft/src
COPY transport/src transport/src
COPY broker/src broker/src

RUN mvn -B -pl broker -am -DskipTests package

# Stage 2: Minimal JRE 21 runtime image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=builder /workspace/broker/target/raft-node-server.jar /app/raft-node-server.jar

VOLUME ["/data"]
EXPOSE 7001 8080

ENTRYPOINT ["java", "-Xms64m", "-Xmx256m", "-jar", "/app/raft-node-server.jar"]
