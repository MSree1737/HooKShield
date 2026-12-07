# syntax=docker/dockerfile:1.7
# ---- build ----------------------------------------------------------------------------
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
# Dependencies first so they are cached until pom.xml changes.
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q dependency:go-offline
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -q package -DskipTests \
 && java -Djarmode=layertools -jar target/hookshield-*.jar extract --destination /layers

# ---- runtime --------------------------------------------------------------------------
# Debian/Ubuntu-based JRE (not Alpine): zstd-jni, used by Kafka compression, ships glibc binaries.
FROM eclipse-temurin:21-jre
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 10001 hookshield \
 && useradd --system --uid 10001 --gid hookshield --home-dir /app --shell /usr/sbin/nologin hookshield
WORKDIR /app
# Spring Boot layers: rarely-changing dependencies first for small image diffs on deploy.
COPY --from=build --chown=hookshield:hookshield /layers/dependencies/ ./
COPY --from=build --chown=hookshield:hookshield /layers/spring-boot-loader/ ./
COPY --from=build --chown=hookshield:hookshield /layers/snapshot-dependencies/ ./
COPY --from=build --chown=hookshield:hookshield /layers/application/ ./
USER hookshield:hookshield

# Container-aware heap: 75% of the cgroup memory limit, leaving room for metaspace, threads,
# direct buffers (Kafka) and the code cache. Exit (and let Docker restart) on OOM instead of limping.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:InitialRAMPercentage=50 -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC -Djava.security.egd=file:/dev/./urandom" \
    SPRING_PROFILES_ACTIVE=prod
EXPOSE 8080 8081

HEALTHCHECK --interval=15s --timeout=5s --start-period=90s --retries=4 \
  CMD curl -fsS http://localhost:8081/actuator/health/readiness || exit 1

# exec so the JVM is PID 1 and receives SIGTERM directly (graceful shutdown).
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS org.springframework.boot.loader.launch.JarLauncher"]
