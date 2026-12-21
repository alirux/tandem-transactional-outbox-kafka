# The tandem-inbox-admin-server image (docs/LLD-admin.md section 4). It packages the jar Gradle built and compiles
# nothing, so the image and the jar attached to a release are the same bits. The build context is this directory;
# .dockerignore lets the jar in and nothing else.
#
#   ./gradlew :tandem-inbox-admin-server:bootJar
#   docker build --build-arg VERSION=0.1.0-SNAPSHOT --tag tandem-inbox-admin-server:local apps/tandem-inbox-admin-server

# Extraction runs on the build platform: the layers are the same on every architecture.
FROM --platform=$BUILDPLATFORM eclipse-temurin:25-jre AS extract
WORKDIR /build
COPY build/libs/tandem-inbox-admin-server.jar application.jar
# Boot's tools jar mode splits the jar into layers that cache independently; the second extraction unpacks the
# application layer as plain files, where the jar keeps its licence.
RUN java -Djarmode=tools -jar application.jar extract --layers --destination layers \
    && java -Djarmode=tools -jar application.jar extract --launcher --layers application --destination unpacked

FROM eclipse-temurin:25-jre
ARG VERSION=unknown
LABEL org.opencontainers.image.title="tandem-inbox-admin-server" \
      org.opencontainers.image.description="The Tandem Inbox Admin API with no consumer: the operations on the marks of a PostgreSQL database" \
      org.opencontainers.image.source="https://github.com/alirux/tandem-transactional-outbox-kafka" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="${VERSION}"

# A user of its own with a fixed, numeric id: Kubernetes' runAsNonRoot can verify a number, not a name.
RUN groupadd --system --gid 10001 tandem \
    && useradd --system --uid 10001 --gid tandem --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin tandem

WORKDIR /app
COPY --from=extract /build/layers/dependencies/ ./
COPY --from=extract /build/layers/spring-boot-loader/ ./
COPY --from=extract /build/layers/snapshot-dependencies/ ./
COPY --from=extract /build/layers/application/ ./
COPY LICENSE /licenses/LICENSE

USER 10001:10001
# 8080 serves the Admin API, 8081 the health probes.
EXPOSE 8080 8081
# The heap follows the container's memory limit. Replace or extend it with the same variable.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
# Exec form: the JVM is the container's first process and receives SIGTERM itself.
ENTRYPOINT ["java", "-jar", "application.jar"]
