# tandem-inbox-admin-server

The Admin API of Tandem Inbox with no consumer: a Spring Boot application with
[tandem-inbox-admin](../../libs/tandem-inbox-admin/README.md) and a datasource, shipped as a container image and
an executable jar. It is how a reset or a delete of marks runs while every instance of the consumer is
stopped. Not on Maven Central.

- **Image**: `ghcr.io/alirux/tandem-inbox-admin-server:<version>`, the library's version; the jar is attached to
  the GitHub release of the same tag.
- **Runs on**: Java 25, Spring Boot 4, PostgreSQL. No Kafka, and no MySQL: the image carries no driver for it.
- **Design**: [LLD-admin](../../docs/LLD-admin.md) §4.

## What is inside

| File | Role |
|---|---|
| `TandemInboxAdminServer` | The application; everything else is the module's autoconfiguration. |
| `application.properties` | The API on 8080 and switched on, the probes on 8081, the datasource from `SPRING_DATASOURCE_*`. |
| `Dockerfile` | The image, built from the jar Gradle builds: layered, non root user 10001. |

## How it is used

Configuration, ports, the database user it needs and how to secure it: [The Admin API](../../guide/admin-api.md#3-standalone).

## Build and tests

```bash
./gradlew :tandem-inbox-admin-server:integrationTest   # starts it on PostgreSQL, needs Docker
./gradlew :tandem-inbox-admin-server:bootJar
docker build --build-arg VERSION=0.1.0-SNAPSHOT --tag tandem-inbox-admin-server:local apps/tandem-inbox-admin-server
```

The image is also the server of the command line's end to end test ([tandem-inbox-cli](../tandem-inbox-cli/README.md)).
