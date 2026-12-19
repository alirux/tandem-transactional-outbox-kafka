#!/usr/bin/env bash
# run.sh <out dir> [phase seconds]: one run of MixedRelay.java, then check.py on its deliveries. About 3.5 minutes at
# the default 40 s phases. Needs Docker and a JDK 17 or later; its containers are removed at the end, and ports 19092,
# 19432 and 19081 to 19184 must be free.
#
# The older relay is the one the repository builds on its pinned release (tandemPin, 1.0.0 for the archived runs), the
# newer one is built on the working tree.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd); repo=$(cd "$here/../../.." && pwd)
mkdir -p "$1"; out=$(cd "$1" && pwd); seconds=${2:-40}; pg=mixed-relay-pg; kafka=mixed-relay-kafka
(cd "$repo" && ./gradlew -q :tandem-relay:bootJar :tandem-relay:pinnedBootJar :tandem-relay:pinnedBaseline)
old=$(ls "$repo"/apps/tandem-relay/build/libs/*.jar | grep -v worktree); new=$(ls "$repo"/apps/tandem-relay/build/libs/*-worktree.jar)
rm -rf "$out/lib"; unzip -qoj "$old" 'BOOT-INF/lib/*' -d "$out/lib"
cat > "$out/logback.xml" <<'XML'
<configuration><appender name="E" class="ch.qos.logback.core.ConsoleAppender"><target>System.err</target>
<encoder><pattern>%d %-5level %logger{1} %msg%n</pattern></encoder></appender>
<root level="WARN"><appender-ref ref="E"/></root></configuration>
XML
trap 'docker rm -f $pg $kafka >/dev/null 2>&1 || true' EXIT
docker run -d --name $pg -e POSTGRES_USER=tandem -e POSTGRES_PASSWORD=tandem -e POSTGRES_DB=tandem \
  -p 127.0.0.1:19432:5432 postgres:16-alpine >/dev/null
docker run -d --name $kafka -p 127.0.0.1:19092:19092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:19092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:19092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  apache/kafka:3.9.1 >/dev/null
sql=(docker exec -i $pg psql -h 127.0.0.1 -U tandem -d tandem -q -v ON_ERROR_STOP=1)
for _ in $(seq 60); do "${sql[@]}" -c 'select 1' >/dev/null 2>&1 && break; sleep 0.5; done
"${sql[@]}" < "$repo/apps/tandem-relay/build/pinned-schema/tandem/schema/postgres/tandem-baseline.sql"
java -Dlogback.configurationFile="$out/logback.xml" -cp "$out/lib/*" "$here/MixedRelay.java" "$old" "$new" \
  jdbc:postgresql://localhost:19432/tandem localhost:19092 $kafka "$out" "$seconds" | tee "$out/run.log"
python3 "$here/check.py" "$out"
