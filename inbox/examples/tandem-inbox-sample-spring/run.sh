#!/usr/bin/env bash
# Runs the Tandem Inbox Spring sample application (requires Docker).
#
# Usage (from any directory):
#   examples/tandem-inbox-sample-spring/run.sh
#   ./run.sh            (when inside examples/tandem-inbox-sample-spring/)
#   run.sh --live       orders without end and the Admin API server, to try tandem-inbox-cli
#
# The script navigates to the project root automatically so that Gradle can find the build
# regardless of where you call it from.
set -euo pipefail

# The project root is the nearest directory above this script that holds settings.gradle.kts.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
until [[ -f "$ROOT/settings.gradle.kts" ]]; do
    [[ "$ROOT" != / ]] || { echo "Cannot find settings.gradle.kts above this script" >&2; exit 1; }
    ROOT="$(dirname "$ROOT")"
done

cd "$ROOT"
if [[ "${1:-}" == --live ]]; then
    # The standalone Admin API server of this commit, as the image the live mode starts.
    ./gradlew -q :tandem-inbox-admin-server:bootJar
    docker build -q --build-arg VERSION=0.1.0-SNAPSHOT --tag tandem-inbox-admin-server:local \
        apps/tandem-inbox-admin-server >/dev/null
    exec ./gradlew -q :tandem-inbox-sample-spring:run --console=plain --args=--live
fi
./gradlew :tandem-inbox-sample-spring:run --console=plain
