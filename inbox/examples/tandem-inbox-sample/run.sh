#!/usr/bin/env bash
# Runs the Tandem Inbox sample application (requires Docker).
#
# Usage (from any directory):
#   examples/tandem-inbox-sample/run.sh
#   ./run.sh            (when inside examples/tandem-inbox-sample/)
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
./gradlew :tandem-inbox-sample:run --console=plain
