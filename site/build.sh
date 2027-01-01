#!/usr/bin/env bash
#
# Assembles the publishable site into site/_build.
#
# The HTML lives here; the images do not. Every picture the site shows is already in docs/ and is
# referenced from the README as well, so it is copied in at build time rather than duplicated into
# the repository twice — a second copy would drift the first time a diagram is redrawn.
#
# Usage:
#   ./site/build.sh                     # assemble into site/_build
#   python3 -m http.server -d site/_build 8000   # then open http://localhost:8000
#
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
src="$repo_root/site"
out="$src/_build"

rm -rf "$out"
mkdir -p "$out/assets"

# HTML, CSS and the domain marker — everything except this script and a previous build.
(cd "$src" && find . -type f \
    ! -name build.sh \
    ! -path './_build/*' \
    -exec rsync -R {} "$out/" \;)

# Images, single-sourced from docs/ and renamed to site-local names.
cp "$repo_root/docs/tandem-logo-blackbg-shade.png" "$out/assets/logo.png"
cp "$repo_root/docs/tandem-favicon.png"            "$out/assets/favicon.png"
cp "$repo_root/docs/tandem-architecture.svg"       "$out/assets/architecture.svg"
cp "$repo_root/docs/tandem-cli-status-watch.png"   "$out/assets/cli-status-watch.png"
cp "$repo_root/docs/tandem-metrics-dashboard.png"  "$out/assets/metrics-dashboard.png"
cp "$repo_root/docs/tandem-social-preview.png"     "$out/assets/social-preview.png"
cp "$repo_root/docs/tandem-benchmark-latency.svg"   "$out/assets/benchmark-latency.svg"

# The logo of the Go SDK, single-sourced from its own docs/, where its README uses it.
cp "$repo_root/sdks/go/docs/tandem-go-logo.svg" "$out/assets/go-logo.svg"

# The inbox's overhead chart, single-sourced from its guide, where it is drawn on white. The site is dark,
# so its palette is mapped to the site's at copy time, and the guide's scenario names become plain words.
sed -e 's/#FFFFFF/#0D1119/g' -e 's/#1B2430/#E6EDF7/g' -e 's/#5A6678/#9AA7BF/g' \
    -e 's/#E3E8EF/#212B3B/g' -e 's/#8793A6/#5B6A85/g' -e 's/#F2F5F9/#141A25/g' \
    -e 's/#7A8799/#7E8CA8/g' -e 's/#0072B2/#3987E5/g' \
    -e 's/ (I1)</</' -e 's/>baseline (no inbox)</>without the inbox</' -e 's/>baseline</>without</' \
    -e 's/>inline, observed</>inbox with metrics and traces</' -e 's/>inline</>inbox</' -e 's/>observed</>with metrics</' \
    "$repo_root/inbox/guide/assets/benchmark/overhead.svg" > "$out/assets/inbox-benchmark-overhead.svg"

# The chain, single-sourced from the inbox's docs/. The site is dark whatever the reader's system says, so
# the image takes its dark palette always.
sed 's/@media (prefers-color-scheme: dark)/@media all/' "$repo_root/inbox/docs/tandem-flow.svg" > "$out/assets/chain.svg"

# The inbox section, which lives next to the contract whose problem pages it holds.
cp -R "$repo_root/inbox/site-section/inbox" "$out/"
cp -R "$repo_root/inbox/site-section/assets/." "$out/assets/"

echo "Built $(find "$out" -type f | wc -l | tr -d ' ') files into $out"
