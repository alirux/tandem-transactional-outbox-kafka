#!/usr/bin/env bash
#
# Checks that the pages `go get` reads to resolve the Go SDK carry the same go-import tag.
#
# Why: the tag's prefix, the host, is shorter than the module's path, so Go fetches the home page too and
# refuses the import unless both pages carry the same tag (docs/write-side-sdks/LLD-go-sdk.md §2.2). A page
# that differs breaks `go get` for every caller, and nothing else in the build would notice.
#
# An importable package added to the SDK adds its page here.
#
# Usage:
#   tools/check-go-import.sh          # the pages in site/
#   tools/check-go-import.sh <dir>    # another copy of the site, such as site/_build
#
set -euo pipefail

site="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/site}"
pages=(index.html sdks/go/index.html sdks/go/tandem/index.html)

expected=""
status=0
for page in "${pages[@]}"; do
  if [ ! -f "$site/$page" ]; then
    echo "Missing page page:$page" >&2
    status=1
    continue
  fi
  # Go reads the tag in the head only.
  tags="$(sed '/<\/head>/q' "$site/$page" | grep 'name="go-import"' || true)"
  if [ -z "$tags" ] || [ "$(printf '%s\n' "$tags" | wc -l)" -ne 1 ]; then
    echo "The head must hold exactly one go-import tag, on one line page:$page" >&2
    status=1
    continue
  fi
  if [ -z "$expected" ]; then
    expected="$tags"
  elif [ "$tags" != "$expected" ]; then
    printf 'The go-import tag differs from the other pages page:%s\n  expected: %s\n  found:    %s\n' \
      "$page" "$expected" "$tags" >&2
    status=1
  fi
done

if [ "$status" -eq 0 ]; then
  echo "The go-import tag is the same in ${#pages[@]} pages: $expected"
fi
exit "$status"
