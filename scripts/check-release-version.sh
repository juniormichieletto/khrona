#!/usr/bin/env bash
set -euo pipefail

TAG="${1:-${GITHUB_REF_NAME:-}}"

# Extract releaseVersion default from build.gradle.kts
VERSION=$(sed -n 's/.*releaseVersion = providers.gradleProperty("releaseVersion").orElse("\([^"]*\)").*/\1/p' build.gradle.kts | head -n 1)
if [ -z "$VERSION" ]; then
  echo "Error: Could not extract releaseVersion from build.gradle.kts" >&2
  exit 1
fi

echo "Checking release version consistency for version: $VERSION"

# 1. Validate optional Git tag matches v<VERSION>
if [ -n "$TAG" ]; then
  EXPECTED_TAG="v$VERSION"
  if [ "$TAG" != "$EXPECTED_TAG" ]; then
    echo "Error: Tag '$TAG' does not match build.gradle.kts version '$VERSION' (expected '$EXPECTED_TAG')" >&2
    exit 1
  fi
  echo "  [ok] Tag $TAG matches build.gradle.kts ($VERSION)"
fi

# 2. Validate README.md artifact version references match (exact per-occurrence check)
BAD_README=""
README_COUNT=0
while IFS= read -r match; do
  [ -z "$match" ] && continue
  README_COUNT=$((README_COUNT + 1))
  MATCH_VER="${match##*:}"
  if [ "$MATCH_VER" != "$VERSION" ]; then
    BAD_README="${BAD_README}${match}"$'\n'
  fi
done < <(grep -noE 'io\.github\.juniormichieletto:khrona-[a-z-]+:[0-9A-Za-z._-]+' README.md || true)
if [ -n "$BAD_README" ]; then
  echo "Error: README.md contains Khrona artifact versions that do not match $VERSION:" >&2
  printf '%s' "$BAD_README" >&2
  exit 1
fi
if [ "$README_COUNT" -eq 0 ]; then
  echo "Error: README.md contains no Khrona artifact version references (expected version $VERSION)" >&2
  exit 1
fi
echo "  [ok] README.md ($README_COUNT artifact references match $VERSION)"

# 3. Validate CHANGELOG.md has a heading for this version
if ! grep -qE "^## \[?v?${VERSION//./\\.}\]?([[:space:]]|$)" CHANGELOG.md; then
  echo "Error: CHANGELOG.md is missing a release heading for version $VERSION (expected e.g. '## [$VERSION] - YYYY-MM-DD')" >&2
  exit 1
fi
echo "  [ok] CHANGELOG.md contains section for $VERSION"

echo "Release version consistency check passed."
