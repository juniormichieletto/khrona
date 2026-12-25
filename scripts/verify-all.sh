#!/usr/bin/env bash
set -euo pipefail

# Runs the full Khrona verification pipeline locally (matching CI and release gates).
# Usage:
#   ./scripts/verify-all.sh                 # Run every stage (version, ABI, unit/int, compat, coverage, E2E, perf, pitest)
#   ./scripts/verify-all.sh --fast          # Skip Docker E2E, perf, and Pitest
#   ./scripts/verify-all.sh --skip-e2e      # Skip :khrona-ktor:e2eTest
#   ./scripts/verify-all.sh --skip-perf     # Skip perfTest benchmarks
#   ./scripts/verify-all.sh --skip-mutation # Skip Pitest mutation testing
#   ./scripts/verify-all.sh --tag vX.Y.Z    # Also assert release tag matches build.gradle.kts

RUN_E2E=1
RUN_PERF=1
RUN_MUTATION=1
TAG_ARG=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --fast)
      RUN_E2E=0
      RUN_PERF=0
      RUN_MUTATION=0
      shift
      ;;
    --skip-e2e)
      RUN_E2E=0
      shift
      ;;
    --skip-perf)
      RUN_PERF=0
      shift
      ;;
    --skip-mutation)
      RUN_MUTATION=0
      shift
      ;;
    --tag)
      TAG_ARG="${2:-}"
      shift 2
      ;;
    -h|--help)
      sed -n '3,12p' "$0"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

echo "=== [1/5] Release version consistency ==="
if [ -n "$TAG_ARG" ]; then
  ./scripts/check-release-version.sh "$TAG_ARG"
else
  ./scripts/check-release-version.sh
fi

echo "=== [2/5] Clean build, Kotlin ABI, tests, compatibility & JaCoCo coverage ==="
./gradlew clean checkKotlinAbi test :khrona-ktor:compatibilityTest \
  jacocoTestReport jacocoRootReport \
  jacocoTestCoverageVerification jacocoRootCoverageVerification \
  --console=plain
python3 .github/scripts/check_coverage.py

if [ "$RUN_E2E" -eq 1 ]; then
  echo "=== [3/5] Dockerized Ktor E2E suite ==="
  ./gradlew :khrona-ktor:e2eTest --console=plain
else
  echo "=== [3/5] Skipping Dockerized Ktor E2E suite ==="
fi

if [ "$RUN_PERF" -eq 1 ]; then
  echo "=== [4/5] Performance benchmark suites ==="
  ./gradlew :khrona-core:perfTest :khrona-store-jdbc:perfTest :khrona-store-redis:perfTest --console=plain
else
  echo "=== [4/5] Skipping performance benchmark suites ==="
fi

if [ "$RUN_MUTATION" -eq 1 ]; then
  echo "=== [5/5] Pitest mutation testing & threshold ratchet ==="
  ./gradlew :khrona-core:pitest :khrona-ktor:pitest \
    :khrona-store-memory:pitest :khrona-store-jdbc:pitest :khrona-observability:pitest \
    --continue --console=plain
  python3 .github/scripts/check_mutation_coverage.py
else
  echo "=== [5/5] Skipping Pitest mutation testing ==="
fi

echo "All requested Khrona verification stages passed."
