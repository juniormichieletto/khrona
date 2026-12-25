---
name: khrona-verify
description: >-
  Runs Khrona's local verification and release-readiness pipeline (version consistency,
  Kotlin ABI checks, unit/integration tests, external-consumer compatibility tests,
  JaCoCo coverage ratchet, Dockerized Ktor E2E, performance benchmarks, and Pitest
  mutation testing). Use whenever validating changes, preparing a PR, or checking
  release readiness locally.
---

# Khrona Local Verification Skill

Use this skill to run the same verification gates enforced by CI (`.github/workflows/ci.yml`) and release publishing (`.github/workflows/publish.yml`).

## Full Verification Pipeline (Default)

Run all stages end-to-end via the repository script:

```bash
./scripts/verify-all.sh
```

This runs, in order:
1. **Release version consistency:** `./scripts/check-release-version.sh` (pass `--tag vX.Y.Z` to verify a tag as well).
2. **ABI, unit/integration, compatibility & coverage:**
   ```bash
   ./gradlew clean checkKotlinAbi test :khrona-ktor:compatibilityTest \
     jacocoTestReport jacocoRootReport \
     jacocoTestCoverageVerification jacocoRootCoverageVerification \
     --console=plain
   python3 .github/scripts/check_coverage.py
   ```
3. **Dockerized Ktor generator E2E (requires Docker):**
   ```bash
   ./gradlew :khrona-ktor:e2eTest --console=plain
   ```
4. **Performance benchmarks (requires Docker for JDBC/Redis):**
   ```bash
   ./gradlew :khrona-core:perfTest :khrona-store-jdbc:perfTest :khrona-store-redis:perfTest --console=plain
   ```
5. **Pitest mutation testing & >= 90% ratchet:**
   ```bash
   ./gradlew :khrona-core:pitest :khrona-ktor:pitest \
     :khrona-store-memory:pitest :khrona-store-jdbc:pitest :khrona-observability:pitest \
     --continue --console=plain
   python3 .github/scripts/check_mutation_coverage.py
   ```

## Fast & Selective Runs

- **Fast local iteration (no Docker E2E, perf, or Pitest):**
  ```bash
  ./scripts/verify-all.sh --fast
  ```
- **Skip specific heavy stages:**
  ```bash
  ./scripts/verify-all.sh --skip-perf
  ./scripts/verify-all.sh --skip-e2e --skip-mutation
  ```
- **Single-module Pitest (when iterating on mutation score):**
  ```bash
  ./gradlew :khrona-store-jdbc:pitest --console=plain
  ./gradlew :khrona-core:pitest --console=plain
  ```
- **Update Kotlin ABI dumps after an intentional public API change:**
  ```bash
  ./gradlew updateKotlinAbi
  ```

## Thresholds Enforced

- **Coverage (`check_coverage.py`):** root `>= 95.00%` line, `>= 90.00%` instruction, `>= 88.00%` branch; per-module `>= 90.00%` line, `>= 85.00%` branch.
- **Mutation (`check_mutation_coverage.py`):** `>= 90.00%` per module (`khrona-core`, `khrona-ktor`, `khrona-store-memory`, `khrona-store-jdbc`, `khrona-observability`) and aggregate.
