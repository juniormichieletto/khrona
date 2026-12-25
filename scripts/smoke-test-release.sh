#!/usr/bin/env bash
set -euo pipefail

# Smoke-tests resolved Khrona artifacts in an isolated standalone Gradle project
# outside the repository (to verify published Maven Central or staging artifacts).
#
# Usage:
#   ./scripts/smoke-test-release.sh <version>
#   ./scripts/smoke-test-release.sh <version> --maven-local
#   ./scripts/smoke-test-release.sh <version> --repo https://central.sonatype.com/repository/maven-snapshots/

if [ "$#" -lt 1 ]; then
  echo "Usage: $0 <version> [--maven-local | --repo <url>]" >&2
  exit 2
fi

VERSION="$1"
shift

USE_MAVEN_LOCAL=0
CUSTOM_REPO=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --maven-local)
      USE_MAVEN_LOCAL=1
      shift
      ;;
    --repo)
      CUSTOM_REPO="${2:-}"
      if [ -z "$CUSTOM_REPO" ]; then
        echo "Error: --repo requires a URL" >&2
        exit 2
      fi
      shift 2
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [ "$USE_MAVEN_LOCAL" -eq 1 ] && [ -n "$CUSTOM_REPO" ]; then
  echo "Error: --maven-local and --repo cannot be combined" >&2
  exit 2
fi

if ! command -v gradle >/dev/null 2>&1; then
  echo "Error: 'gradle' CLI is required on PATH to run the standalone consumer smoke test" >&2
  exit 2
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/khrona-smoke-XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

REPO_BLOCK="mavenCentral()"
if [ "$USE_MAVEN_LOCAL" -eq 1 ]; then
  REPO_BLOCK=$'mavenLocal()\n    mavenCentral()'
elif [ -n "$CUSTOM_REPO" ]; then
  REPO_BLOCK=$'maven { url = uri(System.getenv("KHRONA_SMOKE_REPO_URL")!!) }\n    mavenCentral()'
fi

cat > "$TMP_DIR/settings.gradle.kts" <<EOF
rootProject.name = "khrona-release-smoke"
EOF

cat > "$TMP_DIR/build.gradle.kts" <<EOF
plugins {
    kotlin("jvm") version "2.4.10"
    application
}

repositories {
    $REPO_BLOCK
}

dependencies {
    implementation("io.github.juniormichieletto:khrona-core:$VERSION")
    implementation("io.github.juniormichieletto:khrona-ktor:$VERSION")
    implementation("io.github.juniormichieletto:khrona-store-memory:$VERSION")
    implementation("io.github.juniormichieletto:khrona-store-jdbc:$VERSION")
    implementation("io.github.juniormichieletto:khrona-store-redis:$VERSION")
    implementation("io.github.juniormichieletto:khrona-observability:$VERSION")
    implementation("org.slf4j:slf4j-simple:2.0.20")
}

kotlin {
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_21)
    }
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

application {
    mainClass.set("SmokeMainKt")
}
EOF

mkdir -p "$TMP_DIR/src/main/kotlin"
cat > "$TMP_DIR/src/main/kotlin/SmokeMain.kt" <<'EOF'
import io.khrona.core.KhronaConfig
import io.khrona.core.PayloadCodec
import io.khrona.core.Scheduler
import io.khrona.store.memory.MemoryJobStore
import kotlinx.coroutines.runBlocking
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

fun main() = runBlocking {
    val ran = CountDownLatch(1)
    val store = MemoryJobStore()
    val config = KhronaConfig().apply {
        this.store = store
        job("smoke-job") {
            once()
            execute { payload ->
                check(executionId.toString().isNotBlank())
                check(attempt == 0)
                val map = payload as Map<*, *>
                check(map["count"] == 42L)
                ran.countDown()
            }
        }
    }
    val scheduler = Scheduler(config)
    scheduler.start()
    try {
        scheduler.trigger("smoke-job", PayloadCodec.normalize(mapOf("count" to 42)))
        check(ran.await(10, TimeUnit.SECONDS)) { "Smoke job did not execute within 10s" }
        println("Khrona release smoke test passed.")
    } finally {
        scheduler.stop()
    }
}
EOF

echo "Running clean consumer smoke test for Khrona $VERSION in $TMP_DIR..."
KHRONA_SMOKE_REPO_URL="$CUSTOM_REPO" gradle --no-daemon -p "$TMP_DIR" run
