# JDBC upgrades

Khrona's JDBC store runs ordered schema migrations through the existing
`JdbcJobStore.migrate()` entry point before the scheduler starts. Version 1
uses the v0.7.0 baseline schema and its MySQL timestamp adaptations. A fresh
database and a populated v0.7 database without migration history both receive
V1. Existing job definitions, execution rows, leases and initial-execution
markers are preserved.

## Migration history and concurrent startup

V1 is loaded from the frozen resource `khrona-store-jdbc/src/main/resources/khrona/migrations/V1__baseline.sql`
(which lives under a Khrona-specific namespace so Flyway's default `db/migration` scan never collides with host-app migrations).
The `khrona_schema_history` table records each successfully applied version,
description, SHA-256 checksum of its immutable SQL plan, and application time.
Versions are immutable. Add a new ordered migration file (`V2__...`) for subsequent schema
changes. Before certifying V1 on a pre-existing database, startup verifies that all required
tables and columns exist (preventing incomplete legacy tables from being stamped as V1).
Startup validates all known versions strictly before applying pending migrations, rejecting
version gaps, changed descriptions, or checksum mismatches. If the database already contains
a newer schema version beyond what the current binary knows (for example during a rollback or
rolling upgrade), startup logs a warning and skips applying migrations rather than crashing.
Repeated startup leaves completed migration records intact.

PostgreSQL sets `READ COMMITTED` transaction isolation (restoring the original isolation afterward)
and acquires a transaction-scoped advisory lock for DDL and history writes.
MySQL uses a database-specific session named lock (`GET_LOCK`/`RELEASE_LOCK`), aborting the
physical connection (`Connection.abort`) and failing fast if lock release fails so a pooled connection never leaks the lock.
Oracle and H2 can implicitly commit DDL. V1 therefore uses replayable schema
creation and a unique history version, with concurrent duplicate records
accepted only after validating the winning history. A partial V1 can be
retried after resolving the cause of failure. Future migrations must define
their own concurrency and partial-failure behavior before release.

### Externally managed schemas (Flyway / Liquibase)

If your application manages Khrona tables via Flyway or Liquibase, apply the versioned SQL files
under `khrona-store-jdbc/src/main/resources/khrona/migrations/` (starting with `V1__baseline.sql`,
adapting `TEXT` → `CLOB` on Oracle and `TIMESTAMP` → `DATETIME(6)` on MySQL) and skip
`store.migrate()` at startup. Runtime `JdbcJobStore` operations do not require `khrona_schema_history`.

## Preparing an upgrade

1. Review release notes and supported database versions. Rehearse using a
   restored copy of production data with the same database engine and settings.
2. Pause incoming schedule changes and drain or stop workers. Record outstanding
   leases, pending schedules, retries, and retained terminal executions.
3. Take a consistent database backup including jobs, executions, migration
   history if present, and database time-zone configuration. Verify restoration.
4. Start one upgraded instance and let migration finish before admitting other
   workers. Verify the history and persisted state, then start remaining nodes.
5. Monitor failed claims, expired leases, duplicate execution attempts and
   scheduler health after startup.

V1 adds history and preserves the existing v0.7 data layout. A mixed v0.7
and candidate fleet is structurally compatible with the unchanged job and
execution schema when MySQL already uses DATETIME(6). Mixed-version execution
behavior has not been qualified by a rolling-upgrade integration test. Use
the stop-and-upgrade sequence for production until that combination is
verified. Earlier MySQL TIMESTAMP schemas require a maintenance window.

## MySQL and UTC

Khrona binds and reads job timestamps using explicit UTC calendars. MySQL
V1 converts legacy TIMESTAMP columns to DATETIME(6), allowing the Unix epoch
used by one-time schedules and preserving microseconds where available.
The migration temporarily sets the session time zone to UTC for conversion,
then restores its prior value. Configure JDBC sessions consistently with UTC.
MySQL TIMESTAMP values are converted from the stored instant into UTC wall
time. Historical DATETIME values are assumed already to represent UTC.
If historical writers used local wall time, reconcile those values against
known execution times on a restored copy before upgrading. A migration cannot
infer the original time zone of a DATETIME value.

## Incompatible changes and recovery

Treat any future incompatible schema change as requiring a coordinated stop
unless its release explicitly supports a tested rolling upgrade. Preserve
a pre-upgrade backup and the previous application artifacts.

On migration failure, keep schedulers stopped, inspect the exception and
database schema/history, and correct the underlying cause. PostgreSQL
transactional DDL rolls back with its migration record. MySQL, Oracle and H2
may retain successfully executed DDL after failure. V1 can be retried after
the cause is corrected. For checksum or version errors, deploy the artifact
that matches the recorded history or follow a release-specific repair
procedure. Never edit history to bypass validation.

There are no automatic down migrations. A rollback requiring schema reversal
must restore the consistent pre-upgrade backup and previous application
artifacts together. Reconcile any executions or external side effects that
occurred after that backup before restarting workers. If backup restoration
would discard required writes, keep the database offline to workers and
apply a reviewed forward repair using a versioned migration, validate the
result on a copy, and resume only after the persisted state has been checked.
