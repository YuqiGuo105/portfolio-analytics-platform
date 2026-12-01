# Bounded analytics maintenance

## Scope and guarantees

No Flink, Spark, Kubernetes, new topic, browser request, public API change, or
automatic counter repair. The existing Kafka/inbox/fact/rollup write path is
unchanged. A separate daily Cloud Run **Job**, using the same Java image, runs
without a web server, Redis, Kafka listener, or model API. No server is kept warm.

1. Run bounded sweeps of the **existing** retention policy (5m rollups 3 days,
   exact raw facts 30 days, inbox/sent outbox 14 days, journey/session state 90
   days). At most 500 rows per table per execution; backlog may require more
   daily executions. Canonical behavior facts are never deleted by this job.
2. Reconcile the last two complete UTC days in a read-only repeatable-read
   transaction with a 20-second statement timeout. Both 5m and daily counters
   are checked. Media/widget events remain excluded from geographic totals.
   Session counts are compared at the ledger's actual dimensions, not per
   browser/device row. Mismatches are recorded, **never repaired**.
3. Archive canonical facts (including media/widget telemetry) plus snapped geo
   metadata as compressed JSONL and a SHA-256 manifest. No raw IP, user agent,
   full URL/query string, or content body is copied. This is still private,
   pseudonymous behavioral data, not anonymous public data.
4. Read each uploaded object back by its exact GCS generation before committing
   receipts. A crash can leave an orphan object but cannot acknowledge missing
   data. Durable per-event receipts catch late commits without a fragile
   timestamp cursor. Repeated executions skip already archived facts.

The lease expires after 10 minutes and fences receipts from stale workers. The
job has one task, one parallel worker, 1 CPU/1 GiB, a 300-second task deadline
and at most one retry. The archive loop is limited to 180 seconds, 50 batches,
500 facts per batch and 32 MiB of uncompressed payload per batch. DB pool size
is 2. On archive failure, already completed expiry cleanup is not rolled back.

This is **not** a database-wide/PITR backup, legally certified timestamp, WORM
archive, or an automatic disaster restore. Supabase backup remains necessary.
It protects the archived canonical analytics facts independently of the DB;
an operator can rebuild projections in an isolated database, validate them,
and explicitly approve any later cutover. Original exact raw data is excluded.

## Production resources

- Job: `portfolio-analytics-maintenance`, `us-central1`.
- Bucket: `gs://portfolio-notify-prod-analytics-archive`, same region, Standard.
- Bucket policy: uniform access, public access prevention enforced, lifecycle
  delete at 90 days, 7-day soft delete for accidental deletion recovery. Lifecycle
  is asynchronous; soft-deleted bytes can remain for about 97 days in total.
- Runtime: `analytics-maintenance@portfolio-notify-prod.iam.gserviceaccount.com`.
  Only the three existing DB secrets and this bucket's objectCreator/objectViewer.
  No object delete/overwrite, Kafka credential, model key, or service account key.
- Scheduler identity: `analytics-maint-scheduler@portfolio-notify-prod.iam.gserviceaccount.com`.
  Only `roles/run.invoker` on this job; no DB/storage access.
- Scheduler: `30 4 * * *`, UTC, OAuth POST to the Cloud Run Jobs `:run` API.
  No scheduler retries (the job itself retries once; next daily run resumes).
- Existing 5-minute recovery trigger stays on its current schedule, with
  `maxWaitMs=10000` and no extra scheduler retries. The authenticated endpoint
  keeps CPU allocated until committed consumer offsets reach an entry snapshot,
  or returns `pending` at its deadline. It never seeks/changes Kafka offsets.
  New arrivals after the snapshot are handled by normal consumption/next wake.

IAM is bootstrapped by an administrator, not widened by the deployment script.
Existing project administrators/deployers retain their pre-existing privileges.
The job uses existing DB credentials; application-level read-only reconciliation
is enforced by PostgreSQL, not just a Java naming convention.

## Operations

CI deploys the job only after the aggregator revision (including Flyway V18)
is ready. Flyway migrations are append-only. The public service does not depend
on a maintenance job being available. Private tables have RLS and no anon or
authenticated grants.

```sh
gcloud run jobs execute portfolio-analytics-maintenance --region=us-central1 --project=portfolio-notify-prod --wait
gcloud logging read 'resource.type="cloud_run_job" AND resource.labels.job_name="portfolio-analytics-maintenance"' --project=portfolio-notify-prod --limit=20
```

Summary logs exclude dimension samples. `WARNING` means reconciliation mismatch
or archive backlog; task failure means cleanup/check/archive failed. Review
`analytics_private.maintenance_runs` for bounded diagnostic samples. A stale
RUNNING run is marked ABANDONED by the next successful lease owner. Receipts
remain while canonical facts exist, so expired archives are not recreated
forever. This is an incremental arrival archive, not a rolling full snapshot.

Rollback: pause the daily Scheduler job and disable
`ANALYTICS_RECOVERY_KAFKA_PROBE_ENABLED`; leave V18 tables and archive objects.
Do not delete facts or reset consumer offsets to roll back this feature.

## Cost and performance envelope

At 30 daily 5-minute executions, 1 CPU/1 GiB costs about $0.18/month before free
tier; one retry on every day raises it to about $0.36. One additional Scheduler
job is $0.10/month and 1 GiB Standard regional storage is about $0.02/month.
Object operations and transfer are extra, but currently small batch volume.

The existing 5-minute wake has a 10-second ceiling and returns early when caught
up. An extra 7.5 seconds on **every** wake would add about $1.72/month before
free tier, not including cold-start or existing governance work. Budget roughly
$0.30-$2.50/month incremental at current traffic, not a guaranteed billing cap
or the whole platform bill. No perpetual free-tier assumption. Review actual
runtime/backlog and billing after a week; do not silently increase limits.

Sources: https://cloud.google.com/run/pricing,
https://cloud.google.com/scheduler/pricing,
https://cloud.google.com/storage/pricing (checked 2026-11-30).

## Local verification

Use disposable loopback PostgreSQL databases **analytics_test** and **alerts_test**.
Tests refuse other hosts/database names. They destroy their own test schemas.

```sh
ANALYTICS_TEST_JDBC_URL=jdbc:postgresql://127.0.0.1:5432/analytics_test \
ANALYTICS_TEST_DB_USER=alerts_test ANALYTICS_TEST_DB_PASSWORD=local-test-only \
ALERT_TEST_JDBC_URL=jdbc:postgresql://127.0.0.1:5432/alerts_test \
ALERT_TEST_DB_USER=alerts_test ALERT_TEST_DB_PASSWORD=local-test-only \
mvn -B -ntp -Pcoverage verify
```

MaintenancePostgresTest uses a real embedded Kafka broker and PostgreSQL:
durable catch-up, duplicate replay, coarse session uniqueness, read-only
mismatches, archive failure/retry, late transactions, lease overlap/expiry,
stale fencing, manifest hash verification and reconstruction into a separate
table. GcsArchiveStoreTest checks create-only/generation-pinned verification
and corruption rejection. Production acceptance additionally requires a real
private GCS round trip, unauthenticated denial, job success and offset catch-up.

## Pre-release acceptance (2026-11-30)

- Clean reactor build and coverage gates passed: 298 tests discovered, 296
  executed successfully. The optional governance benchmark and live GCS test
  are not enabled in the default run.
- Live GCS acceptance was then run separately and passed: exact readback,
  duplicate-create rejection (412), and anonymous access rejection (403).
  Only a tiny synthetic verification object was created.
- The exact reconciliation query was evaluated read-only against production:
  zero mismatches over the last two complete UTC days, approximately 293 ms
  execution time. No production rollup/fact was rewritten.
- PostgreSQL and a real embedded Kafka broker covered stopped-consumer
  catch-up, replay deduplication, archive failure/retry, late arrivals,
  overlap/fencing, private-role denial and full-field restore equality.
