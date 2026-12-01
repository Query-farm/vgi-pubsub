<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Google Cloud Pub/Sub Topics, Subscriptions and Backlog With SQL in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-pubsub/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-pubsub/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-pubsub/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-pubsub?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/pubsub/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-pubsub</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The Pub/Sub console shows one resource at a time. This worker turns a Google Cloud project's
Pub/Sub setup into SQL tables in DuckDB, so you can ask questions across all of it: which
topics have no subscriptions, which subscriptions have no dead-letter policy, who is granted
`allUsers`, which consumers are falling behind. Join the answers with anything else DuckDB reads.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/pubsub/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'pubsub' AS pubsub (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-pubsub'
);

-- Every topic with its retention, schema and owning team label
SELECT topic, message_retention_seconds / 86400 AS retention_days, schema,
  labels['team'] AS team
FROM pubsub.main.topics()
ORDER BY topic;

-- Topics with neither CMEK nor retention (cannot be replayed)
SELECT topic
FROM pubsub.main.topics()
WHERE kms_key_name IS NULL AND message_retention_seconds IS NULL
ORDER BY topic;

-- Every subscription with its delivery type, ack deadline and dead-letter
-- topic
SELECT subscription, type, ack_deadline_seconds, dead_letter_topic,
  enable_exactly_once_delivery
FROM pubsub.main.subscriptions()
ORDER BY subscription;
```

## Secrets and configuration

Every API function reads a DuckDB secret of type `gcp_pubsub`:

| Field | Meaning |
|---|---|
| `PROJECT_ID` | Default project. Every function also takes `project := '...'`. With a service-account key it defaults to the key's `project_id`. |
| `SERVICE_ACCOUNT_JSON` | The key file contents. The worker signs a JWT and exchanges it at the key's `token_uri` for an access token (scopes: `pubsub`, `monitoring.read`), cached in memory for its lifetime. Redacted. |
| `ACCESS_TOKEN` | An OAuth 2.0 access token, e.g. `gcloud auth print-access-token` (expires after about an hour). Redacted. |
| `ENDPOINT` | Pub/Sub API root, default `https://pubsub.googleapis.com`. For the **emulator** give its `host:port` (the `PUBSUB_EMULATOR_HOST` value) or `http://host:port`; then no credentials are needed. |
| `MONITORING_ENDPOINT` | Cloud Monitoring API root, default `https://monitoring.googleapis.com`. |
| `QUOTA_PROJECT_ID` | Sent as `x-goog-user-project` (some user credentials need a quota project). |

```sql
-- A service account (roles/pubsub.viewer + roles/monitoring.viewer is enough for everything but read_messages)
CREATE SECRET prod (TYPE gcp_pubsub, SERVICE_ACCOUNT_JSON '...');
-- A short-lived user token
CREATE SECRET me (TYPE gcp_pubsub, PROJECT_ID 'my-project', ACCESS_TOKEN 'ya29....');
-- The emulator
CREATE SECRET emu (TYPE gcp_pubsub, PROJECT_ID 'my-project', ENDPOINT 'localhost:8085');

SELECT * FROM pubsub.main.access_check(secret_name := 'prod');
```

**Application Default Credentials are never used implicitly.** The worker does not read
`GOOGLE_APPLICATION_CREDENTIALS`, gcloud's credentials or the metadata server unless you opt in
on the ATTACH, and then only when the secret has no `SERVICE_ACCOUNT_JSON` / `ACCESS_TOKEN`:

```sql
ATTACH 'pubsub' (TYPE vgi, LOCATION '...', use_application_default_credentials true);
CREATE SECRET (TYPE gcp_pubsub, PROJECT_ID 'my-project');
```

With several secrets, pick one per call with `secret_name := '...'`. Credentials never enter
table-function state or logs. 429 and 5xx responses are retried with exponential backoff,
honouring `Retry-After`; other errors carry the HTTP status and Google's canonical status
(`PERMISSION_DENIED`, `NOT_FOUND`, ...). Run `access_check()` to see which capabilities the
credential has.

## Documentation

- **[Orchard: Query Google Cloud Pub/Sub Topics, Subscriptions and Backlog With SQL](https://query.farm/products/orchard/connectors/pubsub/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/pubsub/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
