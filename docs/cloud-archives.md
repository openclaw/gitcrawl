---
title: Cloud archives
nav_order: 14
permalink: /cloud-archives/
---

# Cloud archives
{: .no_toc }

Use a separately deployed Worker service as an authenticated read and snapshot-publication boundary for a Gitcrawl archive.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## Responsibilities

Gitcrawl stores the Worker endpoint and archive identifier in its config and calls the remote service. The service itself is deployed separately from Gitcrawl.

Cloud mode does not replace the local or Git-backed portable-store workflows. A cloud-mode configuration sends supported read commands, including `status` and direct `search`, to the remote archive without creating a local SQLite database.

## Configure an archive

```bash
gitcrawl init \
  --remote URL \
  --archive gitcrawl/openclaw__openclaw
```

Bearer-authenticated remote endpoints must use HTTPS. Plain HTTP is accepted only for loopback development endpoints.

## Authenticate

```bash
gitcrawl remote login --endpoint URL --json
gitcrawl whoami --json
gitcrawl remote archives --json
gitcrawl remote status --json
```

`remote login` starts the service's GitHub OAuth flow, verifies organization and team membership server-side, and stores the returned signed bearer token in the operating-system keyring.

For non-browser bootstrap, name an environment variable that contains a GitHub token:

```bash
gitcrawl remote login \
  --endpoint URL \
  --github-token-env GITHUB_TOKEN \
  --json
```

The Worker verifies the GitHub token against the same organization and team policy. Gitcrawl stores only the remote session token.

### Cloudflare Access reader login

An Access-protected endpoint requires two credentials: the human Access application
token for the gateway, and a reader session for the archive service. A browser's
Access cookie is not automatically available to the CLI.

Use Cloudflare's [supported CLI login](https://developers.cloudflare.com/cloudflare-one/tutorials/cli/)
with your existing permitted identity. In a POSIX shell:

```bash
cloudflared access login https://archive.example.invalid
export CRAWL_ACCESS_TOKEN="$(cloudflared access token --app=https://archive.example.invalid)"
gitcrawl --config reader.toml remote login \
  --endpoint https://archive.example.invalid \
  --access-token-env CRAWL_ACCESS_TOKEN --json
gitcrawl --config reader.toml whoami --json
```

Configure the intended archive in that reader config before login. The remote must
support `POST /v1/auth/access/session`. Gitcrawl verifies the exchanged identity and
its exact reader-only role before saving the Worker session to a separate keyring
account bound to the endpoint, archive, and config path. Legacy reader keyring entries remain
unchanged.

Gitcrawl saves only the Access environment variable's name and endpoint binding
under `[cloudflare_access]`. Keep the variable available to later reader commands
and renew it through `cloudflared` when its session expires. Gitcrawl sends the
Access token only within the configured API endpoint and rejects redirects,
changed endpoint/archive bindings, and service credentials. Never print tokens or
put them in command arguments or config files. This login does not grant publisher
roles or change the deployment's Access policies.

Reader errors distinguish access denial from archive conflicts, rate limits,
and temporary outages. HTTP 401 and 403 indicate access was denied. For an archive
conflict, inspect `gitcrawl remote status --json`. If the archive is temporarily
unavailable, retry the same read. Gitcrawl omits protected error response bodies.

## Read from cloud mode

After cloud initialization and login, supported read commands use the configured archive:

```bash
gitcrawl status --json
gitcrawl search openclaw/openclaw --query "manifest cache" --json
gitcrawl threads openclaw/openclaw --numbers 42,73 --include-closed --json
```

`threads` requires the service's `gitcrawl.threads.list` query. It preserves full
native fields, `--numbers`, `--include-closed` (local closure), and `--limit`.
Pages and split selections share one completed publication pin. With no limit,
it returns all matching rows; backend errors fail without a local fallback.

Commands that require a writable local database fail in cloud mode instead of silently creating one.

For a PostgreSQL reader, `status --json` and `remote status --json` include
`active_snapshot_id` when the archive reports a completed publication.
`remote.last_ingest_at` is the most recent ingestion receipt time. The
PostgreSQL reader only fills `last_sync_at` when the server reports a sync
time. The same publication can remain active across several ingestion receipts.
Use `doctor --json` for connection diagnostics. It includes the reported
publication ID and warnings under `remote`. A value of `remote.health: ok`
means the status request succeeded. Check the timestamps and warnings for
source freshness.

### Measure inputs for cluster analysis

Use the configured reader and a completed PostgreSQL snapshot from
`gitcrawl remote status --json`.

```bash
gitcrawl delivery measure-cluster-inputs --repo openclaw/openclaw --snapshot "$PIN" \
  --max-rows 20000 --max-requests 100 --max-bytes 134217728 --timeout 2m
```

This requires the archive's `gitcrawl.cluster-inputs.threads` and
`gitcrawl.cluster-inputs.comments` queries. The command verifies the repository
at the same pin, reads open threads and retained human comments, and measures
their normalized `title_original` embedding inputs. Output contains aggregate
counts, input bytes, and a stable digest. It contains no titles, bodies, or
credentials. It reports unverified provider coverage. It creates no local
database and generates no embeddings.

Add `--pull-details-config PATH` to include available PR file paths and
commit subjects. The file configures a separate PR-detail reader endpoint
and credential for the same archive. The command resolves sealed observations
at the selected native pin and checks the complete page counts and retained
parent before adding their content. Output includes selected, available and
unavailable PR counts plus a digest of the observation selection. Missing
observations keep the two PR input families marked unavailable. Budget one
coverage row per selected PR and one request and row per stored detail page.
Both readers share the invocation's row, request and response-byte bounds.

### Build a cluster candidate

Use the same source configuration and pin to run the existing Gitcrawl graph
builder over PostgreSQL inputs and vectors:

```bash
gitcrawl delivery build-cluster-candidate --repo openclaw/openclaw --snapshot "$PIN" \
  --max-rows 30000 --max-requests 250 --max-bytes 134217728 --timeout 2m \
  --max-threads 5000 --vector-cache-endpoint "$VECTOR_URL" \
  --vector-cache-source "$VECTOR_SOURCE" --vector-cache-token-env VECTOR_READER_TOKEN
```

The cache lookup uses the configured embedding model and dimensions, the
`title_original` basis, and `--vector-provider` (default `openai`). It shares
the invocation's row, request and response-byte budgets. Each unique content
hash is looked up once. The command emits the proposed groups, exact-vector
digest and missing counts. Native thread IDs use decimal strings. Source
coverage stays unverified, and the result is a candidate for later
reconciliation and publication. The command reads from the two services
without requiring a local database or an embedding provider.
The command returns an error without emitting a candidate if the graph
exceeds 250,000 qualifying edges before fanout.

For a one-time cache import, add both `--import-retained-vectors-from /path/to/retained.db`
and `--vector-cache-publisher-token-env VECTOR_PUBLISHER_TOKEN`. Use a qualified
retained archive of the same public GitHub repository. For each cache miss the
command checks the retained thread number, kind, normalized input hash, basis,
provider, model, and vector dimensions. It reads from one SQLite snapshot and
stores only exact matches. Writes use the separate publisher credential after
checking the graph, request budget, and response-byte budget. Each batch is
atomic and retryable. A failed later batch can leave earlier batches in the
cache. Run the same command again to resume from the remaining misses.
`imported_vectors` counts the exact
matches this invocation sent to the cache. Ordinary candidate runs use only
the PostgreSQL reader and existing cached vectors.

Reconcile a saved draft's proposed groups against a retained public Gitcrawl
archive before the first cluster publication:

```bash
gitcrawl delivery reconcile-cluster-draft --repo openclaw/openclaw \
  --generation "$GENERATION" --candidate-endpoint "$DRAFT_URL" \
  --candidate-source "$VECTOR_SOURCE" --candidate-token-env DRAFT_READER_TOKEN \
  --identity-db /path/to/retained.db --max-rows 40000 --max-requests 120 \
  --max-bytes 134217728 --timeout 2m
```

The draft must have the requested digest and refer to the configured primary
archive's exact publication. The planner matches GitHub ID, issue or PR number,
and kind before recognizing a retained membership. Local row IDs may differ
between stores. Existing curation and incomplete prior memberships are held
for review. The output records the proposed targets, reserved cluster IDs,
quarantine components, and both input digests. It grants no publication or
retirement authority. Reads use the configured primary reader and the
separate draft reader credential. The retained archive is opened read-only.

For a first-publication rehearsal, use `prepare-cluster-bootstrap` with the
same read options. Also pass `--plan-sha256` from the reviewed reconciliation,
the registered `--binding`, a fixed 32-digit hex `--seed-id` starting with
`7067626f6f747631`, a fixed UTC `--captured-at`,
and `--max-encoded-bytes`. The command repeats the bounded reads, checks the
plan digest and emits the standard cluster seed envelope. It allocates new
group IDs above all retained reservations and keeps the existing IDs for
unconflicted groups. Held groups stay in retained custody. This bundle is for
an empty cluster source and serves positive relationships with unknown
coverage. The command only prepares bytes. A publisher handoff controls the
actual first publication and consumer selection. The matching receiver rejects
a new bootstrap seed before it can write a receipt if the cluster source has
already advanced.

After the publisher handoff, use `deliver-cluster-bootstrap` with the saved
envelope's absolute `--bundle` path and reviewed `--bundle-sha256`. Pass the
reviewed draft `--generation`, draft endpoint and credential name, the exact
registered archive and binding, and the publisher origin and credential
name. Review the exact envelope digest after reconciliation because the draft
still contains held groups. The sender checks the approved bytes, the saved
draft memberships, and the repository identity at the pinned primary source.
Only reconciliation-approved groups are delivered. Held groups stay deferred.
The sender checks first-publication support before using the publisher
credential. Set
`--max-parts` high enough to cover the manifest, every chunk, and completion.
If the response is lost, repeat with the same approved envelope and digest.
The receiver's PostgreSQL ledger returns exact receipts for earlier parts.
Delivery uses no SQLite outbox. The resolved pin represents retained inputs.

Add `--verify-comment-observations` when the archive serves
`gitcrawl.cluster-inputs.comment-observations`. This returns separate counts of
`current`, `stale`, and `unavailable` in `comment_observations`, using the same
pin and parent IDs as the comment read. Every selected thread must have one
status. A current retained observation covers the pinned parent version.
Repository-wide provider coverage remains unverified.

The row bound includes repository, thread, comment, and requested observation
rows. The request bound counts archive queries. The byte bound counts decoded HTTP response
bodies, including fields the measurement does not use. Increase the explicit
bounds if a complete read exceeds them. An incomplete read emits no summary.

## Publish a local archive

Publication starts from a local SQLite archive:

```bash
gitcrawl cloud publish \
  --remote URL \
  --archive gitcrawl/openclaw__openclaw \
  --json
```

Before any upload or ingest, Gitcrawl checks the configured credential through the advertised `/v1/whoami` route and requires both publisher and reader roles. This also applies to stage-only publication.

The publisher freezes one local SQLite image and uses its SHA-256 digest as the snapshot identity. Repositories, threads, revisions, fingerprints, summaries, durable clusters, and pull request detail/file rows are exported from that same image. Gitcrawl negotiates the remote snapshot contract before changing R2, uploads a digest-scoped gzip bundle, and sends D1 data in row- and encoded-byte-bounded batches.

Gzip is lossless transport, not portable-store compaction. The cloud SQLite image retains complete canonical issue and pull request bodies, comments, revisions, review comments, and pull request patch text.

## Staging and cutover

The remote must advertise `gitcrawl.snapshot.staging.v1`. Pass `--stage-only` to upload and validate an immutable snapshot without changing the archive served to unpinned readers:

```bash
gitcrawl cloud publish \
  --remote URL \
  --archive gitcrawl/openclaw__openclaw \
  --stage-only \
  --json
```

A later publish verifies the candidate through the publisher-only status projection. It skips repeated ingest only when the digest, source sync, schema, resolved publication profile, immutable warnings, generation timestamp, and coverage match.

Cutover requires reader-authenticated `GET /sqlite`. Gitcrawl validates the cutover acknowledgement, polls the scoped reader projection until its digest, profile, generation, and dataset coverage match, rechecks the publisher metadata, downloads the bound SQLite image, and verifies its hash before reporting success. Without `--stage-only`, a successful publish moves unpinned reads to the complete snapshot.

Incomplete local enrichment fails before remote mutation. `--allow-incomplete` is the explicit override. `--observation-order` publishes durable fetch ordering only after the remote operator fence is enabled.

## Archive admission

To publish a raw archive with explicitly reported source and enrichment gaps:

```bash
gitcrawl cloud publish \
  --remote URL \
  --archive gitcrawl/openclaw__openclaw \
  --admission-policy=archive-v1 \
  --observation-order \
  --stage-only \
  --json
```

This opt-in policy requires the remote capabilities
`gitcrawl.archive-admission.v1` and `gitcrawl.observation-order.v1`.
An older remote or a disabled observation fence fails preflight before upload.
Do not combine the policy with `--allow-incomplete`. Omitting the policy retains
the strict default.

Archive admission still requires SQLite integrity, compatible canonical tables,
repositories, referential closure, full bodies, and the existing privacy scrub.
Use the full runtime archive, not a lossy portable export. Native portable
profiles that declare excerpts or excluded patches/history are rejected even
when current bodies fit the excerpt limit. Empty patch rows in a full runtime
are not proof of loss. The existing
4 GiB SQLite, 512 MiB gzip, eight-part, staging, and cutover limits still apply.
Admission does not request summaries, embeddings, or other model work.

The JSON result includes typed `admission` evidence and stable `warnings`.
Repository inventory observations distinguish unsupported, unknown, missing,
partial, complete, and empty observations. Child observations also report stale
reservations relative to the archived thread. Complete observations describe
the recorded scope, not current GitHub state. Workflow freshness and current
remote freshness remain unknown; export clocks never establish either.
Source gaps, PR detail/file gaps, and all six enrichment metrics remain visible.
Incomplete current revisions retain their actual coverage counts and
`complete: false`; admission does not make stale enrichment current for readers.

The sanitized SQLite copy stores the same deterministic evidence in
`portable_metadata.cloud_admission_v1` before hashing. Existing source markers
are not trusted, and strict exports remove them. The original database is not
changed. Canonically sorted warnings are part of immutable snapshot identity,
including stage-only replay and reader verification. Warnings alone never
enable admission.

## Privacy and retention

Digest-scoped bundles can contain private issue and pull request text. Bundle metadata declares both message-body and source-code sensitivity because patch text is retained.

Publication excludes raw API payloads, blob-backed payloads, local run diagnostics, source-code indexes, and machine-local paths. These are not part of the shared archive contract.

Gitcrawl intentionally has no remote deletion command. Operators should enable publication only when the remote deployment has bounded lifecycle rules for failed, superseded, and uncut staged bundles. `--stage-only` does not move retention responsibility back to the client.

## Command summary

| Command | Purpose |
| --- | --- |
| `gitcrawl init --remote URL --archive id` | Configure cloud mode |
| `gitcrawl remote login` | Authenticate and store a remote session token |
| `gitcrawl whoami` | Print the current remote identity |
| `gitcrawl remote archives` | List archives visible to that identity |
| `gitcrawl remote status` | Inspect the configured archive |
| `gitcrawl cloud publish` | Publish a local snapshot to the Worker remote |
