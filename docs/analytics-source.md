---
title: Analytics source preparation
nav_order: 8
permalink: /analytics-source/
---

# Analytics source preparation

`gitcrawl analytics owner/repo` supports collector-owned publication repair,
identity enrichment and ongoing GraphQL collection for a full-history archive.
It uses the configured native source database and the existing token helper.
It does not run embeddings or classification models. See the [opt-in public organization watch and reader contract](/org-watch/) before expanding an existing primary watch.

```sh
gitcrawl --config SOURCE_CONFIG analytics owner/repo --json
gitcrawl --config SOURCE_CONFIG analytics owner/repo --status --json
gitcrawl --config SOURCE_CONFIG analytics owner/repo --apply --json
gitcrawl --config SOURCE_CONFIG --github-token-command TOKEN_HELPER \
  analytics owner/repo --enrich --watch --json
```

Without apply/enrich/watch/once, the command audits retained publication evidence
read-only. `--apply` performs an idempotent, bounded repair after taking an
operator-managed consistent backup. It stores `submitted_at_gh` and
`publication_at_gh` for current comments and source revisions. Review submission
is distinct from draft creation; pending reviews and comments with an explicit
null provider publication time have no published event. Legacy REST review
comments without publication evidence remain unknown rather than using draft
creation as publication. Raw
payloads, existing IDs, genuine creation times and original observation times
remain unchanged, and normalization creates no fictional provider edit.

Source schema 14 added these fields and the actor/coverage evidence tables.
Historical normalization completion is recorded in
`analytics_collection_state.publication_repair_generation`; downstream consumers
must reconcile the affected datasets when this generation changes rather than
relying solely on append-only revision IDs.

GraphQL history now retains actor node IDs. Profile collection keeps the shared
login and URL fields for all GitHub Actor types, including organizations and
enterprise user accounts. `--enrich` recovers missing identities
through original content nodes, not login guessing, and stores public actor
profiles. Unavailable nodes are explicit unknowns; permission or transport
failures are not converted to successful missing-data evidence. New source actors
enter the profile queue, and profiles become eligible for refresh after 24 hours.
Operational queue tables are separate from publishable evidence. Each enrichment
pass visits each queued identity in order and refetches healthy peers separately
when a provider rejects particular nodes. A one-shot `--enrich` returns an
incomplete result after finishing eligible work; watch mode retries failed nodes
on its next two-minute poll, without blocking later identities.

`--watch` polls updated issues and PRs every two minutes, overlapping the prior
verified watermark by five minutes. It paginates without GitHub search's hit cap
and hydrates relevant updated threads. Issue and PR lanes have independent durable
checkpoints and process at most two discovery pages per cycle. Eight two-thread
requests progress independently per page. A rejected batch splits into individual
requests; an item may be passed only after its failure is durably queued. Unrelated
items and the other discovery lane continue. Core retries process at most eight
due items before discovery, with a two-minute request deadline and bounded
exponential backoff. After persisting core coverage, targeted review recovery
uses the time until the next nominal two-minute core poll; it does not add a
two-minute idle wait after recovery. Each wave rechecks actual GraphQL quota and
admits up to 256 items through 32 recovery workers, with up to eight PRs per
request. Waves are also limited to a 16 MiB estimated response budget, using a
conservative 64 KiB/item initial estimate that grows with measured bytes. Individual
recovery responses are capped at 32 MiB; rejected batches are isolated normally.
Ordinary capture retains its existing eight two-item workers. Admission
uses the authoritative GraphQL `rateLimit` response rather than REST resource
counters, which can differ. Recovery and its quota probe omit redundant REST
`/rate_limit` preflights: an explicit GraphQL probe binds actual quota to the
selected credential, and every content/page request checks that credential and
unexpired balance against the reserve. Rotation requires a new probe. Ordinary
core transport retains its REST preflight. If that fresh response carries an
expired GraphQL snapshot (including crossing reset during preflight), it performs
a bounded quota-only GraphQL refresh under the existing request lock. The refresh
uses the selected credential and API origin; rotation before content dispatch
fails closed. A stale, invalid, failed, or below-reserve refresh cannot authorize
content. The refreshed balance is checked against the pending page's estimate,
without changing its identity, cursor, or completeness validation. Each history
session also enforces its configured floor against observed GraphQL balances
before pagination. A
client retains the lowest observed GraphQL balance until the reset boundary
passes. An upward sample or a shifted future reset cannot increase admission;
REST snapshot refreshes do not overwrite this evidence. Logs distinguish the
raw provider balance/reset from the conservative effective admission values. A
32-point-per-item admission margin and per-request native quota checks preserve
3,000 points for recovery, leaving 1,500 points above ordinary capture's floor.
Missing or expired quota stops provider recovery; local discovery can continue.
The request window yields before core polling and cancellation retains retry
receipts and the last committed scan. Quota and numeric per-query cost logs make
the actual spending observable without credentials or content bodies.
An explicit caller-context cancellation retains its failed attempt and unresolved
retry, but does not increment the provider-failure backoff exponent. An existing
unresolved retry keeps its exact deadline, including an already-due deadline;
a newly interrupted obligation waits the normal 30-second minimum. This prevents
planned owner handoffs from repeatedly extending a 16-minute retry on a
15-minute maintenance schedule. Actual timeouts, provider failures, and
unqualified cancellation evidence retain exponential backoff. No existing
receipt or deadline is rewritten by installing this policy, and cancelled reads
remain unavailable until ordinary collection succeeds.
The exemption requires a cancelled caller context and an error chain consisting
only of cancellation. A child/sibling cancellation with a live caller, a rejected
partial response, or a mixed error chain keeps normal failure accounting.
No partial connection is accepted as complete evidence. Non-nested
continuation pages use 100 nodes to avoid repeated small round trips. Identity/profile enrichment uses eight disjoint 100-node requests with normal
quota guards and can run concurrently under
the same source owner. `--once` performs one resumable update cycle.

Discovery skips unresolved core retry items. A review-only recovery queue does
not defer a newly discovered core edit: that edit is collected as core work. If
it fails, a core retry obligation prevents repeated discovery attempts until the
bounded scheduler selects it. This prevents enrichment backoff from hiding fresh
core data while its verified coverage watermark advances.
When both queues contain an item, its core retry owns the backoff; the review
retry pass cannot dispatch the same item. Recovery resolves only after an
accepted membership observation exists, including a proven empty set.

Targeted recovery fetches only PR identity/update metadata and fully paginated
review threads with their complete inline comments and reply-to identities. It
does not request or project the PR body/title, issue comments, or review history.
An independent native child observation reserves only the review-thread family;
existing review state, revisions and exact membership publish in one transaction
after repository/node/number binding. Canonical threads, comments, revisions and
vectors remain untouched. Current content changes remain ordinary capture's job.
A review-only success cannot resolve a core traversal failure.

Up to one quarter of a recovery wave is reserved for already-attempted due retries;
the remaining slots serve first-pass work, with unused capacity shared. This avoids
waiting behind the entire seeded census. Explicit retained `NOT_FOUND` evidence
has at least a 15-minute backoff; it never implies deletion or empty membership.
`review_state_wave` logs actual peak busy workers, worker/provider/database time,
items, response bytes and reported query points. Private success receipts identify
review-only work and its fetch/persistence timings.

Hydration workers reuse the watch owner's open store instead of repeating
full-archive migration checks for each batch. Independent guarded clients overlap
network work; native transactions still coordinate source writes. Enrichment
continues checking its queues every two minutes after the initial drain. New
observations enqueue unresolved content identities or known actor profiles
directly, avoiding repeated whole-archive scans during watch operation.

A completed historical discovery receipt must name the matching repository in
its `repository` field, with explicit nonnegative totals and valid timestamps
for both lanes. It supplies the initial discovery baseline; either lane may
contain zero items. Missing or mismatched repository identity cannot establish
coverage. Keep each receipt with the source archive it describes; when an older
receipt lacks identity, establish its repository provenance before adding that
field. Do not use another repository's completed receipt to skip historical work.
The pre-upgrade checkpoint is retained; migration copies its in-flight cursor into
the corresponding independent lane. `through:owner/repo:issues` and
`through:owner/repo:pullRequests` record discovery progress; the aggregate watermark
is their minimum. These are not proof that queued failures have been repaired.
`analytics_coverage.complete` continues to describe verified core issue/PR/comment
traversal. Core failures clear it until reconciled; the previously verified
watermark remains available while another page is in progress. Historical
review-state enrichment does not invalidate core contributor/response coverage.

## Review-state and failure contracts (schema 15)

GraphQL collection requires explicit `isResolved` and `isOutdated` values and
retains review-thread IDs, source state, source comments and immediate reply IDs.
It writes the existing tables:

- `pull_request_review_threads`: current observation, keyed by
  `(thread_id, review_thread_id)`, including `is_resolved`, `is_outdated`,
  `comments_json`, retained `raw_json`, and actual `fetched_at`.
- `pull_request_review_thread_revisions`: append-only changes, with integer `id`
  and actual `recorded_at`; unchanged observations do not manufacture revisions.
- `pull_request_review_thread_syncs`: last complete observation per `thread_id`.
  New nullable `review_thread_ids_json` contains its exact native ID membership.
  NULL means not acquired under this contract; `[]` means a complete empty set.
- `analytics_review_state_coverage`: keyed by `repository`, with `cursor`,
  `ceiling`, `scanned`, `queued`, `pending_items`, `scan_complete`, `complete`,
  and `observed_at`. This separate completion contract requires a finished
  targeted scan and no outstanding review-state recovery items.

Absence from a complete membership set never invents a provider deletion or
removes retained history. Existing comment IDs/replies and
`thread_child_observation_memberships` keep their existing contract. Consumers
must distinguish historical rows from the latest provider membership.

The watch inspects bounded chunks of 5,000 primary-key rows within each recovery
window up to a captured
ceiling, queuing only PRs with retained review threads or unknown connection data.
Complete retained zero-count GraphQL connections materialize `[]` using their
actual retained observation time. Conditional writes preserve a newer live
observation; incomplete or undated evidence instead enters provider recovery.
`review_state_recovery:owner/repo` records cursor, ceiling, scanned/queued counts
and scan completion. Queue completion is separately required for review-state
coverage, never for the existing core coverage flag. This
targeted recovery does not restart historical discovery or enable remote syncing;
missing historical resolution states cannot be reconstructed from old payloads.

Portable exports omit analytics source tables and actor evidence; those datasets
remain available in the native source archive. Cloud snapshots omit collector
queues, checkpoints, repair receipts and fetch/retry diagnostics, and strip raw
actor payloads while retaining public actor fields. Exports preserve the source.

Operational tables are **not public conversation datasets**:

- `analytics_fetch_attempts(id, repository, number, operation, started_at,
  finished_at, status, error_class, error_text, evidence_json)` retains successful
  and rejected GraphQL work. `number=0` identifies a discovery-lane request.
  Rejection evidence is bounded structural metadata, IDs, counts, pagination and
  body lengths/hashes; it contains no credentials, response headers or prose bodies.
  Partial-response receipts also retain `graphql_errors`: total count, up to eight
  allowlisted provider codes and query paths of at most eight components, with
  explicit truncation markers. Unknown codes/path components are null. Messages,
  arbitrary field values and identities are excluded from this error metadata.
  Every rejection also has private `cause` metadata: allowlisted category/type,
  guard or validation code, HTTP status when available, up to eight request or
  pagination stages, and numeric quota/reset evidence for quota guards. The
  primary error chain is bounded to sixteen links with explicit truncation.
  Wrapping a transport or guard error as a validation failure retains this cause
  without changing the existing error class, retry or acceptance behavior. No
  error messages, URLs, tokens, headers, bodies, identities or certificate subjects
  are copied into this diagnostic metadata. Unknown types remain `unclassified`.
  Older receipts are not rewritten to infer a cause from later provider reads.
- `analytics_retries(repository, number, operation, first_seen_at, last_seen_at,
  next_attempt_at, attempts, last_attempt_id, resolved_at)` is keyed by
  `(repository, number, operation)`. Resolved entries and attempt history remain.
  Operations include `graphql_history` (core traversal), `review_state`
  (targeted enrichment), `discover_issues`, and
  `discover_pullRequests`. Recovery queue rows start with zero attempts.

`analytics --status --json` reads bounded recent receipts, outstanding retry count,
discovery coverage and review-state scan progress without credentials or collection.
One-shot collection errors and watch logs omit provider prose. Timestamped logs distinguish `github_update_complete`, `github_update_failed`,
`github_coverage_pending` (core), and `review_state_progress` (enrichment).
`review_state_quota` records fresh limit/remaining/reset/reserve and admitted wave
size; `review_state_cost` records actual provider points per recovery query.
The older successful-only `sync_runs` table is not a
complete failure ledger. Existing embeddings are reused; this command does not
generate embeddings or reinterpret empty review bodies as missing replies.

The permanent `runner.lock` coordinates ownership with the full-history backfill
supervisor. Do not unlink it or start a second supervisor against the same archive.
A finished backfill should be disabled as an automatic startup job when ongoing
collection takes ownership. The token-command result is held only in memory and
refreshed before its expected expiry, preserving one credential across quota
reservation and dispatch. Existing provider-rate protections remain active.

See [sync](/sync/), [configuration](/configuration/) and the [command reference](/commands/).

### Parent author identity for maintainer reports

Some historical PR payloads record the RoboClaw login and type before GitHub
returned a stable author ID in those payloads. The enrolled OpenClaw watcher
publishes the retained provider observation matching that individual PR node
under `org_pr_author_identity_v1:<github_repo_id>:<local_thread_id>` in
`analytics_collection_state`. Its JSON value contains `repository_id`,
`thread_id`, `thread_node_id`, `actor_node_id`, `actor_login`, `actor_type` and
`observed_at`, all strings. The existing v4 keyed journal carries inserts,
changes and deletions. Historical adoption advances in durable primary-key
pages. Ordinary updates follow changed thread IDs and revisit a bounded set of
previously observed parents for corrections and late evidence.

Consumers must match the current authorized repository and exact PR/actor
identity, enforce reader removals, and apply their own participant-credit rules
to that PR's retained body. A rejected grant, missing evidence, contradictory
identity, or removed parent contributes no supplemental credit. The source
uses its existing retained observations for this transfer.

### Current repository verification clocks

The enrolled organization watcher publishes `org_repo_coverage_v1:<github_repo_id>`
in `analytics_collection_state` for each currently granted repository with usable
coverage. The JSON strings `repository_id`, `repository_node_id`, `local_repo_id`
and `repository` bind the value to the exact public repository. `through`,
`observed_at` and the boolean `complete` come from `analytics_coverage_current`.
The `content_observed_at` and `content_through` strings identify the retained
`analytics_coverage` base row. A reader matches both base clocks and the
complete flag in its published edition before using the effective `through`.

The ordinary v4 table-50 journal carries changes, including withdrawals. A
rechecked clock can advance while the base content row stays unchanged. A
missing base, unusable clock, failed authority, or withdrawn repository removes
the witness. Readers apply their current grant and published edition and keep
incomplete coverage explicit. The native watcher rotates through small pages of current indexed rows, shrinks a
page on timeout, and makes no extra provider requests for this publication.
