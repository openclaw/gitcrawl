---
title: Sync
nav_order: 6
permalink: /sync/
---

# Sync
{: .no_toc }

Bring GitHub issues and pull requests into local SQLite. Idempotent, incremental, and tunable per workflow.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## The default

```bash
gitcrawl sync owner/repo
```

This fetches **open** issues and pull requests for the repository. To keep local state from rotting, an incremental sync also sweeps recently closed items so that issues and PRs closed between runs are reflected locally.

A sync writes:

- `repositories` — repo metadata
- `threads` — issues and PRs (titles, bodies, authors, author association, labels, state, timestamps)
- `thread_revisions` — immutable revisions with content-addressed canonical evidence payloads when fully hydrated thread or review evidence changes
- `thread_fingerprints` — one deterministic `thread-fingerprint-v2` row for each persisted revision
- `documents` — canonical thread documents (when bodies change)
- `sync_runs` — sync run statistics and retry checkpoints

Revision and fingerprint production fails closed on incomplete evidence. Issues require
`--include-comments`; pull requests require both `--include-comments` and
`--include-pr-details` (or `--with pr-details`). Without that hydration, sync still
updates the thread and document rows but intentionally does not create a revision that
could appear complete while omitting discussion, review, file, commit, or check evidence.
Pull request revisions also track draft state, review decisions, workflow runs, and check
transitions, so those changes invalidate downstream summaries and review evidence even
when the title and body are unchanged. Summary prompts read the exact canonical payload
bound to the selected revision and skip revisions whose payload is missing or too large.

`threads.github_id` is the decimal-text REST Issue database ID, including the
Issue behind each pull request. GraphQL PR history resolves it through `/issues/N`
with a bounded per-sync cache and the normal REST quota guard; resolution failure
prevents that thread from being written. Provider PR and node IDs remain in raw
evidence. Revisiting a legacy PR/node ID corrects only the provider identity; the
local thread ID and child references remain stable. Cloud identity guards reject
such changes until an independently approved archive reconciliation is complete.

## State filters

```bash
gitcrawl sync owner/repo --state open    # default
gitcrawl sync owner/repo --state closed  # only closed
gitcrawl sync owner/repo --state all     # full backfill
```

`--state all` is the right choice for a one-shot historical backfill on a new repository. After that, the default `--state open` (with its closed sweep) is enough for ongoing freshness.

## Time-windowed sync

```bash
gitcrawl sync owner/repo --since 2026-04-01T00:00:00Z
```

`--since` accepts an RFC 3339 timestamp and limits the GitHub query to threads updated after that point. Combine with `--state` to scope tightly:

```bash
gitcrawl sync owner/repo --state all --since 2026-04-01T00:00:00Z
```

## Bounded GitHub App seed

A supervisor can use the [App mint command](automation.md) to supply a short-lived,
single-public-repository read credential to an isolated native seed:

```bash
gitcrawl --config /private/seed/config.toml sync owner/repo \
  --github-app-token-env GITCRAWL_APP_CREDENTIAL_JSON --timeout 15m \
  --state all --since 2026-04-01T00:00:00Z --limit 20 \
  --include-comments --with pr-metadata --json
```

The environment variable contains the exact credential JSON emitted by
`mint-acquisition-token`, not a raw token or private key. Keep that value out of
arguments, config files and logs. Gitcrawl validates its lifetime, repository
identity and read-only permissions, confirms the current public repository and
single-repository installation access, and uses only `https://api.github.com`
without following redirects. There is no personal-token or `gh` fallback.

This mode reuses the acquisition provider's request-level reserve: at least half
of each observed installation REST and GraphQL budget remains reserved. Missing,
expired or depleted quota refuses further acquisition. Other installation users
share that quota; the guard cannot reserve capacity against their concurrent
requests. The seed uses REST parents, issue comments, PR reviews, inline review
comments and optional PR metadata. GraphQL history, full PR details, Octopool,
token commands and custom API origins are rejected before acquisition.

The timeout defaults to 15 minutes and must be positive and at most one hour.
The credential must outlive the invocation plus the provider's safety margin;
this process never mints or refreshes it. Normal sync and Octopool retain their
existing behavior and do not accept this timeout option.

Completed native rows survive a quota stop. Keep the database and failure
receipt, then replay the explicit selection with a fresh scoped credential.
`--since` selects currently updated threads from that lower bound; `--limit`
and the observed finish time do not prove complete historical coverage. Seal,
measure and export the stopped native image separately before PostgreSQL seed
delivery. This seed mode does not create a scheduler or PostgreSQL source.

## Pooled REST acquisition

```bash
gitcrawl sync owner/repo --octopool --state all --since 2026-04-01T00:00:00Z --include-comments
```

`--octopool` sends native REST reads through Octopool's
`POST /v1/github/request` relay. Supply the existing caller session in
`OCTOPOOL_TOKEN`; `OCTOPOOL_URL` defaults to `https://octopool.dev` and
`OCTOPOOL_POOL` to `maintainers`. The command does not read Octopool's saved
login file, resolve a GitHub token, run a token command, or fall back to direct
GitHub acquisition. Explicit tokens belong to the configured relay endpoint;
HTTPS is required except for loopback development servers.

The relay owns provider identity selection, access and quota. This mode supports
one public repository per invocation: issue/PR metadata, issue comments, reviews
and inline review comments. GraphQL history, `--with`, `--include-pr-details`
and `--github-token-command` are rejected before acquisition. Private repositories
and unsupported relay routes fail without a native fallback. Full PR revisions
remain incomplete without their separately required PR-detail evidence.

Reads request `cache-control: max-age=0`; stale relay results fail the sync.
Complete items survive a partial failure, and a failed traversal cannot advance
its qualified checkpoint. Scheduled pooled collectors must explicitly pass
`--octopool`; other invocations retain their existing transport.

After the explicit cutoff bootstrap above succeeds, resume with:

```bash
gitcrawl sync owner/repo --octopool --state all --include-comments --incremental --json
```

`--incremental` requires that exact transport/state/hydration profile. It rejects
`--since`, `--numbers`, `--limit`, GraphQL and PR enrichment. A missing or legacy
checkpoint refuses before provider acquisition; it never falls back to a full
recrawl or a window relative to the current time. Each resume reads the native
`sync_runs` qualification and requests its `through` timestamp minus one minute.
The single repository metadata GET must still match the checkpoint's immutable
GitHub repository ID before any list or hydration request.

A typed `octopool_checkpoint` in the successful run's statistics records the
profile, repository IDs, exact request lower bound, initial `coverage_since`, and
`through`. Qualification is committed with the run receipt only after complete
pagination and all selected comments/reviews hydrate successfully. `through` is
the run's **start**, not its finish time or the newest returned item. A long run
or downtime therefore does not move the next request past unobserved changes.
Failed, cancelled, partial, limited, targeted, metadata-only, enrichment and
legacy runs cannot bootstrap or advance this checkpoint.

Manual `--since` behavior remains available. A successful matching-profile run
can bootstrap from that explicit cutoff, or advance an existing checkpoint when
its request interval overlaps the previous `through`. A disjoint manual window
still succeeds as a manual sync but does not skip the checkpoint's gap. The
initial `coverage_since` stays unchanged. Provider identity changes require a
separately qualified native source. Repeating `--since` against the same store
cannot reset or rebind the existing checkpoint; no reset/delete path is supplied.

This records the selected REST acquisition profile since the explicit cutoff,
not full history, complete PR-detail evidence, absence of provider deletions,
or report-publication authority. The overlap is not a provider snapshot
consistency guarantee. No scheduler state, source journal rearm, index build or
outbox migration is performed. A timer firing alone is not proof of catch-up.

## Scheduled acquisition

`operations/gitcrawl-acquire@.service` and `.timer` are inactive Linux
systemd templates for PostgreSQL-owned incremental acquisition through Octopool.
They neither install themselves nor bootstrap a checkpoint. Before activation,
qualify the API source, repository identity, completed horizon and recovery path.
Retire the old SQLite acquisition and delivery schedule for that source when
its replacement is accepted.

Each instance runs as `gitcrawl`, with `/var/lib/gitcrawl/<instance>` as its
working directory. Its persistent `acquire.lock` serializes invocations for that
source; manual acquisition must use the same lock. Configure the root-owned
`/etc/gitcrawl/acquire-<instance>.toml` only for any required Cloudflare Access
settings. `acquire-api` does not open its configured SQLite database or use
local archive checkpoints, caches, Git shares or delivery outboxes.

The root-owned mode-0600 `/etc/gitcrawl/acquire-<instance>.env` supplies:

- `GITCRAWL_ORIGIN`: the qualified PostgreSQL API origin serving acquisition and
  the pinned lifecycle candidate and parent queries.
- `GITCRAWL_ARCHIVE`: the canonical registered source ID.
- `GITCRAWL_REPOSITORY`: one qualified public `owner/repo`.
- `GITCRAWL_PUBLISHER_TOKEN` and `GITCRAWL_READER_TOKEN`: separate API credentials.

A separate root-owned mode-0600 `/etc/gitcrawl/provider-<instance>.env` supplies
`OCTOPOOL_TOKEN`, plus `OCTOPOOL_URL` and `OCTOPOOL_POOL` when overriding their
normal defaults. Use a distinct Octopool caller credential. The command rejects
reuse of either archive credential before contacting the API or relay.
The service sets `OCTOPOOL_ACQUISITION_RESERVE=1` at launch, so both REST and
GraphQL require the guarded endpoint. A relay without the endpoint stops the
run. Qualify the selected pool's 50% installation reserve before activation.
Keep sources on the
[scoped GitHub App collector](automation.md#public-repository-app-authentication)
until the guarded route is deployed and qualified for the selected pool.

The command resumes the current API-owned run before starting another. Each
invocation advances one turn of the conversation, commit, and lifecycle cycle.
The journal result keeps `runId`, `revision`, and `complete` at the top level and
adds the selected `mode`. A conversation turn processes at most 100 complete
threads, with 100-parent and 20-child page bounds. Each invocation has a
three-minute command deadline inside the four-minute
service timeout. Use this template for sources without retained fixed historical
progress. Keep the original selection file and collector for a source with that
progress or an active fixed lifecycle run. An interrupted turn retains API
progress for the next invocation. Provision the initial horizon separately.
Supplying a rolling `--since` or resetting progress can invalidate the saved
acquisition scope.

The timer starts two minutes after boot, then five minutes after the previous
run completes, with up to15seconds jitter. The service allows30seconds for
termination, limits memory to512MiB and CPU to one core, and has no immediate
restart loop. Qualify these limits on the intended host before activation.
API or Octopool failure does not fall back to SQLite or direct GitHub access.

Validate exact units with `systemd-analyze verify --man=no` before installation.
After activation, measure the API's completed horizon and query-visible watermark;
timer firings alone do not prove freshness.

## Exact rows

```bash
gitcrawl sync owner/repo --numbers 123,456 --include-comments
gitcrawl sync owner/repo --numbers https://github.com/owner/repo/issues/123 --with pr-details
```

`--numbers` is the safest way to refresh specific issues or PRs — it bypasses list ordering and the updated-time window, fetching exactly the rows you ask for. Pair it with `--include-comments` and/or `--include-pr-details` to hydrate the conversation and PR-only data at the same time.

GitHub redirects a transferred issue to its new repository and number. Such a
selection fails as an `issue` fetch, and local threads are left unchanged. The
error names the new location and the `gitcrawl sync <owner/repo> --numbers <n>`
command that mirrors it there. Renamed repositories still follow their redirects.

`--numbers` accepts comma-separated thread references, not just integers:
`123`, `#123`, `issues/123`, `pull/123`, `owner/repo#123`, and full GitHub
issue or pull request URLs.

Repository-qualified references must match the `owner/repo` argument
(case-insensitively). Mismatched repositories, unsupported URL forms, empty
comma-separated entries, and an explicitly empty `--numbers` value are rejected
before synchronization starts. Omit `--numbers` to select a repository-wide sync.
The same rule applies to `threads --numbers` and to `embed` or `summarize
--number`: an explicitly empty selection is an error, not an omitted filter.

## Hydration depth

### Batched GraphQL history

```bash
gitcrawl sync owner/repo --numbers 123,456 --state all --include-comments --with pr-metadata --graphql-history
```

This opt-in profile fetches exact selections in GraphQL batches of at most 25
parents. It fully paginates labels, assignees, discussion comments, reviews,
review threads and both sources' nested inline comments. Review threads include
standalone comments with no review association; comments found through both
paths are deduplicated by provider identity while review bodies and metadata
remain separate. It then uses the existing per-thread transactions,
observation ordering, failure resolution and document persistence. It performs
one REST `/issues/N` identity lookup per PR (cached within the sync) through
the same REST quota guard. Issue IDs use GraphQL `fullDatabaseId`; GraphQL
conversation failures never fall back to REST hydration.

The profile requires the flags above; it rejects `--since`, `--limit` and full
PR-detail hydration. It does not collect files, commit bodies, checks or Actions
logs. An incomplete GraphQL response, unavailable parent, missing identity,
duplicate child within a connection, mismatched or changing count, or nonadvancing cursor
fails the batch before archive writes.
Supervisors should retry failed selections in isolation. Empty reviews remain
retained, including approvals without bodies. Minimized comments and null
(deleted) authors are retained as returned by GitHub; deleted comments that
GitHub no longer returns cannot be reconstructed. The ordinary empty-comment
filtering contract is unchanged. The authenticated user's own unsubmitted (`PENDING`)
review and its draft inline comments are visible only to that user, so this profile
omits them everywhere, including from the retained `_graphql` object.

Analytics review-state recovery applies the same draft filtering after validating the full review-thread connections. Previously published snapshots and derived artifacts are not retroactively sanitized by this change.

Stored raw maps are explicitly labelled projections: `_gitcrawl_source` is
`graphql`, and `_graphql` retains the hydrated provider object. Existing thread
local IDs are preserved. Every `github_id` is the decimal REST Issue ID;
legacy PR/node IDs are corrected when their parent observation is accepted.
Comments/reviews use exact `fullDatabaseId` strings; PR metadata
uses its PR database ID. Bot logins receive REST-compatible `[bot]` suffixes in
normalized fields while raw actor names remain intact. GraphQL review creation,
update and submission timestamps are retained.

GitHub sometimes names the same bot differently between transports: Copilot
inline comments can use `Copilot` in REST and `copilot-pull-request-reviewer`
in GraphQL. This profile keeps the latter as `copilot-pull-request-reviewer[bot]`,
consistent with its review bodies, and preserves the original provider actor.

Provider differences remain visible: for example GraphQL can return a null head
repository when REST previously named one. No missing value is invented from
that earlier observation. Keep a consistent archive backup when migrating
transports; this mode does not claim every REST-only field is available through
GraphQL or reconstruct uncaptured historical edits.

Each command probes GraphQL's own quota and preserves a 500-point floor.
Sanitized `graphql budget` and `graphql cost` log records expose request sequence,
conservative unanswered-request charge and actual response cost. External
multi-process supervisors must additionally preserve a shared point budget
across token renewals and restarts. REST request counts are not GraphQL costs.
`graphql timing <sequence> <milliseconds>` records elapsed time for each history
request, including failed requests. Supervisors can use the sum across parallel
workers to pace work against GitHub's separate compute-time secondary limit.
Response time is an estimate, not a measurement of GitHub CPU usage; explicit
provider cooldowns always take precedence. Internal retry waits are included in
the timing, so consumers should avoid adding another pacing delay after a known
provider cooldown.

History reads retry transient HTTP 500/502/503/504 responses, transport timeouts
and truncated/empty response bodies up to two times in place. The same query and
variables are retained, so a gateway failure does not immediately discard a
whole selection and force individual-record retries. Delays are one and two
seconds; an explicit longer `Retry-After` takes precedence, and cancellation
stops the wait. Authentication, permission, missing-record and GraphQL semantic
errors do not get this additional retry policy. Existing rate-limit handling is
unchanged. Exhausted retries still fail acquisition and leave normal isolated
recovery available to the supervisor.

Each transient attempt has a separate budget/timing identity. Unanswered attempts
retain their conservative charge even if a later quota receipt looks higher.
Transient backoff occurs outside the per-attempt timing; the underlying HTTP
client's rate-limit retry wait can still be included as described above.

| Flag | What it adds |
| --- | --- |
| `--include-comments` | Issue comments, PR review comments, reviews |
| `--with pr-metadata` | PR object, including merge attribution, head/base references, and diff counts |
| `--include-pr-details` | PR object, files, commits, status checks, workflow runs, review threads |
| `--with pr-details` | Same as `--include-pr-details` (gh-style flag) |
| `--force` | Download selected data again, bypassing unchanged issue-comment reuse |
| `--progress-file <absolute-path>` | Atomically publish sanitized machine-readable activity |

`pr-metadata` writes only `pull_request_details`, using the normal per-thread
observation ordering. It does not fetch, clear, or mark files, commits, checks,
workflow runs, or review-thread resolution as fresh. Comments remain independent:
add `--include-comments` when needed. Selecting both hydration modes uses full
`pr-details` hydration. Metadata-only hydration does not create full PR revisions
or fingerprints. It resolves PR metadata-fetch failures, not failures of omitted
child collections.

The authenticated user's own unsubmitted (`PENDING`) review and its draft review-thread
comments are visible only to that user, and their author can still discard them.
REST sync therefore does not archive them; they appear once the review is submitted.

Full PR details also populate `pull_request_files`, `pull_request_commits`,
`pull_request_checks`, and `github_workflow_runs` for local review and search.

With `--include-comments`, sync reuses issue comments (including the general
discussion on PRs) when the freshly fetched parent `updated_at` matches the last
completed comment observation and its `comments` count matches the exact saved
issue-comment membership. Missing or pruned payloads, observations, membership, timestamps or counts,
changed timestamps or counts, and unresolved issue-comment failures require a
download. Historical comments omitted from the last observation are never reused.
Reused comments remain in the archive and revision evidence; they do not count
toward `comments_synced` or progress `comments_received`. The saved observation
is checked again in the item transaction; concurrent replacement requires a retry.

PR reviews, inline review comments, review-thread resolution, and all selected
PR details are still fetched on every sync: a parent timestamp or head SHA alone
does not prove those collections are unchanged. This preserves check and workflow
transitions in fully hydrated revision evidence.

To refresh issue comments that may have changed without moving either parent
signal, use `gitcrawl sync owner/repo --include-comments --force` (or the same
flags with `refresh`). `--force` bypasses reuse within the selected state, time
window, or `--numbers`; it does not expand that scope or select extra families.

`fill-pr-details` selects PRs without a metadata row; it does not upgrade existing
metadata-only rows. To upgrade them, use
`gitcrawl sync owner/repo --numbers 123,456 --with pr-details`
(and `--include-comments` for full revision evidence).

Review-thread and nested-comment pagination fails if GitHub claims another page
but returns an empty or previously followed `endCursor`. Sync reports a
`missing endCursor` or `repeated endCursor` error instead of repeatedly fetching
the same page. Retry after the GitHub API or proxy returns advancing cursors;
the incomplete review-thread response is not saved as complete evidence.

Use `gitcrawl coverage [owner/repo] --json` to inspect archive completeness after a sync. It reports issue, PR, comment, and review counts alongside hydrated PR detail rows, missing PR details, known failed hydrations, and detail-table row counts per repository. The additive `enrichment` object exposes supported, eligible, covered, fresh, missing, stale, completeness, ratios, and latest timestamps for revisions, fingerprints, key summaries, clusters, and PR details. Use `--repos owner/a,owner/b` to compare selected repositories and `--min-missing-pr-details N` to focus backfill work on repositories with gaps.

`gitcrawl sync-failures owner/repo --json` lists unresolved issue, comment, and PR hydration failures with their operation, error class and message, timestamps, and retry count. Add `--include-resolved` to inspect failures cleared by a later successful hydration of that same family. This operational ledger stays local when `portable prune` runs unless the publisher explicitly passes `--include-sync-failures`, which retains the ledger only after replacing every error message with a redaction marker.

## Partial failures

Bodyless REST content GETs retry HTTP 502, 503 and 504 responses, with at most
three content attempts in total. Default waits are 250 and 500 milliseconds.
A valid `Retry-After` can increase a wait to at most two seconds; an invalid
hint, a longer requested wait, or insufficient caller time stops the request.
Each attempt rechecks quota and credential guards. With a scoped GitHub App,
REST reads of the admitted repository also allow one retry when the transport
confirms a connection interruption. A fresh quota probe must admit that retry.
Other transport and response failures return to the caller. The single
rate-limit retry shares the content-attempt ceiling. Only the failed page is
retried.

Each completed issue or PR commits atomically with its requested children,
document, revision, fingerprint, and failure resolutions. A failed item does not
roll back completed siblings. Shared-head workflow observations are consolidated
before those writes, so sibling ordering cannot replace a newer snapshot.
A consolidation failure excludes only its shared-head group, records those
items as failed PR-detail hydrations, and preserves unrelated completed items.

An item fetch failure records its actual operation: `issue`, `issue_comments`,
`pull_reviews`, `pull_review_comments`, `pull_review_threads`,
`pull_request_metadata`, or `pull_request_details`. A failed issue lookup does
not create a thread stub. Failed child fetches can retain the observed parent
metadata, but do not replace incomplete child collections or certify complete
evidence. Cancellation stops further work; transactions already committed remain.
A quota-reserve failure, or a GitHub primary or secondary rate limit that
outlasts the client's own wait and retry, also stops new acquisition, including
quota probes.
Completed payloads can still commit. Skipped requests are not recorded as
failures; shared-head groups that still need verification remain uncommitted.

An item transaction failure records each requested operation after rollback,
with only an existing parent reference when available. It does not recreate the
rolled-back item. A retry resolves only the families it actually persists:
metadata-only retries leave comments and full-detail failures unresolved.

An incomplete batch exits nonzero and never records a successful sync or advances
the closed-sweep watermark. Before partial writes, archives without a recorded
watermark retain their previous retry lower bound as a `checkpoint` in
`sync_runs`. A new archive uses the default 24-hour lower bound. This checkpoint
is not successful list coverage or freshness. Retry the failed numbers with the
same hydration flags after resolving the reported cause.
Older binaries can read these archives but do not honor the retry checkpoint
when writing. Do not downgrade the writer to resume a partially completed sync.

Code hydration is unavailable. `--include-code` is rejected; remove it from
existing invocations.

## Machine-readable progress

Automation may pass an absolute `--progress-file` path. Gitcrawl atomically
replaces that private file as synchronization advances, then leaves the
terminal snapshot in place:

```json
{
  "schema": "gitcrawl.sync-progress.v1",
  "repository": "owner/repo",
  "state": "running",
  "stage": "syncing_threads",
  "issues_received": 56,
  "pull_requests_received": 238,
  "comments_received": 350,
  "observed_at": "2026-07-31T04:17:36.000000000Z"
}
```

`state` is `running`, `succeeded`, or `failed`; `stage` is `connecting`,
`syncing_threads`, or `finalizing`. Counts describe upstream activity observed
by the current process, not rows committed to SQLite. The snapshot never
contains credentials, issue content, request URLs, or raw diagnostics.

## Limit and pagination

```bash
gitcrawl sync owner/repo --limit 200
```

`--limit` caps the number of rows fetched in this invocation. The underlying GitHub paginator surfaces total page counts in run records and honors GitHub's `Retry-After` and rate-limit response headers, so partial syncs interrupted by rate limiting resume cleanly. A secondary rate limit with no `Retry-After` and quota still remaining waits one minute, as GitHub documents, before its single retry.

REST pagination stops with an error if a `next` link returns to an already
fetched page. This prevents repeated requests and avoids treating a cyclic
response as a complete page collection. Retry when GitHub or the proxy returns
advancing links.

## JSON output

The result reports processed thread and hydration counts, not separate insert
and update counts. For a compact view:

```bash
gitcrawl sync owner/repo --json \
  | jq '{repository, threads_synced, issues_synced, pull_requests_synced, comments_synced, metadata_only, started_at, finished_at}'
```

```json
{
  "repository": "owner/repo",
  "threads_synced": 124,
  "issues_synced": 100,
  "pull_requests_synced": 24,
  "comments_synced": 0,
  "metadata_only": true,
  "started_at": "2026-05-05T07:30:11Z",
  "finished_at": "2026-05-05T07:30:43Z"
}
```

The full result also includes PR-detail and enrichment counters, closure and
stale-observation counts, the requested scope when present, and the database
write destination. Use `gitcrawl runs owner/repo --kind sync --json` for
recorded run IDs.

After partial persistence, `sync --json` still emits committed counts, but exits
nonzero and leaves progress marked `failed`. `fill-pr-details --json` likewise
reports committed `filled` and remaining selected items, including a partially
completed batch. A quota stop exits nonzero with
`stopped_reason: "rate-limit-reserve"`; other sync failures use `"sync-failed"`.
The partial batch and final result retain the stopping request's quota snapshot
without a subsequent credential or quota lookup.
Automation must check the exit status, not treat a JSON result as success.

## Common workflows

### First-time setup for a repo

```bash
gitcrawl sync owner/repo --state all --include-comments
gitcrawl embed owner/repo
gitcrawl cluster owner/repo
```

Or in one step:

```bash
gitcrawl refresh owner/repo --include-comments
```

### Periodic incremental refresh

```bash
gitcrawl sync owner/repo
```

The closed sweep keeps the open list honest without paying for a full backfill.

### Pull a specific issue + comments + PR detail

```bash
gitcrawl sync owner/repo --numbers 123 --include-comments --with pr-details
```

### Refresh a batch you got from search

```bash
NUMS=$(gitcrawl search issues "manifest cache" -R owner/repo --json number --limit 20 \
        | jq -r '[.[].number] | join(",")')
gitcrawl sync owner/repo --numbers "$NUMS" --with pr-details
```

## Required credentials

`sync` requires a GitHub token. gitcrawl resolves it from `GITHUB_TOKEN`, the `[env]` table in `config.toml`, or from `gh auth token` if the real `gh` CLI is installed and authenticated. `gitcrawl doctor` reports the source.

## See also

- [Refresh and embed](/refresh-and-embed/) — the wrapper that runs sync, embed, and cluster end to end
- [gh shim migration](/gh-shim/) — Octopool owns pooled `gh` reads now
- [Portable stores](/portable-stores/) — sharing the synced cache across machines

## Analytics source preparation

The [analytics source command](/analytics-source/) repairs retained review publication
timestamps without rewriting raw evidence and maintains a full-history archive
through incremental GraphQL collection. Its actor IDs and coverage receipts are
source evidence for downstream analytics; account classifications remain derived.

### Repository identity

Use the exact repository name already stored in the archive. Sync refuses a new
capitalization or renamed alias when it would create a second archive for the
same GitHub repository ID, and reports the existing name to use. It also rejects
case variants when provider IDs are unavailable. Existing duplicate archives are
retained without merging their threads, vectors, or maintainer decisions. Their
existing exact names remain usable.

## Missing-thread availability evidence

After a complete, unbounded default REST open listing and closed sweep, sync
probes previously retained open threads absent from both lists. The probe uses
the canonical repository name and normal credential/quota guard without
following redirects: 301 retains the
transfer Location, 410 records deletion, and 404 records unreadability only.
Read these observations with `gitcrawl sync-failures owner/repo --json`; their
operation is `availability`. A later successful same-identity observation
resolves the marker. Subset, since-bound and GraphQL reads do not infer absence.

Probes run after listed threads have been committed. A failed probe returns an
error without discarding those commits or marking an unverified thread. A
successful probe restores parent metadata only; it does not replace child
history or create complete evidence. Locally excluded threads are not probed.
Unobserved absences are probed first. Existing availability markers are retried
oldest-first after 24 hours, so repeated deletions do not consume the quota ahead
of new omissions. Normal listing observations can restore a parent immediately.

After an issue 404, sync checks the issue list with the same credential
and confirms the repository identity before recording unreadability. Lost repository access, 403 responses, rate limits,
server errors and network failures leave visibility unchanged.

Local thread lists, search, cluster views, status counts and the TUI omit
threads with unresolved availability evidence. A successful same-identity
observation restores visibility. GitHub state, canonical IDs, content, local
overrides and cluster history survive. Use `--include-unavailable` on a list,
search, cluster read or the TUI to inspect the latest reason. Closed-thread
filters still apply independently.

```sh
gitcrawl threads owner/repo --include-unavailable --include-closed --json
gitcrawl search issues "install" -R owner/repo --include-unavailable --json number,title,availability
gitcrawl sync-failures owner/repo --json
```

The native failure ledger retains the transfer destination. Portable exports
carry the thread ID and reason only when omitting that ledger. Older exports
without either source cannot identify unavailable threads.

## Immutable pull request evidence

PR detail enrichment pins the full base and head commit SHAs returned by GitHub
and reads files and commits from the comparison of those immutable revisions.
It never builds a revision from the moving `/pulls/N/files` or `/pulls/N/commits`
endpoints, so an A→B→A force push cannot mix file pages from different heads.
Those endpoints are read only to verify that the numbered PR's file names,
blob SHAs, statuses, statistics and patches, and its ordered commit SHAs, match
the pinned comparison. A comparison can use a different merge base from the
PR; matching counts alone do not establish that it represents the PR's diff.
Any mismatch fails without storing either candidate. This adds verification
requests even when the comparison itself fits on one page.
Checks and workflow runs are still observations for the selected head, not
immutable claims about their future status.

GitHub comparisons expose at most 300 changed files. Above that limit, or if
file counts, commit totals, pagination or the expected head do not match, the
command records an explicit `pull_request_details` failure and preserves the
previous complete evidence. It creates no new full revision from partial data.
PRs above 250 commits are likewise unsupported and fail closed because the
numbered PR commit endpoint cannot verify complete membership beyond that cap.
An open PR can be reduced before retrying. Historical PRs above these limits
remain incomplete until a separately qualified Git acquisition path exists;
there is no fallback to moving PR pagination. Transports that do not support the
comparison endpoint report failure rather than silently weakening this contract.

For private repositories, GitHub App and fine-grained token credentials need
**Contents: read** in addition to **Pull requests: read** for comparison access.
Existing credentials limited to pull requests must gain this permission before
PR detail enrichment can resume. An inaccessible comparison reports this
requirement while retaining the underlying error; a 404 can also mean one of
the pinned commits is unavailable. The managed App acquisition permissions
already include both grants. Public comparisons require no additional grant.

## Conditional listing cache

Direct authenticated REST syncs keep disposable page caches under
`cache_dir/http-pages`. Each cache is partitioned by API origin and credential,
and keyed by the complete URL, API version and Accept header. Bodies and Link
pagination metadata are retained together, so a 304 response can supply the
same page without spending GitHub primary quota. Every run still contacts
GitHub to validate each page; there is no offline freshness claim.

A missing, corrupt, oversized or unwritable cache falls back to unconditional
reads. `sync --force` bypasses validators and refreshes cached bodies. Deleting
`cache_dir/http-pages` is safe; it contains no authoritative archive state.
Files use private permissions and contain potentially private issue data; do
not publish or share this directory. Tokens are never stored in cache files or
names. Octopool and GitHub App acquisition keep their own transport contracts;
this cache does not wrap them or GraphQL, repository metadata or child lists.
