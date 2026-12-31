# Changelog

## Unreleased

## 0.24.3 - 2027-01-01

**Gitcrawl uses less memory when indexing a checkout, uploading commit history and sorting issue clusters.** Terminal output keeps labels on one line and shows control characters as codes.

- Reduce memory allocations when indexing files in a local Git checkout.

- Use less memory when uploading commit history and repairing parent records. Reuse each checked page for delivery and retries.

- Use less memory when sorting issues and pull requests in the cluster browser.

- Update CrawlKit to 0.20.2 while keeping existing XDG archives and legacy config discovery. Explicit broken config links report an error before selecting an archive. Legacy update-check cache entries without a release source need one successful refresh. Thanks @dependabot[bot] for the 0.20.1 update.

- Text output: show control characters in names and messages as codes and keep labels on one line.

## 0.24.2 - 2026-12-22

**Highlights:** Since v0.1.0, `gitcrawl init --db --help` could redirect all later commands using that configuration to a database named `--help`. An empty `--db` could switch them to the default database, and an empty `--config` could make `configure` overwrite your default settings.

**Update scripts** — Omit optional flags and their values when empty. Blank arguments now exit with code 2, except for `configure --embed-base-url ""`, which still clears the override. If a script needs a specific archive, stop when its path is empty. Running bare `init` still selects defaults.

**Check your settings** — Upgrading leaves saved settings in place. If you passed an empty `--config`, run `gitcrawl status --json` without that flag in the script’s original environment. Check `config_path` for the file selected by `GITCRAWL_CONFIG` or the platform default. Compare its settings with a known-good copy and restore any changes, even if repository counts look right.

**Recover a redirected local archive** — Pause writes and run `gitcrawl status --json` with the affected configuration. A surprising `database_path` or missing repositories and threads can reveal a redirect even when the state says `current`. Keep both databases. Restore the configuration from backup or set `db_path` in the file at `config_path` to the original database’s absolute path and restore other changed settings. Check for a `GITCRAWL_DB_PATH` override and verify the path and counts again before resuming writes. Updates made in the other database stay there.

- Prevent `init --db --help` and blank paths from redirecting future commands to the wrong database. Help exits without making changes, blank filters and limits fail before widening a search or sync, and values such as `--query "- first item"` still work.
- Add regression checks that older observations preserve review thread membership and that changing private curation reasons leaves retained cluster identities unchanged. Thanks @vincentkoc.

## 0.24.1 - 2026-12-22

**Highlights:** Code indexing could silently use a different checkout when a directory name ended in whitespace or a Git hook set another worktree or index. Gitcrawl now indexes the checkout you selected.

**Upgrade step** — Run `sync` once before your first `capture` after upgrading. Older quota records don’t say which GitHub API endpoint they came from.

- Keep code indexing on the requested checkout when a directory name ends in whitespace or a Git hook sets a different worktree or index. Preserve whitespace when verifying portable stores too.
- Keep quota data for capture and PR detail filling separate by GitHub API endpoint. Run sync once before the first capture after upgrading.
- Wrap long paths and flags in documentation tables so every column stays visible on narrow screens.
- Update the Docker build and runtime images to Alpine 3.25.

## 0.24.0 - 2026-12-21

**Highlights:** Gitcrawl now hides unavailable threads by default. Use `--include-unavailable` to see them and why they were hidden.

- Hide transferred, deleted and unreadable threads from local lists, search, cluster views, counts and the TUI until observed again. Use `--include-unavailable` to see why. Thanks @saariuslystoned.

## 0.23.0 - 2026-12-21

**Highlights:** Keep collecting when GitHub can’t find a thread, use less memory for local searches, and include Go 1.27.5 security fixes.

- Record bounded lifecycle history gaps when GitHub explicitly cannot find a selected parent, preserving prior pages and resuming collection without claiming complete history.
- Reduce memory use when searching local issues and pull requests, especially for large result sets.
- Speed up the cluster browser when showing many closed groups with distinct members.
- Update go-keyring to v0.2.9 so remote auth can read supported UTF-16 credentials stored by Windows tooling. Thanks @dependabot.
- Allow guarded Octopool cycles to resume a checkpointed run within the same bounded reporting window.
- Require the Octopool installation quota guard for scheduled PostgreSQL acquisition under systemd.
- Allow scheduled PostgreSQL lifecycle collection to overlap the preceding window while preserving its saved cursor.
- Preserve explicitly empty GitHub thread bodies as empty text in PostgreSQL acquisition.
- Retry temporary GitHub GraphQL gateway failures during App acquisition within the existing request and quota limits.
- Retry temporary GitHub App quota-probe failures before dispatching a request, while preserving the installation quota reserve.
- Preserve cancellation when an Octopool read concurrently fails before its retry deadline.
- Reduce memory allocations when grouping threads with a maximum cluster size.
- Build with Go 1.27.5 to include the latest standard-library security fixes in the Go 1.27 series.
- Update CrawlKit to v0.19.1, SQLite to v1.64.0, golang.org/x/sys to v0.51.0, and setup-node to v7.2.0 while retaining the Go minimum and SQLite's matching libc runtime. Thanks @dependabot.
- Preserve timeouts and interruptions during scheduled code indexing when macOS temporarily denies a check for remaining Git processes.
- Refresh terminal width, text, and SQLite support libraries while keeping the SQLite runtime on its required libc version.
- Development: use the tiny AWS Crabbox class and automatic root disk sizing for routine checks.

## 0.22.0 - 2026-12-09

**Highlights:** Retain missing-thread availability evidence, revalidate REST listings with conditional caching, and verify immutable PR revision evidence.

- Probe missing open threads after complete REST listings and retain distinct transfer, deletion and unreadability evidence; resolve markers on successful restoration without changing canonical Issue IDs. Thanks @saariuslystoned.
- Revalidate direct REST issue-list pages with private credential-partitioned caches; preserve pagination on 304 responses and refresh unconditionally with `--force`. Thanks @saariuslystoned.
- Pin PR file and commit acquisition to immutable base/head comparisons, verify numbered-PR evidence before recording it, reject incomplete API coverage, and explain the private-repository Contents read permission. Thanks @saariuslystoned.

- Refuse duplicate repository archives under capitalization variants or renamed aliases of the same GitHub repository ID, preserving existing archives and naming the original spelling. Thanks @saariuslystoned.

## 0.21.0 - 2026-12-05

**Highlights:** Add public-organization history and PostgreSQL cluster workflows, improve shared GitHub App quota accounting and recovery, and update security scanning.

- Publish public organization grants without collecting history, and coordinate withdrawals with the reader’s final response dispatch.

- Schedule public organization history inside the existing analytics owner, with repository-bound hydration, resumable turns and an expiring public grant inventory.

- Use the existing managed GitHub App for public-catalog renewals, report their actual quota observations, and rotate more public repositories within the existing bounded backfill window.

- Prepare a first PostgreSQL cluster snapshot from a reviewed draft using the existing seed format.

- Reconcile a saved PostgreSQL cluster draft with retained identities and local overrides before publication.

- Import matching retained Gitcrawl vectors into the PostgreSQL cluster cache without calling an embedding provider.

- Build bounded cluster candidates from pinned PostgreSQL inputs and exact cached vectors.

- Measure sealed PostgreSQL PR file and commit evidence alongside cluster inputs and report missing PR coverage.

- Collect version-checked PR file and commit pages through the PostgreSQL writer with quota-guarded GitHub reads.

- Read pull request files and commits with resumable REST page cursors.

- Optionally verify retained comment observations at the same PostgreSQL pin as the cluster input measurement.

- Charge the confirmed GitHub App GraphQL query cost when the response reports an earlier reset, while preserving the shared reserve through the later reset.

- Report which GitHub App GraphQL quota reset comparisons kept a shared reservation in the multi-turn acquisition diagnostics.

- Preserve shared GitHub App GraphQL charges across a later admitted quota window and settle acknowledged costs against that window.

- Offer shared GitHub App GraphQL quota settlement counts in multi-turn acquisition JSON.

- Recognize confirmed shared GitHub App GraphQL costs on rejected responses while keeping their data rejected.

- Settle shared GitHub App GraphQL reservations using the provider's acknowledged query cost when response headers leave the charge unconfirmed.

- Coordinate the GitHub App quota reserve across acquisition workers on one host, retain unsettled charges, and prevent transport retries from spending them twice.

- Report the saved PostgreSQL revision when incremental collection stops before its next acknowledged page.

- Distinguish archive conflicts, rate limits, and outages from Cloudflare Access login errors without printing protected response bodies.

- Retry a confirmed interrupted GitHub App REST read once after checking the quota reserve again.

- Include the active archive publication and server warnings in cloud doctor output.

- Resume saved PostgreSQL commit scans without looking up the current default branch again.

- Show the PostgreSQL publication pin in cloud status and preserve the distinction between sync and ingestion times.

- Deliver a reviewed PostgreSQL cluster bootstrap bundle using the receiver's durable receipts.

- Reject REST pagination that repeats or goes backward before committing page progress.

- Measure PostgreSQL-backed cluster inputs at one completed archive pin without exposing thread text or calling an embedding provider.

- Retry the GitHub App REST quota probe once when GitHub briefly returns the expired window after reset, while preserving the 50% reserve.

- Opt in to the Octopool installation quota guard for PostgreSQL acquisition on both REST and GraphQL.

- Resume PostgreSQL conversation, commit, and lifecycle turns from the Octopool systemd acquisition template.

- Keep commit acquisition moving when GitHub rounds the lower time bound down to the previous whole second.

- Refresh an expired GraphQL quota snapshot during GitHub App acquisition startup while preserving the 50% reserve.

- Emit bounded GitHub failure diagnostics on stderr for JSON acquisition runs, including HTTP status and quota guard evidence when available.

- Use the shared Crabbox skill for maintainer proof instead of a vendored workflow copy; document installation and preserve repository approval rules.

- Stage weekly and PR CodeQL workflow coverage for Actions, Go, JavaScript/TypeScript, and Python, preserving Go autobuild with the module toolchain, for the managed security-setup cutover.

- Refresh expired GitHub App REST quota before acquisition requests while preserving the 50% reserve.

- Update the pinned TruffleHog action and scanner image to v3.100.1. Thanks @dependabot.

- Update CrawlKit to v0.19.0, terminal libraries to their current compatible releases, and both CodeQL actions to v4.39.5 while retaining the Go minimum and matching SQLite runtime. Thanks @dependabot.

## 0.20.0 - 2026-11-26

**Highlights:** Add resumable PostgreSQL acquisition and cloud readers, scoped GitHub App credentials, and bounded Octopool collection for conversations, commits and lifecycle events.

- Keep scheduled native code indexing running when its Git cache grows, preserving the existing acquisition gate.

- Support an exclusive upper bound for historical commit backfills while preserving the scheduled acquisition checkpoint.

- Document the shared OpenClaw archive API as the maintainer setup path and retain portable Git stores for recovery and user-owned snapshots.

- Use one PostgreSQL state read per acquisition turn for both mode selection and dispatch.

- Let a GitHub App acquisition supervisor send one repository's credential through a private pipe.

- Allow a bounded acquisition batch to yield before the next incremental window so a scheduler can service another repository.

- Let a PostgreSQL GitHub acquisition invocation reuse one provider session across several bounded reporting turns for the same source.

- Let GitHub App supervisors qualify multiple public repositories with one organization catalog lookup and mint a separate read-only token for each repository.

- Publish the native code index commit gate atomically so a scheduled run cannot mistake a partially written digest for a mismatch.

- Run scheduled PostgreSQL conversation, commit and lifecycle collection for archives without a historical selection file.

- Support a distinct reader credential for scheduled lifecycle candidate queries served by a separate archive reader.

- Collect scheduled closure, reopen and merge events for changed PostgreSQL parents, including older issues and pull requests, across bounded resumable batches.

- Keep the verified commit, time and actor of merged pull requests available to PostgreSQL archive readers across issue refreshes.

- Let PostgreSQL acquisition run and page commits wait up to `--commit-timeout` (default 10 minutes) for server-side publication checks, instead of the 30 second bound that canceled large final pages.

- Seed native archives with scoped GitHub App read credentials and request-level quota reserves, retaining completed rows when a bounded sync stops.

- Let bounded PostgreSQL acquisition use a public-repository GitHub App token minted by a separate root supervisor, keeping the private key out of the collector and reserving half the installation's observed REST and GraphQL quota.

- Rotate admitted PostgreSQL reporting turns across conversations, commits, lifecycle events and historical batches, resuming unfinished native runs before advancing the schedule.

- Export bounded, resumable updated-parent identity inventories through Octopool, including older threads with recent activity, without exporting provider bodies or claiming historical coverage.

- Route commit history and associated PR reads through Octopool’s repository scope while verifying the pinned commit identity.

- Use repository-scoped Octopool queries for GitHub lifecycle acquisition so issue closures, reopens, and PR merges can reach PostgreSQL.

- Refresh the Node.js documentation build, CI snapshot builder, and Dockerfile frontend without changing Gitcrawl runtime dependencies.

- Update the pinned TruffleHog action and scanner image to v3.99.9, plus terminfo, x/text and memory dependencies, preserving the Go minimum and matching SQLite runtime. Thanks @dependabot.

- Discover missing parent identities with bounded, resumable Octopool repository pages, without opening SQLite or using personal GitHub credentials.

- Recover interrupted parent scans from the API's bounded progress field when the preceding supplemental run is omitted from active state.

- Preserve resume and completion recovery for existing lifecycle runs that predate parent-checkpoint retention.

- Resume a parent acquisition interrupted before its first page after a completed lifecycle or commit scan.

- Preserve parent progress across lifecycle and commit scans, and recover a lost final commit acknowledgement without requiring a new lower bound.

- Collect pinned default-branch commits and complete associated-PR attribution through Octopool into resumable PostgreSQL pages, without local archive writes or advancing parent coverage.

- Collect selected closure and merge timelines with resumable PostgreSQL checkpoints, exact parent versions, and no local archive writes.

- Read bounded GitHub lifecycle pages through Octopool, retaining exact event JSON and cursor metadata for PostgreSQL acquisition without local archive writes.

- Preserve configured cloud readers when `init` is run without an explicit storage target, instead of silently creating a local SQLite archive.

- Route the inactive five-minute GitHub acquisition service through the PostgreSQL API and Octopool, with separate API/provider credentials and no SQLite or delivery dependency.

- Read `threads` from the configured PostgreSQL archive in cloud mode, preserving selected numbers, local closure filters, limits and full native fields without a SQLite fallback. Remote status reports the service schema.

- Add PostgreSQL parent-only repair from audited identities, with batched Octopool reads, resumable progress, and preserved child evidence and coverage horizon.

- Add a bounded Octopool GraphQL parent reader for up to 50 selected issue or pull-request numbers, preserving full returned fields and distinct provider identities without fetching children.

- Add bounded PostgreSQL-only `acquire-api` collection through Octopool, with durable run and child-page checkpoints, stable native identities, and fixed historical selections that preserve the incremental horizon.

- Expose bounded repository REST pages and reusable full-field mappings for acquisition through an external checkpoint owner, without opening a SQLite checkpoint.

- Add read-only retained snapshot measurement and bounded seven-table seed export without arming a change journal, creating an outbox or contacting a provider.

- Retry truncated or reset Octopool response bodies within the existing three-post allowance, retain private error causes, and let the hydration operator return exit 75 only when all attempts fail with eligible transport errors.

- Let the bounded hydration operator distinguish exhausted connection-reset retries (exit 75) while retaining every substantive parallel failure.

- Retry pre-response Octopool connection resets within the existing three-request read budget and backoff, preserving credentials, deadlines and terminal handling of other transport failures.

- Add read-only `delivery measure-seed` sizing for the exact native seed scope, without materializing rows, creating an outbox or contacting a provider.

- Recover exact Octopool oversized REST-page rejections by restarting pagination at smaller page sizes down to one, preserving complete rows and provider Link ordering. Other errors remain terminal.

- Recover oversized Octopool conversation responses with a compact identity/freshness query and complete same-pool REST pagination, without changing other rejection behavior or clipping content.

- Add read-only `delivery verify-report` to compare all seven full current API tables with a frozen qualified outbox, using canonical typed inventory hashes, one publication pin and explicit row/byte/deadline bounds. No capture, delivery or source mutation runs.

- Retry typed Octopool relay storage failures for read-only REST and conversation GraphQL acquisition, with at most three relay requests per read and cancellation-aware bounded backoff. Other relay rejections remain terminal; no direct GitHub fallback is used.

- Preserve the same bounded, allowlisted relay rejection reasons in Octopool GraphQL acquisition as REST, without exposing private details or changing retries.

- Avoid exhausting Octopool acquisition retries when a PR and its unchanged REST backing issue have different update timestamps; retain fresh parent metadata and retry actual REST changes.

- Show bounded transport failure reasons in REST Octopool acquisition errors, matching GraphQL diagnostics without exposing private relay details or changing retry behavior.

- Show known, bounded Octopool HTTP 424 fallback reasons while keeping private relay messages and unknown diagnostics hidden.

- Preserve REST Octopool transport error causes for timeout and cancellation classification without exposing private diagnostics.

- Preserve safe transport failure details and cancellation identity during concurrent Octopool hydration, and cap conversation batches at 20 to fit the relay fragment-expansion limit.

- Stream full Octopool inventories through authentic GitHub cursors and a private SQLite page/completion checkpoint, overlapping acquisition with bounded native hydration and resuming without refetching completed pages.

- Add explicit discovered-ID reconciliation, bounded parallel acquisition with serial native writes, and parent freshness checks for long-running Octopool hydration.

- Bound single-batch hydration pilots to selected REST issue metadata instead of scanning the whole repository.

- Add an operator-only, bounded Octopool conversation hydration tool using fresh REST identities and complete pooled GraphQL or REST child data. Preserve live empty-body comments and edits during native sync.

- Preserve selected-repository Octopool pagination when GitHub returns immutable numeric repository URLs.

## 0.19.0 - 2026-11-15

**Highlights:** Opt-in Octopool sync, bounded resumable native delivery, filtered portable exports, and sync privacy and Go security fixes.

- Add explicit `sync --octopool` REST acquisition for public repositories using an existing caller session, without direct GitHub fallback or GraphQL/PR-detail enrichment.
- Build with Go 1.27.4 to include the standard-library fix reported by GO-2026-6859.
- Use direct independent OpenClaw subagent review, removing the repository's scripted review integration and automated reviewer dispatch while retaining P0–P3 review and validation.
- Run documentation checks on a single-CPU Ubuntu container, preserving the existing tests, link validation, and five-minute limit.
- Update SQLite to v1.62.0 with its matching libc v1.80.1 and x/sys to v0.50.0, retaining the Go 1.27.2 minimum. Thanks @dependabot.
- Reject transferred issues during exact-number sync before they can overwrite another archived thread; preserve repository-rename redirects. Thanks @saariuslystoned.
- Retry secondary GitHub rate limits without `Retry-After` after one minute, and stop further sync acquisition when REST or GraphQL rate limiting persists. Thanks @saariuslystoned.
- Exclude unsubmitted review bodies and draft inline comments from REST sync, GraphQL history, and analytics review-state collection. Thanks @saariuslystoned.
- Explain missing local repositories with a sync command, and reject unsupported GitHub search qualifiers instead of silently returning misleading results. Thanks @saariuslystoned.
- Clarify that refresh embeds and clusters open threads by default, isolate the configured-host quota test from ambient credentials, and stabilize concurrent snapshot test cleanup. Thanks @saariuslystoned.
- Add inactive Octopool acquisition service/timer templates that resume qualified incremental checkpoints, with per-source locking and bounded execution. No collector or scheduler is activated.
- Add inactive per-source Linux delivery service/timer templates with explicit measured limits, persistent locking and publisher-only credentials. Installation and activation remain separate operator steps.
- Add bounded `delivery cycle` for qualified incremental outboxes: resume saved changes, capture one native interval, then deliver under one deadline, with phase results and stable-idle suppression. No acquisition or schedule is activated.
- Add copy-only `portable export --since` with open and uncertain thread retention, recent comment parent selection, child closure, explicit subset metadata and cleared repository completeness checkpoints. Ordinary exports are unchanged; no collector or publication is activated.
- Add explicit resumable `delivery deliver-clusters` with full saved-bundle validation, current native public/exclusion checks at each request, exact receipt offsets for repeated snapshots and receipt-validated staged/partial/complete status. No provider acquisition or schedule is activated.
- Add bounded offline `delivery stage-clusters` and read-only `cluster-status`, preserving exact exported request bytes, explicit current source custody and private outbox isolation. No sender, source migration or publication is activated.
- Add bounded offline public durable-cluster export from existing native data, preserving membership, representatives, exclusions and unknown historical qualification. The four-table seed uses exact request bytes and a content digest without inventing a journal cursor; no receiver, collector or schedule is activated.
- Add explicit Octopool incremental sync from qualified native checkpoints. Complete all-state comment runs preserve their initial coverage cutoff and advance only after successful acquisition; missing checkpoints require an explicit bootstrap instead of a full crawl. No schedule is activated.
- Add an explicit schema-3 report outbox upgrade with bounded native change staging, exact multipart retries and atomic baseline promotion after final receipt. The incremental sender rechecks current policy before each request and retains unfinished captures for resumption; no schedule is activated.
- Recheck retained parent node identities before seed and incremental child delivery, including globally excluded nodes whose native parent has since been removed.
- Add bounded native incremental report capture against a pinned qualified inventory, including parent/exclusion dependency changes, snapshot-consistent typed rows and explicit stale-source holds. No ingestion schedule is activated.
- Add an explicit, bounded seed-outbox inventory migration that reuses fully receipted saved requests, retains original seed evidence and native tokens, and atomically builds compact typed fingerprints and parent/node lookup metadata.
- Add bounded private native change-request preparation with typed v1-to-v2 range validation, exact multipart cursor chaining, duplicate-key refusal and explicit empty checkpoint batches. No delivery or collector is activated.
- Recheck seed-outbox schema identity inside every operation so an already-open seed-only handle refuses an explicitly migrated or foreign outbox without exposing requests or recording receipts.
- Bind private report inventory fingerprints to the existing seven-table wire layout with shared typed key/row hashing and receiver-matched vectors.
- Add explicit, deadline-bound native report index preparation for reverse node-policy lookups, preserving SQLite scalar comparison semantics without index construction on ordinary archive open.
- Journal native comment keys, child observation memberships and global node exclusions for incremental reporting; repair legacy tracking modes on writable open, report stored modes, and require complete row tracking before native capture.
- Add explicit private `delivery stage-seed`, read-only `delivery status`, and resumable `delivery deliver` commands with required bounds, lazy named service credentials and content-free partial results. Runtime config, GitHub auth, release checks and implicit upgrades are bypassed.
- Add explicit resumable native GitHub seed delivery with current-policy checks after credential acquisition, whole-seed completion checks, exact-byte retries and receipt-only qualification. No collector or schedule is activated.
- Add a bounded read-only native delivery policy checker for staged thread/raw-node references, preserving source incarnation checks and global owner exclusions while allowing ordinary acquisition progress.
- Add a separate private seed outbox with exclusive creation, exact request bytes and native provenance across reopen, and atomic receipt-only baseline qualification. No sender, native writes or CLI is activated.
- Add bounded in-memory packing of private native reports into deterministic GitHub seed requests, preserving native identity and typed rows without delivering or qualifying a baseline.
- Add a pure private projection of native report captures, preserving typed scalars, raw evidence and publication timestamps while keeping physical file identity local.
- Add a bounded read-only native report snapshot API with complete scoped inventories, publication timestamps and exclusion evidence, without advancing acquisition or delivery state.
- Support human Cloudflare Access reader login with endpoint-bound gateway requests and separate reader-session keyring storage.
- Retry transient HTTP 502/503/504 responses for bodyless content GETs with bounded waits, without replaying completed pages or bypassing quota and credential guards.
- Use decimal REST Issue IDs for every synced thread, including GraphQL PR history, while retaining provider PR/node IDs as evidence and stable local row IDs.
- Show opener failures when opening a representative URL from the TUI action menu.
- Run Linux coverage, SIMD and scalar fallback suites, and durable SIMD parity concurrently while preserving every failure gate.

## 0.18.0 - 2026-11-05

**Highlights:** Opt-in change tracking for incremental archive readers, clearer CLI argument errors, and native maintenance reliability fixes.

- Add an opt-in reader change contract (`gitcrawl change-contract`). In-store triggers journal every insert, update and delete of the tables Clawmmunity's research reader and history captures read, with row keys, in the writer's own transaction and from every writer binary. A bounded log, a generation for unexpressible rewrites and a documented reader algorithm let a consumer skip unchanged families and rebuild changed ones incrementally. Portable and cloud snapshots strip it.
- Reject ignored `--match`, `--sort`, and `--order` options in `search issues|prs` with usage exit code 2. Remove these options from migrated invocations; they never changed local search results.
- Reject the inert `--include-code` option on `sync` and `refresh` with usage exit code 2 before loading configuration or starting a stage. Remove this option from existing invocations; code hydration was never performed.
- Reject unsupported embedding bases before task selection so empty repositories no longer report successful embedding for unsupported configurations. External vector bases remain available for clustering.
- Reject unavailable command names such as `completion` and `sync-status` as unknown commands with usage exit code 2 instead of a runtime placeholder error.
- Stop advertising the unimplemented `sync-status` stub as a legacy alias in launcher metadata. Use the supported `status --json` command.
- Return usage exit code 2 for invalid `cluster` and `refresh` clustering-shape options, matching other invalid CLI arguments.
- Close maintenance SQLite connections after vector verification, including rejected imports.
- Close native code and cluster producer output pipes when rejecting prepared receipts, including producers that have already exited.
- Update Kong to v1.17.0 and SQLite to v1.61.1, retaining the matching SQLite runtime and Go 1.27.2 minimum.
- Run the native code and maintenance Python regression suites in Linux and macOS CI, alongside the existing cluster overlay check.
- Run SIMD and forced-fallback CI suites concurrently, preserving both test commands and failing validation if either suite fails.
- Refresh CI Go caches when validation workflow inputs change so newly added compiler experiments and analysis tools can be cached.

## 0.17.0 - 2026-10-23

**Highlights:** Smaller portable-store updates with split archives, inspectable cluster-candidate generations, and SQLite reliability fixes.

- Add `portable export --compression split`, which publishes the uncompressed portable database as verified 32 MiB parts so Git stores each new generation as a small delta instead of a new 68 MB gzip blob. Refresh, init, status and recovery read split stores; older readers refuse them and keep their last good mirror. After advancing to a split generation, strict refresh geometrically repacks recent objects so subscribers also keep each generation as a delta, skipping a loose backlog of more than 512 objects. Raw and gzip stores are still never repacked.
- Record every accepted native cluster run's complete computed partition as an immutable, run-scoped `gitcrawl.cluster-candidates.v3` generation, with observed overlaps to durable groups, and select it atomically. Quarantined candidates are visible in this domain without changing durable IDs or their history. Add `cluster-candidates` (also in the native reader) and `--rollback`.
- Let the native code producer publish from a captured upstream commit when core progress is fresh, even while provider coverage is incomplete. Retries and coverage are not changed.
- Request `synchronous=FULL` on every SQLite connection and, on macOS, `fullfsync` for commits and checkpoints. Go test binaries skip the macOS full flush.
- Update CrawlKit to v0.17.3 so SQLite lock waits honor context deadlines, with SQLite 3.54.1 and the matching runtime dependency.
- Keep the cloud snapshot privacy regression compatible with SQLite 3.53 and 3.54 by explicitly preserving nested JSON arrays across subqueries.
- Update the pinned TruffleHog secret-scanning action to v3.99.3. Thanks @dependabot.

## 0.16.0 - 2026-10-20

**Highlights:** Time-filtered neighbor discovery, Go security fixes, and reliable large-result lookups.

- Add `neighbors --open-at`, `--created-after`, and `--merged-after` to filter similar rows by time before ranking, with thread metadata and a complete-sync watermark in the output. Thanks @masatohoshino.
- Build with Go 1.27.3 to fix the reachable crypto/x509 certificate-validation vulnerability GO-2026-6809, retaining the Go 1.27.2 language minimum.
- Fix large neighbor and search result lookups failing with SQLite's SQL variable limit. Thanks @masatohoshino for reporting.
- Update the D-Bus dependency used by Linux credential storage to v5.2.4, retaining the Go 1.27.2 minimum.
- Move macOS CI to Xcode 27 while preserving macOS 13 compatibility, and verify Intel release binaries explicitly under Rosetta.
- Refresh the vulnerability scanner and dead-code checker to their current compatible releases, retaining the Go 1.27.2 minimum.

## 0.15.2 - 2026-10-16

**Highlights:** Reliable local database initialization inside Git worktrees and refreshed dependencies.

- Create a missing local database during `init` when the path is inside a Git worktree. Leave an existing database unchanged, and leave a gzip portable source without a raw database file unchanged. Thanks @SebTardif.
- Compare analytics retry deadlines correctly when fractional-second precision differs, so already-due recovery work is not briefly deferred.
- Update CrawlKit to v0.17.0 and the ANSI helpers to v0.11.9, retaining the Go 1.27.2 minimum; refresh the Node setup, GoReleaser, app-token, and secret-scanning actions. Thanks @dependabot.
- Add an explicit release workflow dry run that builds, signs, and verifies artifacts without publishing.

## 0.15.1 - 2026-10-11

**Highlights:** Faster embedding on large archives, reliable local database setup, and Go security fixes.

- Speed up `embed --include-closed` on large archives with indexed candidate pagination, preserving ordering and limits and adding the index automatically without a schema version bump. Thanks @masatohoshino.
- Initialize the local database during `init` so fresh installations are ready to use, while preserving remote and portable sources. Thanks @RomneyDa.
- Update the Go source and Docker build minimum to 1.27.2 to resolve vulnerability scan failures. Thanks @RomneyDa.

- Load the analytics discovery receipt beside the resolved config, including `GITCRAWL_CONFIG`, instead of the working directory. Thanks @SebTardif.
- Update `golang.org/x/sys` to v0.49.0 and `go-runewidth` to v0.0.31, retaining the Go 1.27.2 source-build minimum.
- Update the indirect `go-strftime` dependency to v1.1.0, retaining the existing Go runtime floor.
- Update the TruffleHog secret-scanning action to v3.98.0. Thanks @dependabot.
- Use one shared autoreview installation from `openclaw/agent-skills`; repository entrypoints now receive upstream fixes without copied helpers or test suites.
- Verify every macOS release binary's deployment target before signing and publication to preserve macOS 13 compatibility.

## 0.15.0 - 2026-10-01

**Highlights:** Exact owner-directed archive removal with durable collection exclusions.

- Add `purge-threads` with exact owner-selected plans, atomic local removal, and durable collection exclusions. Thanks @hannesrudolph.
- Update CrawlKit to v0.16.7. Thanks @vincentkoc.

## 0.14.0 - 2026-09-30

**Highlights:** New `gitcrawl analytics` commands for publication repair, actor evidence, and continuous collection with durable review-state recovery.

- Add `gitcrawl analytics` for publication repair, actor evidence, continuous collection, and durable review-state recovery with separate core/enrichment coverage and private failure receipts. Thanks @hannesrudolph.
- Update CrawlKit to v0.16.6 for faster vector validation in the TurboVec search backend.
- Update the transitive golden-test helper to its v0.1.0 release.

## 0.13.0 - 2026-09-28

**Highlights:** New `gitcrawl metrics` commands for repository headline history, and much faster clustering and exact neighbors.

- Add `gitcrawl metrics collect|import|status --config metrics.json` to keep stars, forks, subscribers, open issue/PR counts, completed-day clones, and stable releases in a separate private SQLite store, with atomic imports, preserved unknown values, daily corrections, partial-result reporting when quota runs out, and JSON output. Thanks @hannesrudolph.
- Prepare vectors once for 2.6× faster cluster scoring and 2.0× faster exact neighbors; enable `GOEXPERIMENT=simd` in release builds for a further 2.6×/1.7× on Apple M3 Ultra (1,024 dimensions).
- Reject GraphQL history pages whose continuation reports a different total count, so a comment deleted mid-pagination can no longer leave a stale conversation marked complete.
- Keep arguments after `--` literal (for example `gitcrawl search -- --flag-like-text`) instead of treating them as options.
- Load TUI neighbors for a selected closed thread that has a stored embedding instead of reporting it missing.
- Disable automatic Git maintenance during portable-refresh fixture setup so temporary repositories do not launch detached cleanup work.

## 0.12.0 - 2026-09-24

**Highlights:** Batched GraphQL conversation history, including standalone inline review comments.

- Add opt-in `sync --graphql-history` for batched issue and PR conversations with complete nested pagination, standalone review-thread comments, exact provider IDs, bounded retries, and GraphQL point receipts. Thanks @hannesrudolph.

## 0.11.0 - 2026-09-22

**Highlights:** Lower-disk portable exports, preserved body-length metadata, and fewer redundant GitHub comment downloads.

- Add `portable export --consume-source` for exclusively owned, backed-up databases on the same filesystem, avoiding the initial full-size copy while preserving validation and atomic publication. Thanks @obviyus.
- Preserve original thread and comment body lengths when exporting an already pruned portable archive again. Thanks @obviyus.
- Reject mismatched repositories in pasted thread references before reads, syncs, enrichment, local overrides, or TUI jumps, and reject empty selections or list entries that could turn a targeted sync into an unrestricted one.
- Skip unchanged issue-comment downloads on issues and PRs using parent timestamps, comment counts, and completed saved observations; keep PR review and detail data live, and add `sync`/`refresh --force` for a full selected refresh. Thanks @vlsi for the report.
- Order captured comments chronologically when source timestamps have different fractional-second precision, preserving deterministic ties by kind and stable ID.

## 0.10.0 - 2026-09-13

**Highlights:** Explicit cloud archive admission (thanks @vincentkoc), `last_export_at` for portable publication time, and sync that no longer loses completed items when one fails.

- Add explicit cloud archive admission with immutable source, integrity, enrichment, and warning evidence while preserving strict publication defaults. Thanks @vincentkoc.
- Compatibility: report portable publication time as `last_export_at`; `last_sync_at` now describes retained successful sync runs instead of old repository scan checkpoints. Thanks @obviyus.
- Preserve completed issue and PR hydrations when another item fails, with atomic per-item writes, scoped failure resolution, and unchanged successful-sync coverage. Record issue and comment fetch failures in the existing ledger; resolve recovered parent failures even when child fetching still fails. `sync` and `fill-pr-details` return committed counts while exiting nonzero on incomplete acquisition, including quota stops.
- Isolate shared-head workflow failures without discarding unrelated completed items, stop acquisition and post-batch lookups at the first quota-reserve failure, and retain rolled-back item failures by requested family so metadata-only retries cannot clear failed children.
- Consolidate repeated check-run IDs from overlapping GitHub pages, preserving API order and the latest fetched observation instead of failing PR hydration.
- Stop REST pagination when GitHub returns repeated or cyclic next links, preventing repeated requests and incomplete sync results.
- Honor the global `--no-color` flag in the terminal browser.
- Keep the documentation index named Gitcrawl in renamed checkouts, validate same-page links, and escape link URLs exactly once.
- Update SQLite's C-parser dependency to v4.29.6 and pin the automation guide's artifact-upload example to v7.0.1.
- Validate documentation builds before merge, pin CI actions and build tools to verified releases, update govulncheck to v1.8.0, and avoid duplicate cross-platform snapshot builds.

## 0.9.6 - 2026-09-11

**Highlights:** Exact GitHub IDs and retryable portable-store initialization.

- Preserve newly fetched GitHub numeric IDs exactly across REST and GraphQL syncs, including IDs above the floating-point precision limit. Previously stored IDs are not repaired.
- Stage initial portable-store clones before publication so failed Git clones leave the destination unchanged and initialization can be retried.
- Update CrawlKit to v0.16.1, x/sys to v0.48.0 (thanks @dependabot), terminal-width and Go support dependencies, and the deadcode checker; retain Go 1.27.1 and SQLite's required libc v1.75.6.

## 0.9.5 - 2026-09-09

- Update CrawlKit to v0.15.0 while retaining the existing Go 1.27.1 source-build minimum.
- Reconcile observed closures during default sync, retaining successful sweep coverage across offline periods without retiring omitted threads.
- Fill bounded embedding runs from older eligible threads when newer vectors are already current.
- Exclude raw comment and review-thread revision payloads and sync failure diagnostics from cloud SQLite snapshots while preserving canonical bodies, history rows, and PR patches without changing the source archive.
- Add `sync` and `refresh --with pr-metadata` to hydrate PR metadata without fetching unrelated child collections or claiming their coverage.

- Add `--github-token-command` for managed, rotating GitHub credentials during long synchronizations on Unix. Requests and quota reservations use the current credential without changing static authentication or remote-store sessions.

- Stop review-thread GraphQL pagination when GitHub returns an empty or repeated endCursor. Thanks @SebTardif.
- Raise the source-build minimum to Go 1.27.1 for CrawlKit v0.14.8 and align the Docker builder; newly built macOS binaries require macOS 13 Ventura or newer.
- Update SQLite to v1.58.0, compatible Go dependency patches, the Dockerfile frontend to 1.27, and TruffleHog to v3.97.4; retain SQLite's required libc v1.75.6.

## 0.9.4 - 2026-08-30

- Report the actual reset failure when portable-store initialization cannot recover from a dirty merge. Thanks @SebTardif.
- Replace retired `gitcrawl gh` examples with the local archive and Octopool-backed `gh` workflow.

## 0.9.3 - 2026-08-29

- Fix repeated gzip-only portable initialization and add a locked, bounded, preservation-first `portable refresh` subscriber command with automatic Git maintenance disabled across portable operations.
- Preserve writable portable runtime data across refresh and ordinary reads, keep prepared raw replicas updating through publisher transitions, report gzip subscriber status from the usable artifact/runtime, and retain explicit Git config isolation with safe scope diagnostics.
- Reject credential-bearing portable remote URLs while retaining SSH transport usernames.
- Report actionable portable Git failure categories without exposing raw remote or credential-helper diagnostics.
- Update the minimum Go toolchain to 1.26.7, SQLite to v1.57.0, and the current compatible Go dependency closure; keep Go 1.27 on hold until managed CodeQL supports it.
- Refresh govulncheck, deadcode, the Dockerfile frontend, and the docs build's Node runtime.
- Stabilize the coverage gate with direct tests for immutable SQLite reads, PR detail lookups, and vector scopes.

## v0.9.2 - 2026-08-14

- Update the minimum Go toolchain to 1.26.6 to resolve GO-2026-5026, GO-2026-5972, GO-2026-6090, and GO-2026-6218.
## 0.9.1 - 2026-08-10

**Highlight:** `portable export` now produces stable artifact identities — local
ingestion churn no longer changes the output digest, so unchanged data stops
producing spuriously different exports.

### Portable stores

- Add streamlined `portable export` generations with single-pass sanitized compatibility tables and compact final files. Artifact identity now ignores explicit local ingestion churn while retaining exact SQLite SHA-256 integrity, so re-exporting unchanged data yields the same identity. Includes granular progress reporting and clean interruption handling.
- Preserve the full schema in current-state exports, so a restored database matches the source structure rather than only its rows.
- Let `portable export` atomically produce manifest-backed gzip generations with a separate archive byte budget, so growing portable databases stay publishable without moving compression into downstream scripts.

### Dependencies and maintenance

- Update Kong to v1.16.1.
- Update the minimum Go toolchain to 1.26.6 for the latest standard-library security fixes.

## 0.9.0 - 2026-08-08

### Portable stores

- Load manifest-backed gzip SQLite artifacts into the verified runtime mirror, preserving the uncompressed size, digest, and `quick_check` contract when a portable database outgrows GitHub's single-file limit.

### Maintenance

- Rewrite the README around the local-first quickstart and move deeper cloud archive and Docker material into the documentation.
- Update `actions/stale` to v11 and expose its debug-only mode for safe manual policy validation.
- Accept the shared release workflow's leading `./` archive-member notation in local release verification.
- Update CrawlKit to v0.14.6, SQLite to v1.56.0, the current modernc libc and memory releases, and the golden-test helper.

## 0.8.8 - 2026-08-01

### Maintenance

- Move official releases to the shared signed, notarized, independently verified GitHub Actions pipeline while preserving archive names, contents, checksums, and Homebrew delivery.
- Reject SQLite `file:` URIs and `:memory:` consistently for configured and environment-supplied database paths, preserving Gitcrawl's filesystem-only archive contract across driver upgrades.
- Update CrawlKit to v0.14.4, SQLite to v1.55.0, the matching modernc libc runtime to v1.74.4, TruffleHog to v3.96.0, and the current golden-test, profiling, experimental, and modernc compiler helpers.

## 0.8.7 - 2026-07-26

### Portable stores

- Escalate reset-pull repair failures to the reclone fallback with a 15-minute backoff so checkouts with broken Git metadata self-heal instead of requiring manual recovery.

## 0.8.6 - 2026-07-26

### Portable stores

- Remove verified-stale Git index locks during ordinary reads and refreshes instead of treating the checkout as dirty forever.
- Repair a missing portable source database through the standard reset-pull and reclone flow instead of returning a permanent stat error.

## 0.8.5 - 2026-07-26

### Portable stores

- Report writable-command redirects to portable runtime mirrors on stderr and expose `db_target`, `db_target_path`, and `portable_source_db` in `sync`, `refresh`, `fill-pr-details`, and `portable prune` JSON output.
- Publish the pruned database and manifest back to the portable checkout by default so the documented publishing flow cannot commit stale data, with `--no-publish` available for mirror-only pruning.
- Remove temporary SQLite `-wal` and `-shm` sidecars after atomic copies and sweep orphaned aged temp files from portable runtime mirror directories.

### Dependencies and maintenance

- Update `github.com/mattn/go-isatty` to 0.0.24 and `github.com/mattn/go-runewidth` to 0.0.27.

## 0.8.4 - 2026-07-22

### Cached search

- Treat portable runtime mirrors without pruned sync history as stale so `search issues|prs --sync-if-stale` can migrate and refresh them instead of failing on a missing `sync_runs` table.

### Portable diagnostics

- Keep `doctor --json` read-only for Git-backed portable stores by inspecting committed source databases as immutable SQLite files without leaving `-wal` or `-shm` sidecars in the checkout.

### Dependencies and maintenance

- Update the current golden-test helpers, `golang.org/x/exp`, and `modernc.org/libc` patch release.

## 0.8.3 - 2026-07-20

### Highlights

- Close the wave-5 archive data-loss class: partial child responses no longer erase retained pull-request history, and local writes to portable runtime mirrors now survive later commands.

### Archive integrity

- Preserve comments, pull-request reviews, review threads, and commit references as explicit tombstones; comments and review threads retain edit history, and child hydration now merges by identity so only a sourced deletion event deletes an item while a later live observation restores it.
- Preserve migrated writable runtime mirrors across portable-store commands, validate their SQLite health independently from the immutable source manifest, and report compatible schema-v4 portable sources as current.

## 0.8.2 - 2026-07-18

### Highlights

- Refresh the Go dependency closure to current releases for Unicode text handling, the modernc runtime, diff and golden-test helpers, profiling, and Go tooling.

### Dependencies and maintenance

- Update `golang.org/x/text` to v0.40.0, `modernc.org/libc` to v1.74.2, and `modernc.org/gc/v3` to v3.1.5.
- Update `github.com/alecthomas/repr` to v0.5.4, `github.com/aymanbagabas/go-udiff` to v0.4.1, `github.com/stretchr/objx` to v0.5.3, and the current `x/exp`, `x/tools`, golden-test, and pprof revisions.
- Keep CrawlKit on its latest v0.14.3 release and confirm every direct Go dependency, pinned build tool, and GitHub Action is current.

## 0.8.1 - 2026-07-17

### Highlights

- Ship both official macOS architectures through hardened-runtime Foundation signing, Apple notarization, and independent post-packaging verification before release.
- Route embedding and semantic-search traffic through an optional embedding-only OpenAI-compatible endpoint while preserving the shared endpoint fallback. Thanks @larroy.

### macOS release integrity

- Sign each Darwin target as a temporary candidate with the stable `org.openclaw.gitcrawl` requirement, hardened runtime, and trusted timestamp, replacing GoReleaser output only after notarization succeeds.
- Submit every signed candidate in an ephemeral ZIP, require an accepted Apple response with a valid submission ID, and verify the online notarized requirement before packaging.
- Re-verify the Foundation and notarized requirements on both extracted macOS release archives so packaging cannot silently lose artifact trust.

### Configuration

- Add `embed_base_url`, `GITCRAWL_EMBED_BASE_URL`, and `gitcrawl configure --embed-base-url` for embedding-only endpoint routing, with doctor output and documented fallback order. Thanks @larroy.

### Dependencies and maintenance

- Update CrawlKit to v0.14.3, Alpine to 3.24, `actions/setup-node` to v7, govulncheck to v1.6.0, and deadcode to v0.48.0.

## 0.8.0 - 2026-07-17

### Highlights

- Publish cloud archives as content-addressed snapshots through isolated staging, resumable upload, and an explicitly verified reader cutover instead of mutating serving state in place.
- Make revision enrichment and PR/workflow hydration monotonic and evidence-bound so stale, partial, or reordered observations cannot replace newer accepted archive state.
- Add fleet-aware bounded PR-detail hydration with a configurable shared-token GitHub rate-limit floor. Thanks @TurboTheTurtle.
- Add a durable sync failure ledger while excluding it from portable exports by default and redacting error text when explicitly included. Thanks @TurboTheTurtle.

### Cloud publishing

- Stage content-addressed snapshot bundles under isolated identities, stream large SQLite archives in chunks, resume incomplete uploads across processes, tolerate concurrent publishers, and preserve the current reader until explicit cutover.
- Require compatible reader queries, export schemas, complete enrichment and PR-file coverage, readable chunk hydration, scoped credentials, and snapshot-capable manifests before any remote mutation; operators can explicitly accept incomplete enrichment with `--allow-incomplete`.
- Bind staging, resume, publication acknowledgements, bundle digests, status, and post-cutover verification to the publisher's exact snapshot ID so a newer concurrent candidate cannot be mistaken for owned work.
- Update CrawlKit to v0.14.2 for the reviewed snapshot publication APIs.

### Archive and enrichment integrity

- Materialize canonical thread revisions and bind key summaries, embeddings, coverage, and clusters to the latest fully hydrated evidence while rejecting stale, divergent, incomplete, or obsolete projections.
- Track source, fetch, parent, and child evidence clocks with durable observation generations; atomically reserve hydration families and preserve accepted evidence across tied timestamps, delayed arrivals, portable archives, and migrations.
- Fence workflow snapshots by pull-request head and accepted evidence generation, commit sibling runs atomically, preserve verified deletions, and reject regressed or resurrected workflow state.
- Make schema convergence and recovery atomic while preserving legacy freshness floors, observation tuples, portable truncation metadata, incomplete hydration state, and the highest migrated workflow fences.
- Reuse legacy `llm_key_3line` summaries as canonical key-summary evidence, then remove only byte-identical legacy copies from portable exports so archives stay below GitHub's blob limit without regenerating equivalent work or discarding distinct evidence.
- Honor issue draft transitions, hydrate overlap closures, and preserve partial cluster memberships when limited or incomplete inputs cannot justify a full replacement.

### Maintainer workflows

- Add `gitcrawl fill-pr-details` for bounded, resumable hydration of missing PR details, probing the shared token's live `/rate_limit` quota before each guarded request and preserving a configurable reserve. Thanks @TurboTheTurtle.
- Add `gitcrawl sync-failures` and durable retry/resolution tracking; portable exports drop the ledger by default, redact opted-in errors, and securely rewrite current, deleted, and interrupted failure history. Thanks @TurboTheTurtle.
- Ignore cross-repository issue and pull request URLs when building deterministic local cluster edges while preserving documented unqualified `issues/123` and `pull/123` references. Thanks @GongYuanCaiJi.
- Ignore stray ancestor `.git` directories when resolving local databases while preserving verified legacy portable-store worktrees and fail-closed probe errors. Thanks @morluto.

### Release and dependency maintenance

- Verify draft release inventories through exact release and asset API identities while keeping validation operations read-only.
- Update `golang.org/x/sys` to v0.47.0, `modernc.org/sqlite` to v1.54.0, `github.com/mattn/go-isatty` to v0.0.23, and `github.com/alecthomas/kong` to v1.16.0, and replace the unreleased Lip Gloss pseudo-version with stable v1.1.0.
- Update `actions/setup-go` to v7 and TruffleHog to v3.95.9.

## 0.7.1 - 2026-07-09

- Add local, fail-closed packaging and independent verification for official macOS archives signed as `org.openclaw.gitcrawl` by `Developer ID Application: OpenClaw Foundation (FWJYW4S8P8)`, while keeping CI and cross-platform snapshots credential-free and non-publishing.
- Require Go 1.26.5 for the standard-library TLS security fix and add a vulnerability scan to CI.
- Update CrawlKit to the signed v0.13.4 patch release.

## 0.7.0 - 2026-07-06

- Update CrawlKit to v0.13.3 for TOML recursion, panic, and deeply nested input hardening.
- Resolve relative `gitcrawl init` database, runtime, and portable-store filesystem paths before saving them so later SQLite commands open the intended files instead of failing on an invalid URI, and reject unsupported SQLite URI or in-memory `--db` values.
- Add `gitcrawl doctor --locks --json` for read-only SQLite health, sidecar state, and best-effort writer-process diagnostics, keeping archive health distinct from detected activity. Thanks @TurboTheTurtle.
- Add read-only per-repository archive coverage reporting with JSON/table output, repository and missing-PR-detail filters, hydration counts, and explicit failure-ledger availability. Thanks @TurboTheTurtle.
- Report the active executable/build identity and read-only database schema compatibility in `gitcrawl doctor --json`, including actionable drift diagnostics without applying migrations. Thanks @TurboTheTurtle.
- Document the first-run local maintainer archive workflow, including targeted PR hydration, bounded-staleness search, run inspection, and the Octopool boundary. Thanks @TurboTheTurtle.

## 0.6.4 - 2026-06-23

- Drain large Cloudflare D1 table resets before sending row batches so `gitcrawl cloud publish` can tolerate bounded Worker resets.

## 0.6.3 - 2026-06-23

- Compact portable thread label and assignee metadata during store pruning so `gitcrawl-store` refreshes keep GitHub archive payloads below GitHub blob limits.

## 0.6.2 - 2026-06-19

- Use CrawlKit's shared safe tokenized FTS5 query and SQL LIKE builders, treating `%`, `_`, and backslashes literally in fallback searches, and update CrawlKit to v0.13.0.
- Preserve duplicate PR file entries returned by GitHub, including removed and added files sharing one path, as position-keyed snapshots. Thanks @joshka.
- Add `gitcrawl init --runtime-dir` for fully isolated temporary database, cache, vector, and log paths. Thanks @joshka.

## 0.6.1 - 2026-06-19

- Use platform-native default config, data, cache, and log paths for new installs while preserving existing `~/.config/gitcrawl` installs until the new platform path exists; macOS uses Application Support and Caches, while Linux continues to honor XDG base directory variables, thanks @joshka.
- Update `crawlkit` to v0.12.2 for Windows SQLite path support and security hardening; bearer-authenticated non-local remote endpoints now require HTTPS, while loopback HTTP remains supported for local development.

## 0.6.0 - 2026-06-11

- Update `crawlkit` to v0.12.0.
- Add configurable `vector_backend` selection for semantic search and neighbors, including optional Python `turbovec` support when embedding dimensions are divisible by 8, thanks @vincentkoc.
- Mirror the local SQLite archive into the Worker-backed R2 object store during `gitcrawl cloud publish`, then compress it as a gzip chunk bundle with a manifest so fallback/bootstrap data is smaller and can grow past single-object upload limits.
- Bound portable-store Git subprocess cancellation so stale fetch helpers cannot hang read-only commands, and expose the last portable refresh failure in `gitcrawl doctor --json`.
- Backfill a missing or stale source embedding for `gitcrawl neighbors` with a one-row capped embedding request, and show the exact cheap `gitcrawl embed --number ... --limit 1` recovery command when no OpenAI key is configured.
- Add PR-aware thread indexing for changed paths and commit subjects, plus `gitcrawl code index` and `search --scope code|all` for bounded local full-text search over tracked monorepo source files.

## 0.5.0 - 2026-05-27

- Add Cloudflare remote archive scaffolding with `[remote]` config, `gitcrawl init --remote`, GitHub-backed `remote login` with OAuth or token-env bootstrap, remote identity/archive/status commands, cloud-mode search against Worker named queries, and `gitcrawl cloud publish` ingestion without creating a local SQLite database for readers.
- Add `gh` web fallback reads and move the `gitcrawl gh` compatibility cache to Octopool, with a migration error that points users at `octopool login` and `octopool gh ...`.
- Add an optional TUI focus layout, configurable with `gitcrawl tui --layout focus`, `tui.default_layout`, or `GITCRAWL_TUI_LAYOUT`, thanks @RomneyDa.
- Add `gitcrawl clusters-report` for Markdown or JSON cluster triage reports, and restore TUI detail-pane keyboard and wheel scrolling, thanks @RomneyDa.

## 0.4.5 - 2026-05-23

- Improve gh-shim cache hit rates for API projections, explicit `--cache` reads, broad run-list fallbacks, stable dated searches, `pr checks --watch=false`, common local PR view fields, enriched `pr list --json` fields, and cached pull-request API reads.

## 0.4.4 - 2026-05-23

- Keep the highlighted member selected in the TUI when the cluster list auto-refreshes, is manually refreshed, or is re-sorted/filtered, instead of silently snapping the selection back to the first row.
- Make the TUI detail pane scrollable again with the keyboard, mouse wheel, and trackpad; its viewport content was only set on the render copy, so the live pane never had anything to scroll.

## 0.4.3 - 2026-05-22

- Update `crawlkit` to v0.8.0.
- Retry transient SQLite busy/locked cache writes during sync and keep gh-shim auto-hydration quiet so live fallback reads do not surface scary local cache lock noise.

## 0.4.1 - 2026-05-18

- Add cached release checks with `gitcrawl check-update` and passive terminal
  notices when a newer OpenClaw release is available.

## 0.4.0 - 2026-05-17

- Harden portable-store publishing and reads with manifest integrity checks, temp-DB validation before runtime replacement, stale Git lock cleanup, reclone fallback, and richer `doctor` DB health output.
- Repair malformed portable-store SQLite caches by preserving the bad DB, resetting/pulling the store checkout, and recopying a healthy runtime mirror before local reads continue.
- Replay GitHub request bodies on rate-limit retries so GraphQL POST retries keep their JSON payload.
- Send GitHub Enterprise GraphQL requests to `/api/graphql` when the REST API base URL ends in `/api/v3`.
- Reject durable cluster saves with empty member lists instead of leaving stale active memberships.
- Preserve multiple thread embeddings for the same thread when basis or model differs.
- Preserve OpenAI retry backoff defaults when callers provide partial retry overrides.
- Preserve existing comment text in search documents during metadata-only syncs.
- Keep comment and PR-detail sync writes atomic when GitHub hydration fails, avoiding partial cache rows without a run record.
- Fail PR-detail syncs when GitHub review-thread hydration fails instead of recording a successful partial refresh.
- Consume the shared `openclaw/crawlkit` vector and portable-mirror helpers from gitcrawl.
- Route OpenAI embedding requests through the shared `openclaw/crawlkit/embed` provider while preserving gitcrawl retry and error handling.
- Fetch all paginated GitHub review-thread comments instead of keeping only the first review-thread comment page.
- Keep `gh xcache gc` from expiring stable PR diff cache entries with the short fallback TTL while the PR head SHA is unchanged.
- Fall back or fail for unsupported local `gh pr checks` and `gh run` JSON fields instead of silently omitting them.
- Refuse to use the running `gitcrawl` executable as the real `gh` backend, including hard-linked shim paths, to avoid recursive gh-shim fallthrough.
- Report duplicate OpenAI embedding response indexes explicitly instead of letting a later row overwrite an earlier vector.
- Keep cosine similarity stable for very large finite vectors instead of dropping them after float overflow.
- Allow cluster detail reads to target raw-run or durable-cluster IDs explicitly, avoiding collisions between the two ID namespaces.
- Keep active durable cluster representatives on visible open members instead of closed or hidden historical members.
- Avoid holding SQLite write transactions open while hydrating PR details from GitHub.
- Skip PR check-run and workflow-run hydration when GitHub returns no PR head SHA, avoiding broad workflow-run fetches.
- Ignore cluster graph edges whose endpoints are absent from the visible node set, preventing hidden nodes from merging otherwise separate clusters.
- Make direct `gitcrawl search --mode semantic` use query embeddings and `--mode hybrid` combine semantic and keyword hits instead of relabeling keyword-only search.
- Remove the search-only `--sync-if-stale` flag from `gitcrawl refresh` help text.
- Ignore cross-repository `owner/repo#number` references when building deterministic cluster edges for the current repository.
- Reject non-finite CLI float options such as `NaN` before commands can mutate local cluster state.
- Fetch all paginated GitHub check runs and workflow runs instead of only the first 100 rows.
- Fix GitHub Enterprise pagination when API `Link` headers include the `/api/v3` base path, avoiding duplicated paths on follow-up pages.
- Retire durable clusters that disappear from a successful clustering run, while still preserving local close overrides across reclustering.
- Derive the default vector directory from custom database paths, including `GITCRAWL_DB_PATH`, so separate stores do not share embeddings unless `vector_dir` is set explicitly.
- Refuse to refresh a portable store checkout when its Git remote does not match the requested portable store, avoiding accidental resets of unrelated working trees.
- Ignore non-finite vector similarity scores so malformed embeddings cannot surface as neighbors.

## 0.3.4 - 2026-05-14

- Docker: add a local image with `/data` persistence and CI smoke coverage.
- Make the `gh` shim force `GET` for GitHub Search API field calls so `gh api search/* -f q=...` agent invocations do not fall through as `POST`.

## 0.3.3 - 2026-05-11

- Add cache-backed `gh pr status` readiness summaries with compact JSON, agent-oriented exit codes, and exact PR hydration that stores GitHub review threads instead of relying only on flattened review comments.
- Make gh-shim Actions/release reads liveness-aware: broad `gh run list` now falls through to live GitHub unless it is pinned to a commit or cached PR branch, cached CI/release reads print a stderr provenance note, and `--live` bypasses shim/cache state.
- Record short-lived liveness tombstones after mutating `gh run`, `gh workflow`, `gh release`, and matching `gh api` calls so immediate status/release checks bypass stale fallthrough cache entries.
- Expose shim/backend paths, live mode, liveness tombstones, and live bypass counters in `gh xcache stats`.

## 0.3.2 - 2026-05-10

- Move top-level CLI parsing and `gh xcache` argument parsing onto Kong while keeping the broader `gh` shim pass-through compatible with GitHub CLI argument shapes.
- Keep `gh xcache --help` discoverable and make `stats --since`, JSON output, and snapshot reset parsing share one typed parser path.
- Teach the `gh` shim about the shared GitHub token rate-limit budget, serve stale successful reads more aggressively when that pooled budget is low, preserve GitHub CLI `--jq` handling for cached fallthrough reads, and expose low-budget stale hits in `xcache stats`.
- Avoid extra `gh auth token` subprocesses during low-budget cache preflight checks.

## 0.3.1 - 2026-05-08

- Fix gh-shim portable-store auto-hydration so exact issue/PR refreshes write to the runtime mirror instead of dirtying the Git checkout, clear stale portable refresh locks, and make empty open issue discovery fall through when only targeted sync history exists.
- Keep `cluster-detail` aligned with the default cluster list by showing closed historical members unless `--hide-closed` is passed, and fail fast when `GITCRAWL_GH_PATH` points back at the `gitcrawl` shim.

## 0.3.0 - 2026-05-08

- Bump routine release workflow dependencies.
- Add a repo-local `gitcrawl` agent skill for local archive, freshness, gh-shim, cluster, and verification workflows.
- Accept full GitHub issue and pull request URLs anywhere `gitcrawl` expects a thread number, including sync filters, gh-shim views/diffs, governance commands, neighbor lookup, embedding, and TUI jumps.
- Document read-only SQLite query examples in the repo-local agent skill so agents can do exact local archive counts without mutating state.
- Document the crawlkit control surface now available on `main`, including `metadata --json`, `status --json`, and `doctor --json` for local launchers and CI.
- Clarify that `gitcrawl tui` remains the reference terminal browser for the crawl app family while shared `crawlkit/tui` converges on the same panes, sorting, action menus, and status chrome.
- Add command-reference coverage for the read-only metadata/status commands.
- Add broader CLI, gh-shim, TUI, and store regression coverage for the verified release surface.

## 0.2.1 - 2026-05-05

- Improve `gh` shim cache coordination and observability with stale-while-revalidate reads, finer Actions/API TTLs, recent-window stats, top miss keys, and `xcache snapshot`.

## 0.2.0 - 2026-05-05

- Add Homebrew tap installation via `brew install openclaw/tap/gitcrawl`.
- Improve the `gh` shim cache with canonicalized keys, targeted mutation invalidation, stale-on-rate-limit fallback reads, completed-run TTLs, hit-rate stats, counter reset, and issue auto-hydration.
- Add dark-mode support, a theme toggle, and clearer navigation styling to the generated docs site.
- Force embedding refreshes when the embedding input rune cap changes, so stale larger-cap vectors are not reused.
- Expand the `gh` shim with local list filters, PR diff caching by cached head SHA, xcache GC, hit/miss/write counters, and throttled portable-store refreshes to reduce GitHub API pressure across agent sessions.
- Add explicit PR-detail hydration for files, commits, checks, and workflow runs so `gh pr view`, `gh pr checks`, and `gh run list/view` can answer common review reads from the existing SQLite cache.
- Auto-hydrate one exact pull request when local PR detail reads miss or check/run data is stale, using `gh auth token` if `GITHUB_TOKEN` is absent, then retry from SQLite before falling back to live `gh`.
- Cache more ghx-style read-only fallthroughs, including release, workflow, secret, variable, project, ruleset, gist, org, and search reads; cache repeat read failures by default; and clear the fallthrough cache after the corresponding mutating `gh` commands.
- Promote portable backups to the v2 format: keep compact comments, PR files, commits, checks, and workflow runs while stripping raw JSON, generated documents, vectors, clusters, and run history.
- Add crawlkit control metadata/status surfaces with command-local `metadata --json`, `status --json`, and `doctor --json`.
- Include the primary SQLite database inventory in status JSON so local control surfaces can discover archive storage without opening live stores.
- Route config path handling and SQLite openers through `crawlkit` so GitHub archive tooling shares the same foundation as the Slack, Discord, and Notion crawlers.
- Keep shared crawl app TUI nomenclature aligned while `gitcrawl tui` remains the richer cluster-browser reference implementation.
- Keep the existing `gitcrawl tui` as the family reference terminal interface and add CI smoke coverage for its help surface.

## 0.1.2 - 2026-05-01

- Polish the TUI cluster browser interaction model, including separate cluster/member action menus, softer row state colors, stable viewport refresh, bidirectional age sorting, and buffered trackpad scrolling.
- Add OpenAI embedding retry handling for transient failures and cap oversized embedding inputs before sending them upstream.
- Improve GitHub pagination and retry behavior by surfacing page totals and honoring retry and rate-limit response headers.
- Harden human-key hash parsing and tidy the module graph.

## 0.1.1 - 2026-04-30

- Fix portable store refreshes when local Git pull configuration tries to rebase onto multiple branch merge refs.
- Honor `GITCRAWL_GITHUB_BASE_URL` and `GITHUB_BASE_URL` during `gitcrawl sync`, matching cached search and test-server workflows.
- Fix cached `search issues|prs` against portable stores by using portable-safe thread body and raw JSON columns.
- Keep read-only portable-store commands responsive when the backing Git remote is unavailable by making refresh best-effort and non-interactive with bounded SSH connection attempts.

## 0.1.0 - 2026-04-30

- Add `gitcrawl sync --numbers` for exact issue and pull request hydration, including comment documents, without relying on list ordering or updated-time windows.
- Implement `gitcrawl refresh` and `gitcrawl embed` so synced repositories can generate OpenAI embeddings and rebuild durable clusters end to end.
- Add `gitcrawl sync --state open|closed|all` so incremental backups can refresh recently closed issues and pull requests.
- Default `gitcrawl sync` to `--state all`, keeping closed issue and pull request state fresh unless a narrower state is requested.
- Let `gitcrawl search` fall back to compact thread title/body data when portable stores have pruned generated document indexes.
- Refresh clean portable-store checkouts before read-only commands so `search`, `threads`, clusters, and the TUI see freshly published GitHub backup data automatically.
- Refresh portable-store status and clear stale SQLite sidecars so `doctor` and local queries report freshly pulled backup data instead of stale sync metadata.
- Open writable runtime mirrors for portable-store configs so `gitcrawl embed`, `refresh`, and semantic neighbor generation can persist local vectors without mutating the GitHub backup checkout.
- Show active primary cluster memberships by default in `clusters`, `durable-clusters`, and the TUI, with `--include-closed` reserved for historical audit views.
- Split generated clusters with bounded nearest-neighbor graph safeguards, GitHub reference evidence, and cross-kind score pruning so weak similarity bridges stop merging unrelated reports into one mega-cluster.
- Tighten clustering precision by ignoring ambiguous one-digit prose references and requiring weak embedding edges to share concrete title tokens unless they have high similarity or direct GitHub reference evidence.
- Treat later body-only issue references as weak evidence unless they share title overlap, while still preserving title and lead-body references for canonical issue/PR fix clusters.
- Hide GitHub-closed members from latest-run cluster summaries and details by default; `--include-closed` still shows the full historical cluster.
- Add release plumbing for GitHub release archives via GoReleaser.
