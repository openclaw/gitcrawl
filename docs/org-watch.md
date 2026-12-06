---
title: Organization watch and public grants
permalink: /org-watch/
---

# Organization watch and public grants

The opt-in `analytics openclaw/openclaw --watch --enrich --org-watch` owner extends the primary history archive under its existing `runner.lock`; it is not an additional job. The explicit primary retains its existing discovery, retries, review recovery, actor and handoff receipts. Other public repositories receive bounded, restartable turns. Organization watch alone does not expand code indexing, metrics, model or embedding scope. The separately enabled [organization file manifest lane](/code-index/#public-organization-manifests) uses the same authority and writer; it does not grant model egress.

## Reader contract: `gitcrawl.org-public-grants.v1`

Read the single native SQLite row with a normal read transaction (never immutable mode on live WAL):

```sql
SELECT value FROM analytics_collection_state WHERE name='org_watch_public_v1:openclaw';
```

`value` is a full replacement JSON document:

```json
{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_login":"openclaw","org_id":"252820863","generation":"1","observed_at":"2026-12-03T07:00:00Z","expires_at":"2026-12-03T07:05:00Z","repositories":[{"github_repo_id":"1103012935","node_id":"R_kgDOQb6kRw","full_name":"openclaw/openclaw","visibility":"public","membership":"public_org"}]}
```

Numeric provider IDs and the positive incrementing publication generation are **strings**, not SQLite row IDs. `membership=installation` means present in the managed credential's installation list; `public_org` means confirmed by the separate public GitHub organization catalog. Public read access does not imply the app was installed on that repository. Both are current organization membership, not reader authorization for private material. The operator-pinned organization ID is `252820863`. Unknown members, ambiguous identity, internal and private repositories never appear. The supplied installation may select zero public repositories even when it can read the whole public organization. Do not describe the public catalog as selected installation membership. Organization census, grants-only publication, and ongoing org-watch use one pinned credential from the existing managed App for both inventories. The public directory still requests `type=public` and requires two complete matching passes. The distinct installation list supplies positive and negative installation membership evidence. Authentication does not change the `public_org` meaning, disclose nonpublic entries, grant additional permissions, or provide a fallback to a user token or the anonymous pool.

`--org-census --json` and the grants-only success receipt include separate `catalog_quota` diagnostics from the actual managed HTTP responses, not from an unrelated `/rate_limit` request. Sanitized samples identify the stage, page, pass, quota preflight, GitHub request ID, provider date and core counters. An incomplete observation is not proof of operating headroom. At one page per directory traversal and one installation page, each grant needs three metadata reads and three quota probes. A 210-second renewal schedule plans for at most 18 grants per peak hour (54 metadata reads or 108 total HTTP requests if probes are also counted). Page growth raises this cost. The planning check also budgets two extra renewals and retains the existing half-window/fixed reserve; it is a current estimate, never permission to ignore a later throttle. Renew before the five-minute TTL with sufficient time for owner handoff and the dispatch fence. GraphQL conversation acquisition uses the same managed App with its separate observed GraphQL balance and reserve; REST catalog headroom is not GraphQL evidence.

Only trust `complete=true`, matching schema/organization ID/login, a positive generation, `observed_at <= now < expires_at`, an expiry at most five minutes after observation, exact supported membership, and `visibility=public`. Match repository ID, node ID and current full name against the native source in the **same SQLite snapshot**; a name prefix or old `raw_json.private=false` is not a grant. Missing, malformed, future, stale, ambiguous or absent entries deny. Capture this generation with derived work and revalidate it before publication/serving, including caches, aggregates and exports. Revoke prior projections when a tuple disappears. Existing retained history is not deleted and a grant does not imply history completeness.

Gitcrawl alone publishes this whole row atomically before expanded acquisition. Both source lists must finish; an interrupted refresh never renews old grants. A changed identity is held rather than automatically migrated; a failed selected-repository confirmation drops its grant before further collection. Revocation publishes a new generation without extending the original expiry. The single serialized scheduler rechecks live public identity for each selected repository, binds its response-level GraphQL checks and does not dispatch new expansion work after the grant expires. No reader may write the archive or its checkpoints.

Preflight with the same managed credential before changing any service:

```sh
gitcrawl --config SOURCE_CONFIG --github-token-command TOKEN_HELPER analytics openclaw/openclaw --org-census --json
```

This command does not open an archive or publish a grant. For another organization, specify `--org-id` explicitly. Keep all non-public census metadata in memory. Never infer installation membership from unauthenticated directory results or an unscoped user token.

Organization census and watch accept only `https://api.github.com` and an installation-token helper. The owner checks the helper before starting collection and checks each refresh before any client can use it. A failed refresh never falls back to an earlier token or a user credential. Use `--org-watch --once` without `--enrich` for a single poll. In watch mode actor workers wait for a current census; scoped evidence rejects ambiguous JSON, verifies the requested node identity and stores only requested fields.

## Grants-only cutover and response dispatch

Before enrolling a reader, install the fence-capable writer, suppress Git-bearing outputs on the reader, and qualify the retained archive. At a drained handoff, run this **one-shot publication** instead of starting an organization watch:

```sh
gitcrawl --config SOURCE_CONFIG --github-token-command TOKEN_HELPER analytics openclaw/openclaw --org-grants-only --json
```

Read-only preflight preserves database bytes, file permissions and journal mode on refusal. SQLite may open its own WAL/SHM coordination files when reading a WAL database; do not remove them or substitute immutable mode.

It requires the existing native archive, a compatible schema and the usual uncontended `runner.lock`. It neither provisions nor migrates an archive, loads actors or history, nor schedules future work. `--org-census` is still read-only, while `--org-watch --once` **can** acquire content and is not a substitute. Only an explicit later cutover starts expansion. The receipt identifies the exact committed generation, expiry, archive identity, eligible public count, `acquisition_dispatches=0`, and three enrollment pins: `dispatch_contract=gitcrawl.org-public-grants-flock.v1`, `dispatch_lock_dev`, and `dispatch_lock_ino` (decimal strings). Pin these separately from the org and repository IDs. Archive identity is SHA-256 of the compact JSON array of decimal strings `[device,inode,birthtime_ns]` on the connector host. A missing birth time is not a valid enrollment identity.

The dispatch fence is **the native archive’s absolute path plus `.org-public-grants.lock`**, not the archive, WAL, SQLite transaction or collector lock. It is a private, regular 0600 file owned by the collector UID, with one link and a stable device/inode. Gitcrawl opens it without following symlinks. The connector must open read-only, never create, replace or unlink it, check the descriptor against both the pathname and enrollment pins, and fail closed when any check fails. Use a local filesystem with interoperable BSD `flock` on the same host; do not assume a remote filesystem or a VM mount shares the host lock domain. Unsupported publishers refuse this mode.

Gitcrawl acquires exclusive `flock` **before** publishing changed authority. It waits at least two suspend-inclusive elapsed seconds *after acquiring the lock*, then commits the pin (`org_watch_dispatch_fence_v1`), historical bindings when changed, and the new public grant together under that lock. It opens no SQLite write transaction until the wait is over. Acquisition and commit admission each have a five-second budget. The publisher rechecks the suspend-inclusive elapsed deadline on each transaction attempt and immediately before committing, and retains the lock until SQLite finishes; discovery and network calls occur outside the fence. Cached polls and exact no-op publications do not extend expiry or wait for readers. A failed publication never renews authority; a positive result that expires while waiting is not certified. A missing or mismatched enrolled inode is an error, not a reason to recreate it.

The connector takes `LOCK_SH|LOCK_NB` before its last same-snapshot identity and grant check. It holds the descriptor through an authenticated, challenge-bound acknowledgement of the API's synchronous `res.end` handoff of a complete pre-serialized response, or a bounded two-second helper timeout. The server must not send any part of a Git-bearing response before that check. Its nonrenewable dispatch deadline is at most 800 ms from **before challenge submission**, and never later than grant expiry. Check wall and elapsed deadlines immediately before dispatch and deny on clock regression, missing acknowledgement/authority, or expired challenge. An ACK releases ownership of the already handed-off bytes; it does not wait for TCP receipt. EOF, cancellation or helper death do not prove dispatch. On an abrupt loss of the reader lock, the publisher’s two-second post-acquisition wait protects the outstanding dispatch window. A writer crash before the transaction commits does not publish a new generation; a committed generation survives writer exit. A reader or writer unable to establish these conditions must not expand disclosure.

Do not run pre-fence organization writers on an enrolled archive. A rollback over expanded data is still primary-only with enrichment disabled, after suppressing Git outputs on the reader. Preserve the complete archive, prior receipts, and fence inode; never delete or regenerate a pin to make rollback pass.

## What a completed history baseline means

A repository starts with two independent discovery streams for issues and pull requests. Discovery saves a page of parent numbers; those numbers are queued work, not acquired threads. Measure productive throughput from durable issue and PR rows and their reconciled per-repository member counts. Count comments separately. A saved rotation position, a public grant, or a higher discovery total alone does not prove hydration. The scheduler records a page before loading its selected conversations, then advances the durable hydration checkpoint only after native writes succeed. It compares unique hydrated parents with both provider totals and checks comment, review and review-thread writes. A count mismatch restarts enumeration rather than blessing an incomplete baseline. Once both streams reconcile, later turns overlap the saved watermark to catch edits. Provider-unavailable and owner-excluded items do not qualify as fully hydrated. This covers recoverable conversation history and PR metadata; it is not a claim to have acquired files, check runs, workflows, commits, model outputs or every historical state GitHub no longer supplies.

The primary runs first and remains the only source of the existing core handoff event. Expansion rotates by stable numeric ID and checkpoints its position before a provider call. A single poll, or a watch without fresh core and GraphQL headroom, retains the conservative limit of sixteen turns in 25 seconds. An ordinary watch with fresh headroom may use otherwise idle time, stopping at least 20 seconds before the next scheduled flagship poll; each individual turn lasts at most 25 seconds, including when a repository earns another turn in the same poll. A turn may hydrate up to four eligible parents immediately after saving a discovery page. Short deadlines leave the page queued. Turns remain serialized; a smaller inventory is revisited within the same window only if its last successful turn changed a durable pending page. Deadlines and throttle stops can reduce actual work below these ceilings.

The `org_watch_expansion_cycle` log records attempted turns, elapsed time, stop reason, and the selected history requests’ GraphQL quota evidence. Measured points are a subtotal if any request lacks a cost receipt. Changes in the installation’s shared remaining balance also include work outside this scheduler: do not report them as expansion-only costs. Compare these receipts with growth in durable thread rows and hydrated member counts, not discovery pages or nominal quota alone. A restart or an unavailable repository therefore cannot monopolize the first turn. Installation membership disagreements, redirects and lost access never cause an automatic rebind to another repository. Do not run a second `--watch` job, restart an old full-history backfill, replace a running binary in place, or change processor/code scopes to enable this feature. Before moving an existing owner, stage a separate lineage-compatible binary, preserve the old binaries and matched controller pins, and coordinate the visibility-aware reader cutover.

Read `last_decision` alongside the cycle's final `stop`. It is the last scheduler check **at decision time**, not a post-cycle resample; `null` means no check ran. `elapsed_ms` and `deadline_from_start_ms` use expansion start as their origin; `to_safe_cutoff_ms` is signed time left at that check. A deadline printed on a refusal is the rejected candidate, not a grant. A later checkpoint, caller deadline, cancellation or cooldown can stop an allowed turn. `extension_quanta` counts actual extra turns/seconds allowed by the planner, not points used. For example, a `window` stop with 61,000 ms to cutoff, candidate 25,000 ms from start, and zero quanta distinguishes the conservative window from an imminent flagship poll. Check both resource states to see why extension was unavailable. An absent `headroom` means the planner did not read it (single poll or primary due).

Positive GraphQL credit belongs to the **selected writer turn**, not the response decoder. Only a nonempty, validated discovery page saved by the writer or an entire validated and applied history batch can supply it. A compound batch offers its last content dispatch only after all items and continuation pages pass. Starting the next turn or attempting hydration retires earlier credit, even if no content is sent. A rejected grant, failed confirmation or write, an empty or fully filtered page, an all-excluded selection, a measured zero-cost content response, or an idle turn earns no extension. Auxiliary actor, review and quota reads (including history’s preliminary quota read) can be billed, but never earn credit. Raw floor evidence remains usable to defer work independently.

`headroom.core` and `.graphql` report independently. Omitted `spendable` is unknown, not a measured zero. GraphQL uses the lowest of the raw balance, the rolling guard and the content dispatch’s post-reservation balance, minus the highest applicable reserve. A history guard update can omit the limit; in that case only the budget captured at that dispatch supplies its limit. Extension requires the latest accepted history or discovery dispatch and its own post-reservation budget, bound to the exact accepted quota probe for that dispatch. `quota_probe_only` means no content dispatch has replaced the probe (for example, the credential recheck failed); `content_incomplete` and `unproven_budget` also withhold credit. Cached, replayed, stale or unrecognized probes do not qualify even if their decoded balance updated the dispatch guard. The probe’s original observation time and raw reset bound `valid_until`, not just the guard’s local timestamp and normalized reset. A known zero can defer hydration; unknown evidence never earns an extension. The optional `graphql_guard_reset_match` and `graphql_guard_credential_match` compare the raw window and guard locally; an absent comparison is unknown. `resource_attempt_credentials_match` compares the two latest local dispatch credentials when both slots exist; it is not an installation identity or a timestamp. Both credential comparisons must succeed for combined credit. A false reset comparison alone does not disqualify a turn: when a provider reports an early refill or shifts a reset, the guard may retain an earlier lower balance and a different boundary. `valid_until` is the first reset or freshness expiry among the evidence used. An extended turn needs at least four seconds inside that overlap and cannot cross its end. This does not make the two resets interchangeable for measuring shared demand or change any dispatch check or probe. `scope_changed` means this resource's previous attempt was discarded on credential change; `missing` does not imply rotation. `in_flight` means waiting for transport, `unanswered` means the transport returned no response to the client (billing unknown), and `response_without_window` can include a body not yet decoded. A zero-cost REST quota preflight can replace the previous core attempt without supplying an eligible core content window. Other states distinguish stale or invalid data, suspect cache, and failed replay checks (`replay` for a duplicate, `replay_capacity` for untracked identities during saturation). Lane identifies the latest local attempt only when marked by its context; it does not identify another consumer of the shared balance. No credential, digest, request ID, URL or provider prose is printed in the decision. See the [offline capacity model](org-expansion-capacity.md) before interpreting raw balances as unused throughput.

The actor queue is archive-wide. In organization mode it uses the same expansion quota guard as new history, rather than spending the primary reserve. **After even one expansion write, do not roll back to an old binary with `--enrich` on this archive.** An older owner cannot validate repository visibility for that mixed queue. If you must revert, stage and verify the matched controller set that runs the old primary watch **without** `--enrich`, and keep expanded data denied downstream as grants expire. Exact old enrichment may resume only on a separately authorized, verified pre-expansion archive or after a compatible guarded collector is installed. Do not delete retained data or rewind cursors to make a binary rollback work.

An unavailable child stays a per-item retry obligation. A repository-root denial is different: the owner closes admission for that repository, cancels outstanding primary work, withdraws its grant and joins the workers. Expansion history and mixed actor enrichment share one persistent provider cooldown, including across restarts. If GitHub sends a longer retry deadline, neither path can shorten it. The primary keeps its own quota floor.

### Paged native file publication

On an opted-in v4 native source, `gitcrawl code paging enable` installs the file
guards and moves validated input subscriptions across this exact schema change.
The native watcher prepares verified default-head Git objects in bounded steps.
An optional `gitcrawl code prepare-org OWNER/REPO --seconds 30` advances the same
private preparation from a verified local Git object cache, without writing the
source archive. Ordinary collection can also prepare new heads from GitHub.

Each archive transaction stages up to 512 files or 4 MiB. The source publishes
the current manifest only after verifying its entire ordered digest and a fresh
GitHub default head. The prior accepted files remain readable during staging.
An unborn head retires its source-owned files. Readers exclude the reserved roots
`gitcrawl:staged-v1` and `gitcrawl:retired-v1`. For manifests with
`publication="paged-v1"`, check the source seal at
`org_code_paged_seal_v1:<snapshot_id>`. Its `Receipt` must equal the current
public manifest and its `Cookie` must match SQLite's schema version in the same
read transaction. Changed files and provider inputs retain separate ownership.

For rollback, pause paging and use the filtered recovery build. Both native
builds keep the v4 journal and its input cursors. Schema drift requires
requalification from the verified object generation. An old reader that cannot
recognize staged rows is unsuitable for this archive. Genuine disk, grant,
model or provider limits remain visible as deferred work.

### Funded source-history selections

The ordinary conservative selection is four parents. A current authenticated
capacity receipt and a sufficiently long selection window can admit eight.
With at least four additional capacity quanta and 18 seconds still available,
a backlog turn can select 24 issues or 16 PRs. GitHub's existing history query
accepts up to 25 members per content request. Independent per-parent retry
receipts, the maintained-repository rotation and the primary cutoff remain in
effect.

For a funded PR selection the native owner can retrieve four exact REST backing
identities concurrently. Each request gets its own fresh quota preflight and
matching credential and reserves room for its siblings. Each returned node
must match the authenticated GraphQL member. When fewer than six seconds are
left at a request barrier the remainder uses the original serial method.
Expansion receipts record successful native applications and elapsed GraphQL,
backing lookup, final confirmation, and SQLite application time.

## Verifying the first incremental update

The source records the first successful incremental after a verified baseline in each repository generation. It preserves the previous verified watermark before a selected change creates hydration debt. Both watermarks and the repository identity are retained when the updated source counts and outstanding work reconcile.

The ordinary history scheduler can give a repository awaiting that receipt one of its existing maintenance turns. The next maintenance opportunity goes to the regular rotation. After a genuinely empty updated page, another empty lane can finish in the same confirmed window. Any newly discovered numbers remain durably pending for ordinary hydration. An authenticated, pending-only cohort uses the same quota and deadline checks for wider batches as the main historical rotation.

## File updates during ordinary collection

The enrolled organization watcher selects changes itself. It fetches missing Git trees and blobs through the existing identity-checked GitHub acquisition path, reuses verified local objects, prepares and stages the repository, then publishes the verified commit. Complete stages receive a prompt authenticated confirmation during the source's normal work window. The update worker shares the original archive writer, source membership, quota checks, cooldown and expansion slot. The manually warmed bare cache remains optional.

A sealed peer snapshot can publish after the same default branch advances when the managed GitHub comparison proves its exact commit and tree are still ancestors. A fresh default-head check follows that comparison. An existing accepted pointer also has to precede the candidate on the same branch. The common receipt identifies the staged commit and original observation. A separate native receipt records the newer confirmed tip. Preparation of that successor continues under the ordinary source scheduler. Branch replacement, divergent history, ambiguous source evidence and lost public membership withhold the candidate.

## Concurrent verified history

When a real accepted operation leaves both GitHub resource windows above the protected limits, the existing Studio owner can select two distinct enrolled repositories with already-discovered pending parents. One slot rotates over the largest remaining historical gaps and the other over all eligible pending repositories. The pair occupies two funded turns and the original expansion slot. No additional source process or database writer starts.

The two repositories can overlap fixed-cost REST work with a GraphQL exchange. Variable-cost GraphQL requests settle on the original shared rolling balance before another query proceeds. Each REST request checks the actual account budget with headroom for its concurrent siblings. The source serializes final identity confirmation, native payload application and acknowledgement. A failure leaves an unresolved reservation available for the ordinary retry path. The native pair receipt records repository IDs, measured HTTP overlap, independently observed headroom and verified parents applied.

A source withdrawal records the prior and resulting grant generations, repository identity, failed native stage, affected parent numbers when known, and the existing redacted provider classification. The private record uses `org_watch_withdrawal_evidence_v1:<provider-id>:<grant>`. It describes the observation that withdrew access. A later positive grant remains a separate authenticated source event.

During ordinary Studio operation, `native_history_elapsed` reports two-minute wall-clock windows and a final partial interval on graceful shutdown. Content HTTP time includes attempts, retries and empty results. It spans the wait for headers and the time spent reading response bytes. Cross-repository overlap and concurrent provider waits are reported separately. Actual verified parent acknowledgements, previous-generation reservations and generation resets are independent of this timing.

The window measures checkout of the source SQLite connection, transaction begin, the native transactional callback, commit and rollback. Application callback time includes Go-side work and SQL. A one-second read-only probe samples the exact pending peer tuple under the same active grant generation. It reports externally clear intervals, verified quota headroom, the primary-safe time remaining, pending cooldowns and use of the shared source slot. Externally clear time can follow an exhausted local allowance. The active-turn counter identifies work that the scheduler actually admitted. Probe errors are recorded as unknown. The diagnostic receipt applies to explicit operation-driven withdrawals. Ordinary census changes are recorded by the normal grant journal.

### Completed conversation observations

After the pinned organization collector applies a complete issue or pull-request conversation, its normal membership transaction can also retain an observation under `org_history_payload_witness_v1:<repository-id>:<kind>:<number>`. The observation binds the selected repository, parent node, retained thread ID, generation and acquisition interval to a SHA-256 digest of the full accepted GitHub projection. That projection includes the parent, discussion and applicable PR metadata. Only the digest and identity fields enter the scheduling store. An excluded parent, rejected fetch or missing retained identity earns no new observation. A later provider edit needs its own source observation. The receipt alone does not establish a complete repository baseline.

### Historical coverage when repository membership changes

When a native issue or PR census reaches inconsistent totals, or the collector is about to reacquire a member of an earlier unfinished generation, it records the predecessor and compares two creation-ordered provider traversals. Both traverse the same public repository and numeric organization. The first creation after the cutoff closes the ordered prefix. An earlier terminal page must reconcile its observed count to the provider total. The published identity receipt records the two observation intervals, exact identities, counts and ordered digests. GitHub can transfer objects between observations, so the cutoff describes object creation time.

Gitcrawl next checks its own earlier full conversation acquisitions. It can reuse a supported observation at its original date. The legacy source check joins the scoped acknowledgement, exact-number run and per-number success, stable parent identity, terminal child sets, PR inputs and review-thread membership. The source retains provenance for that earlier version. An unavailable observation, conflicting identity or missing child proof leaves the parent for ordinary hydration. A changed or removed parent starts a new identity assessment while completed observations retain their original identity. A release of an owner exclusion requires a genuine full fetch when its earlier acknowledgement only accounted for policy.

The ordinary collector then processes updates from the earliest credited source interval. Verified coverage and a separate subsequent incremental have their usual native acceptance criteria. The source can resume any phase after interruption; an older binary gets a runnable ordinary generation. If that older writer advances, its checkpoint and the earlier fixed assessment are both retained.

A ready closed cohort receives a dedicated visit in the ordinary primary-safe
window. Each identity page returns to the scheduler after committing so the
next page can use the real provider decision. The visit is time- and
turn-bounded, and a persisted rotation gives longer censuses successive
opportunities alongside short ones. Supplemental visits alternate with ordinary
pending work. Primary deadlines, grant expiry and provider reserves apply to
every request. The source emits the selected repository, phase, committed work
and elapsed time in `native_closed_cohort_visit`.

A sealed cohort can use the same fair visit for ordinary catch-up discovery and its last small, genuinely unacquired parent selection. Larger newly discovered pages continue through the normal payload rotation. Receipts count actual hydrated parents separately from control-checkpoint steps.

When the main history wave ends on its time limit with unused ordinary turns, a pending payload can take one small turn before optional peer file checks. Due incumbent file work retains priority. The turn uses the same grants, provider reserves and primary deadline. The elapsed report identifies the primary phases, primary HTTP time, grant and coverage publication time, and competing expansion owner. A successful local-only fixed cohort step leaves any earlier provider evidence at its original expiry.


For an enrolled repository, the regular cluster command computes the initial similarity graph from one source snapshot. At publication the native writer checks the current grant, owner policy, availability and the exact inputs again. If a few threads changed, the command reuses unchanged pair scores, evaluates affected pairs, and rebuilds reference edges, fanout and group assignments for the current membership. Larger changes return to a read snapshot for scoring. CLI JSON reports the reused and newly computed pair counts for the last graph. The live archive checks the current grant on both sides of writer acquisition. It gives the source at least 35 seconds to renew and limits one write transaction to 150 seconds. Deferred input stays in the ordinary queue. Readers see the previous committed generation until the replacement commits.


A funded, already reserved PR history turn can read up to four of its REST backing identities alongside its GraphQL hydration. The ordinary writer accepts a prefetched identity only when its node and provider update time match the corresponding GraphQL PR. A stale or missing timestamp uses the ordinary backing lookup. The source reports attempted, adopted and discarded prefetches. No prefetched content is persisted before the final repository and member checks.

### Finite public-history backfill

The native organization watch can finish an explicitly named cohort in its existing runner. The owner places `org-history-backfill.json` beside that archive before starting the watch. The descriptor identifies the physical archive, organization, source journal epoch/generation and stable provider IDs, nodes and names. Each repository still needs current public authority. An unrecognized or misplaced descriptor leaves the ordinary watch available.

The lane reserves genuine pending parent numbers in the ordinary durable source queue. A small quota-approved acquisition holds its fetched data in memory. Foreground requests keep priority on the same provider resource. Independent REST and GraphQL reads can overlap. All source requests are charged against the finite lane's same-credential headroom and retain their normal provider guards. Before native apply and acknowledgement, the owner rechecks repository authority, parent node and update time, exclusions and the exact reserved checkpoint. Completion is recorded only after a verified native baseline and distinct incremental. On restart the native debt and per-repository completion receipts resume the original cohort. The operator can retire its descriptor once the cohort completes; existing collector data and normal incremental collection remain available.

If an enrolled peer has open vectors, no selected cluster generation and a verified history interval that took more than five minutes to complete, an existing maintenance opportunity can collect a short new interval. First-incremental work keeps its priority. The next maintenance opportunity goes to the ordinary rotation. Each extra step runs through the normal source grant and quota guards. A real changed parent remains pending or is hydrated within the ordinary small batch allowance. Only new successful provider observations advance the stored coverage timestamps.

A finite cohort can prepare two different repository batches concurrently. At most one finite GraphQL request and four finite REST operations may hold their respective resource at once. A real primary request can preempt a conflicting finite operation after 350 ms. Regular peer work waits for a normal request to finish for up to six seconds. Short native commits still yield to the primary. A fetched batch can cross a renewed public grant only while the same organization and immutable repository identity remained continuously authorized through both publications. A withdrawal, identity replacement, expired gap or failed authority publication invalidates that batch.

The same finite worker can refill a drained discovery lane from its saved cursor. It fetches one bounded page between repository confirmations, outside the writer, then checks both native checkpoint rows before advancing. An open catch-up scan can also fetch its first page from its saved watermark. The event reports the queued numbers separately from hydrated parents. Fresh reservations use the time available for authenticated acquisition to size the batch. Their SQLite writer still runs for at most four seconds and yields before a due primary update.

If a real foreground request preempts a reserved finite read, the worker can retry the interrupted read up to twice within its original acquisition deadline and public grant. A final confirmation interruption repeats both the parent-version and repository checks. The original checkpoint and exclusions are still checked at commit. A provider error, budget refusal, identity change or deadline leaves the ordinary durable debt available for recovery.

The finite provider measures cross-primary overlap while waiting for a response and while reading body bytes. Idle open response bodies contribute no time, and body chunks do not increase request counts.

### Resuming actor discovery

An enrolled organization watch records its completed actor seed beside the native source state. At restart it reconciles changed thread and comment rows in the existing source journal and checks the complete actor-identity evidence source. With enrichment enabled, the same startup reconciliation covers both profile nodes and actorless source parents for identity recovery. Both durable queues must retain their saved membership. The combined watch and enrichment path runs this seed once. A first start, journal gap or replacement, changed exclusions, changed schema, or damaged queue uses ordinary full discovery. The explicit enrichment and one-shot commands keep their existing recovery behavior. The startup event records the actual mode and elapsed time.

When a flagship GraphQL request is admitted, its ordinary REST rate-limit preflight can read the provider's balance immediately while funded peer REST content is in flight. The free balance read keeps its real credential and cooldown checks. A billed flagship REST request retains foreground priority over peer REST, and a flagship GraphQL request retains priority over peer GraphQL.

A funded finite PR batch can read its already reserved backing identities while GraphQL is collecting the same parents. It starts at most four REST reads per wave and starts another wave only while GraphQL is still in progress, within the same credential and acquisition deadline. The shared cap stays at four finite REST operations across workers. Only a matching repository, parent node and update time can use a prefetched identity. Missing or stale rows use ordinary backing reads. The finite event records the attempted and adopted counts separately.

When several reserved PRs are likely to share a GitHub issues-list page, the finite owner can fetch one 100-row page alongside GraphQL. It uses the repository issues representation because that contains the backing issue ID for a PR. Creation order and the page bounds are request hints. The source requires a positive numeric backing issue ID and verifies the selected number, repository and PR URLs, GraphQL node and provider update time. Unknown, stale or mismatched rows fall back to individual backing reads. GraphQL still supplies all ordinary PR content and child history.

After native acknowledgement, up to two credential- and public-epoch-bound pages per finite repository can retain just the identities for the admitted pending group in memory until their original quota observation expires. A withdrawal or replacement discards the old pages. The source checks exclusions before retention and again at use. Finite events count actual list and individual requests, accepted list identities (including cache reuse), and native parent applications separately.

The finite owner limits initial selection and remote acquisition to 45 seconds. Once it has a complete discovery page or parent payload, it can settle against the original genuine provider permit and uninterrupted public authority until either expires. A reserved repository and a single first-come settlement turn allow unrelated expansion HTTP to continue. A ready result waits outside SQLite for the primary and the native connection, then verifies the member versions and repository. A primary that intervenes during confirmation invalidates this admission; the worker confirms again after that actual handoff. Final source checkpoint, shadow, exclusions, identity and parent versions remain the publication boundary. The short SQLite writer limit and pre-primary margin still apply. Events report acquisition and settlement separately.

The largest unfinished enrolled frontier gets the first available seat whenever its source has real work and its backoff allows it. Other base opportunities retain largest, shortest and rotating source turns. Up to two additional distinct repositories may prepare only while the source's real authenticated account ledger can fund all four preparations, a provider resource has room, no foreground operation is waiting, and native writer admission is clear. Additional turns prefer the largest remaining enrolled cohort and reuse their exact offered credential window without new quota probes. They share the existing one-GraphQL/four-REST finite wire caps, actual per-request quota checks, provider cooldowns, exclusive per-repository claims and FIFO settlement. Events report active preparations, current known resource balances, actual wire occupancy and finite worker time waiting for another finite or foreground provider operation.

If another currently running request from the same credential has not yet returned its GraphQL cost, a confirmed finite selection can wait outside SQLite and the expansion slot for that real response. It keeps its original acquisition deadline and credential. It rechecks the exact checkpoint and both funded resource balances inside the native reservation transaction before detaching any parents. A completed request with missing cost, a different credential, a lower real balance, a provider stop or an expired window cannot authorize the retry.

A drained lane with an eligible saved discovery page follows its ordinary fresh/repair turn even when it has older due parent obligations. The next page is durably staged first on a fresh turn. A due repair receives the following repair turn, and its backoff and earlier acknowledgements are preserved.

A funded base discovery page waits for the existing source owner within its original acquisition deadline, as a funded parent reservation does. Once admitted it rechecks the current source checkpoint and primary writer window before claiming the page. Optional preparations yield immediately when that slot is occupied.

If the final publication check for a fetched discovery page is waiting on an in-flight GraphQL cost from the same account, the page can wait under its original permit. Its transaction and writer turn are released. The worker reconfirms repository authority and compares both source checkpoints before committing. Any lower balance, source change, cancellation or expiry retains its ordinary refusal behavior.

When every eligible finite repository is already active, the scheduler can report `native_finite_claim_opportunity` at most once per second. It requires a real in-flight parent reservation on the largest frontier, distinct pending numbers outside it in either lane, and the current protected provider and writer checks for an extra preparation. It checks the exact post-reservation checkpoint, the active lease and its public epoch. The event reports the held and candidate lanes, resource occupancy and raw pending count. A bounded indexed read checks both source checkpoint rows, existing debts, exclusions and generation memberships. The event requires at least one eligible pending parent; it describes the next seat only. Writer and provider readings are successive observations; each reports the values used for that decision. An observation does not grant another claim or attest that a pending parent passed exclusions or hydration.

For the largest unfinished PR frontier, the finite owner can reserve up to 24 fresh PRs when there are fewer distinct eligible repositories than free preparation seats and the shared writer and provider can fund the extra seat. The admitted acquisition must still have sufficient time and current authenticated quota for every selected backing parent. An unpriced sibling keeps its original wait path. If real headroom drops below the larger reservation but still covers the ordinary 16, the rolled-back source transaction retries once at that allowance. All 24 fit in one native parent query. Backing reads retain the shared four-REST cap, single GraphQL wire, original checkpoint, and bounded writer. Other frontiers, individual repairs, and a fully allocated set of distinct repositories retain their ordinary limits.
