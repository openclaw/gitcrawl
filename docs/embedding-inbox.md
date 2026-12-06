---
title: Native changed-input inbox
permalink: /embedding-inbox/
---

# Native changed-input inbox

`embedding-inbox` processes an explicitly enrolled repository without scanning its old threads on every embedding pass. It is a native command, not a service. Ordinary archive opens do not enroll repositories or contact a model. File contents never enter this pipeline.

## What is required

Use a directly owned local archive, an **already established** public organization grant and dispatch fence, and separate, current approval to send eligible thread text to the configured ClawRouter native OpenAI transport. A public repository or a working API key alone grants no model access. No code here obtains GitHub credentials or renews a grant. Only Darwin and Linux have the qualified fence implementation. Portable and remote configurations are refused.

An operator-approved private JSON file binds `Format` (`gitcrawl.native-embedding-approval.v1`), absolute `Archive`, `ArchiveIdentity`, `JournalEpoch`, `JournalGeneration`, `ExpiresAt` (RFC3339), `Egress` (true), `Endpoint` (`https://clawrouter.openclaw.ai/v1/native/openai/v1`), and `Policy`. The policy contains `RepoID` (native integer), `OrgID`, `ProviderID` (GitHub repository ID), `NodeID`, `Repository`, `Basis`, `Model`, `Dimensions`, and `IncludeClosed`. IDs other than the local `RepoID` are strings. Use the independently approved SHA-256 of the exact file; do not derive authority from a checksum next to an unapproved policy. No credential goes in this file. The existing config must point to the same direct archive and match basis, model, dimensions and endpoint. The enrolled route requires the bare native model name `text-embedding-3-large` and 3,072 dimensions. A configured `clawrouter_credential_command` supplies the scoped Studio credential on demand using the existing JSON secret-exec protocol. Direct service credentials and redirects are refused.

```
gitcrawl --config NATIVE_CONFIG embedding-inbox enroll --policy ABS_POLICY --sha256 APPROVED_DIGEST --json
gitcrawl --config NATIVE_CONFIG embedding-inbox step   --policy ABS_POLICY --sha256 APPROVED_DIGEST --limit 8 --timeout 15s --json
gitcrawl --config NATIVE_CONFIG embedding-inbox park   --policy ABS_POLICY --sha256 APPROVED_DIGEST --json
```

`enroll` attaches archive-private triggers and captures a bounded bootstrap ceiling. It does not backfill or send text. One active policy per repository is supported: changing it requires reconciliation, not silent reuse. `step` visits one bootstrap page and at most one page of pending references (1–128, default 1). Seed cursor and inbox insertions commit together. A `bootstrap_complete` result is not completion of all pending work. Steps need an external authorized owner; nothing installs or restarts a timer. A provider failure or contended fence leaves the item pending. Do not blindly retry a denied or rate-limited job. The caller owns cooldown and its ordinary quota budget.

## Update, dispatch and rollback

Source writes enqueue native thread keys within their transaction. Documents, threads, eligible key summaries/revisions and exclusions wake the appropriate pending input; the split lineage also handles its evidence overlay. A genuinely missing document or current summary is parked until a source write wakes it. A changed item supersedes its previous version. A current native vector with matching basis, model, dimension, backend and input hash is reused. An idle step examines checkpoint and queue keys, not all repository threads.

Before a network attempt Gitcrawl rechecks the current tuple, historical binding, policy, exclusion, queued version and native input. The native provider client makes one request under a pinned, nonblocking archive fence with a three-second deadline; no redirects or provider retries. Settlement checks authority and version again and atomically stores the vector, exact input receipt and acknowledgement. A crash after a provider accepts a request but before SQLite commits can incur another charge. Do not interpret restart-safe local rows as exactly-once billing.

`park` withdraws only the named repository, preserving receipts, backlog, source rows and previously stored vectors. It does not require a live model grant. The last park removes the hooks. A legacy writer can then resume its ordinary work **only under its own existing authorization**. The parked interval is a coverage gap: enrollment refuses to silently resume across it. If the hook definitions, source journal or bound schema change unexpectedly, stop before further dispatch and reconcile against a new bounded baseline. Do not replace the original archive or reverse its WAL.

## Source identities and limits

The inbox uses the existing private `analytics_collection_state` with the `native_embed_inbox_v1:` prefix; numbered native change-contract table IDs are never reassigned. Its triggers share the archive-private `change_contract_` cleanup prefix. Both portable pruning and cloud-copy sanitization remove those hooks and private state from derived copies.

Each enrolled repo retains the latest 1,024 transactional input/vector change keys under its own sequence. A cursor binds epoch and sequence; a stale epoch, pruned interval or missing record is an explicit gap. Vector keys carry native thread ID, basis and model; source keys identify the native family and selected number. The stream carries no text or vector payloads and does not assert that a provider deleted a record. Native readers still need separate reader authority, a current grant, correct source version and exclusion checks. This is not a complete visibility, conversation, code or cluster feed.

Public schema 16 and the installed split schema 16 have incompatible change-contract IDs. The public candidate checks its actual layout before opening a writer. A split-lineage port must retain `threads_current`, its guarded contract and its existing table numbers, and must be separately qualified with its incumbent writer and rollback. **Do not swap these binaries or enable a held collector.**

## Exclusion, withdrawal and source-budget rules

When the native global node-exclusion ledger is nonempty, an existing document is **not** proof of permission. For `title_original` and `dedupe_text`, Gitcrawl reconstructs the selected materialization from the positively identified, nonexcluded parent and comments and checks exact equality. It withholds inputs it cannot reproduce (including unproven PR file/commit additions), missing node identities and derived summaries without complete contributor proof. For the `llm_key_summary` basis on v4, the owner checks every current summary contributor, the exact source revision and the native generation receipt before sending the selected summary. Older source receipts are indexed once in bounded pages. Before ordered input proof is enabled, the predecessor checks up to 64 KiB and 64 comments. On an enrolled v4 source, run `gitcrawl --config NATIVE_CONFIG code paging enable-input-proof` to install the chronological comment index. The transaction checks the keyed source journal and carries current file seals and inbox subscriptions across its single schema change. Subsequent turns resume the proof of the exact 7,000-byte, 6,000-rune native embedding prefix. They retain the source position, authorization metadata and input identity. An unfinished proof remains queued and an unverified contributor remains withheld. A released global exclusion starts a bounded reconciliation sweep. This is not evidence that all pending inputs are eligible.

The active subscription bound to the approval digest controls dispatch. To **withdraw** it, run `park` with the reviewed policy or its identical private custody copy and wait for successful completion. Only then remove/replace the policy file. Unlinking a file alone is not a revocation receipt for an already admitted HTTP request. Both `park` and actual HTTP dispatch hold the same grant fence. Dispatch additionally holds the original existing `runner.lock` in shared mode until transport and settlement finish, excluding even the predecessor's exclusive purge path. If the collector owns that lock, the candidate defers; do not suspend it, steal its lock, or install a new scheduler to clear this condition. The live owner must explicitly admit a handoff inside a fresh grant. A network request already accepted before withdrawal may have been billed.

An enrolled archive admits ordinary no-migration writable opens only against the enrolled schema cookie and native journal anchor. An unexplained cookie change, including removed then identically restored hooks, is a gap. Park and reconcile rather than blessing unchanged SQL. In the change stream `threads/subtree_removed` invalidates the parent and **all** descendants, including every vector basis/model even when SQLite's cascade cannot see the old parent; `thread_excluded_nodes/revalidate_scope` invalidates scope-dependent projections and never exposes the foreign excluded node ID.


## Ordinary source collection

The native organization watcher enrolls only the individually named policies
in its operator-configured `native_inbox_manifest` and pinned
`native_inbox_manifest_sha256`. Each entry is independently bound to its public
provider repository ID, node, full name, archive and current journal generation.
The source rechecks the configured manifest and the current, expiring public
grant before admission, dispatch and settlement. An immediate individual
withdrawal uses the existing serialized `park` operation. A parked subscription
does not silently resume.

The same analytics process holds its original exclusive runner lock while
performing this work between ordinary source cycles. The independent native
command continues to defer to that lock. Each active repository has a durable
bootstrap cursor and changed-input queue. The optional `step --scan` permits a
larger bounded local scan than the number of provider inputs, so closed, stale,
unqualified or reusable rows do not force a full repository rescan. An idle
seeded repository checks its queue prefix. The watcher honors the primary
cutoff and the ClawRouter retry deadline, separately from GitHub quota.

The native ClawRouter transport submits up to eight validated inputs per request
under the current grant and original source runner. It binds replies to explicit
provider input indices. The local transaction rechecks each input version before
storing the 3,072-value vector and receipt. A changed contributor keeps its new
queue entry. Exact replay reuses a matching stored vector. If transport fails
after submission, the owner reports the HTTP status, request and settlement
counts and observes its retry interval. A request accepted by the provider
before a local crash can incur a second charge during recovery.

A Studio owner may pin a v2 policy manifest with
`owner_authorization="until-parked"` to authorize the ordinary worker for the
exact listed, digest-bound descriptors until withdrawal. The descriptor,
enrollment, queue and per-input receipts keep their identities across this
change. The worker rechecks the root and descriptor at dispatch and settlement.
Removing an entry withdraws the standing root from that worker. The native
`embedding-inbox park` operation withdraws the enrolled scope across callers.
An independently invoked, time-limited leaf keeps its own deadline. A standing
root never extends a GitHub public grant or changes the permitted model.

### Native key summaries and source work windows

A Studio owner can opt the same exact repository descriptors into key summaries
by setting the native `summary_base_url` and pinning an owner manifest with
`summary_model` and `summary_endpoint`. The configured `gpt-5.4` Responses
request uses `store:false` on the Studio native proxy. The provider receives revision-bound canonical conversation evidence, and the native prompt asks for at most three short output lines. Every selected conversation must be
currently public, open and eligible, with current nonwithdrawn contributors.
Unpublished comments, drafts, owner-excluded source items and unsupported review
projections remain pending or withdrawn according to their source state.
A moderation label can collapse an otherwise published comment in GitHub’s
interface. Input qualification retains the native document bytes and checks the
same contributor identity, repository grant, publication and owner exclusions.
A one-time pass over already waiting input references applies this rule to older
enrollments. Public review evidence can include a recorded diff hunk.

The ordinary source runner publishes actual model windows after successful
primary work, retaining its primary deadline margin. Source-owned model
consumers share its one physical SQLite write connection while waiting for their
respective providers outside database transactions. Specific source events
wake queued numbers. The summary worker consumes both the native repository
inbox and keyed v4 changes for independently repaired PR children or blobs.
A cursor discontinuity rechecks the affected waiting work. Valid existing
summaries are reused by their input hash.

Every summary submission retains its enrollment epoch and a bounded in-flight
claim. Source authorization covers the completed TLS socket write; settlement
revalidates the claim, source scope and complete current evidence. The returned
text is reused while local settlement waits for another safe window. A crash
after upstream acceptance can require a later repeated charge. Operator commands
continue to honor independent leaf expiry, explicit per-repository park and the
provider's retry deadline.

A provider response identifying an oversized summary records the submitted revision, model, prompt and input hash. The ordinary worker reports `provider_input_limit` and advances to other threads. A new source revision is eligible for evaluation. Transient provider errors follow the existing retry deadline.
