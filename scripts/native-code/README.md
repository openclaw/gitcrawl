# Official-main native code producer

The code index follows `https://github.com/openclaw/openclaw.git`, branch `main`.
The previous scheduled producer scanned a development worktree without fetching,
so it could correctly report unchanged while that checkout stayed pinned.

`upstream.py` owns only `<state-dir>/upstream/source.git`, a private bare cache.
It fetches main before owner settlement and retains an immutable metadata receipt
with the exact full commit ID, tree, commit timestamp and observation timestamp.
There is no checkout, reset, source-file execution, or read from a serving Gateway
or development tree. Git configuration/remote and cache ownership are checked.
Fetch failure preserves the previous publication and records failure; a cached
commit is never relabelled as a successful current upstream observation.

The commit scanner reads Git objects directly with `ls-tree`/`cat-file`, validates
blob identities, and applies the existing text/language/size rules. Every document
comes from the one captured commit even if main advances. Worktree state is
irrelevant; committed snapshots have `worktree_dirty=false`. Limits remain
512 KiB per file (larger files skipped), 1 GiB accepted text, 100,000 documents,
45 seconds scan and 90 seconds atomic write. Missing objects, partial reads and
corpus-limit failures refuse the entire publication. The cache has a 4 GiB
admission budget and requires 2 GiB free; it never prunes source archives,
upstream receipts or existing recovery material. When the owned bare cache
exceeds 2 GiB (with at least 2 GiB free), `upstream.py` compacts it in place
with `git gc --quiet --prune=now` so unreachable objects from earlier shallow
fetches do not exhaust the budget. Both Git directory paths must point at the
owned cache. On timeout or interruption, the controller signals the Git process
group and gives it a bounded chance to clean up, then force-kills remaining
members and reaps the direct child before releasing the lock. The controller
does not wait for individual exit notifications from grandchildren after a
forced stop. Compaction fails if Git reports a diagnostic despite returning
success. Receipts record what was fetched; they do not pin
Git objects. A later fetch can make an older commit eligible for compaction
even if publishing the new snapshot fails. The existing SQLite snapshot stays
intact. Exceeding the 4 GiB budget after compaction or dropping below 2 GiB free
remains an explicit failed cycle, not a fresh result.

`run_code_update.py` retains the prior native lifecycle: shared controller lock,
preparation while core collection runs, exact no-op without owner settlement,
fsynced handoff journal, brief settlement of the original analytics owner only,
original runner lock and schema16/inode/provider checks, and immediate restoration
of the same analytics job. Its existing journal-only recovery helper remains
compatible. The native SQLite writer opens an existing archive without migration
or creation and retains the delivered FULL/Darwin full-flush policy.

After settlement, the wrapper writes and fsyncs the prepared digest in a private
same-directory file, closes it, then hard-links it to the per-run gate. The
first visible gate is complete; an existing name is never replaced or removed
on collision. The native writer still refuses a mismatched digest before locking
or writing the archive. Neither file is used to resume an interrupted commit.

Code readiness is independent of issue/PR provider completeness. It requires the
verified native core baseline and valid `analytics_coverage.through` and
`observed_at` clocks within five minutes, with frontier <= observation <= now.
The same checks run under `runner.lock` after settlement, rejecting either clock
regressing since preparation. Missing, stale, future or invalid progress refuses
publication. Unresolved provider items may keep `complete=0`: code publication
never clears their retries, changes backoff, removes source evidence or claims
complete coverage. Receipts retain `core_progress_at_prepare` and, for a commit,
`core_progress_at_commit`, including the actual `coverage_complete` value.
The unchanged code no-op still avoids settlement. Cluster/vector admission is
unchanged and continues to require its separate complete/current-input contract.

The original `ReplaceCodeSnapshot` transaction publishes snapshot metadata and all
documents together, removing obsolete derived code rows atomically. An interrupted
write leaves the prior generation. The no-op check includes commit, source root,
dirty flag, counts and the complete path/language/content-hash/byte-size set.
There are no schema changes or observation-feed activation. Authoritative H is
the sole destination; writable portable P and all source histories stay separate.

Existing reader fields remain unchanged: `code_snapshots.git_sha`,
`worktree_dirty`, `file_count`, `byte_count`, `indexed_at`, and `code_documents`.
`source_root` is a private cache path. Supplemental `upstream` receipt fields
identify remote, branch, full commit, tree and observation time. Each successful
cycle has its own receipt; `last-code-result.json` provides a code-specific latest
pointer, independent of embedding/cluster receipts sharing the lifecycle directory.
Native code text is not submitted for embedding by this producer.

The isolated CLI/store files use the `native_code_overlay` build tag. Delivery
builds them against the pinned source baseline using the existing held-capture
exclusion overlay; `native_store.go` and its tests map into `internal/store`.
This does not build or install the held source-capture candidate. Install immutable
artifacts outside the checkout and preserve the existing 900-second code cadence,
without KeepAlive. Restore the previous code-job plist/artifact for rollback;
never roll the live database backward.

Focused checks use synthetic repositories and databases:

```
python3 -B scripts/native-cluster/test_overlay.py
go test ./internal/codeindex -run TestScanCommit
python3 -m unittest discover -s scripts/native-code -p 'test_*.py'
go test -overlay DELIVERY_OVERLAY -tags native_code_overlay ./internal/store -run 'TestNativeProducerCodeNoopAndRollback|TestNativeProducerExistingWriterNeverMigrates|TestNativeCodeWriterFlushAndObsoleteReplacement'
go test -overlay DELIVERY_OVERLAY -tags native_code_overlay ./scripts/native-code/cmd -run TestCodeCommitGate
```

The shared overlay harness runs both native cluster and native code store/command
tests in separate Go invocations. Linux and macOS CI run this harness, including
the code commit-gate and core-progress admission cases.

Before live publication, verify the exact reviewed bundle and source receipt,
then retain a native document/count/hash comparison and deleted-path check for
the downstream reader owner. Verify ordinary core progress after restoration.

### Organization manifest bridge (opt-in, rollout held)

For either common-manifest graph, pass `--collector-binary-sha256` for the exact analytics owner as well as the producer digest. Handoff verifies the collector before settlement and before restoration. A missing/mismatched journal binding is a hold, not permission to bootstrap a changed executable at the same path.

The integration switch is `--org-manifest` on the **existing** code controller;
without it, the existing publisher and its unchanged fast path are untouched.
Do not turn on a second code writer. The organization scheduler must reserve
`openclaw/openclaw` for this owner, even when the owner is offline. Its only
flagship code acquisition is the grant-checked default-head probe, persisted in
`org_code_progress_v1:<github_repo_id>` with status `incumbent_head_observed`,
repository ID/node/name, head branch/commit/tree and UTC `observed`. This is not
an accepted manifest. The fetched `main` ref and a cached local default-branch
setting are not evidence that `main` is the provider's current default.

The bridge independently joins that observation (at most 15 minutes old) to
both the captured Git receipt and `ScanCommit`'s immutable content. It uses the
same common member digest: bytewise sorted path, Git blob OID, SHA-256, byte
size, language. The existing scanner verifies OIDs but does not return them;
the bridge reconstructs each OID from resident text off-lock, not from another
checkout, API, or object walk. The incumbent's caps remain 1 GiB / 100,000
accepted files / 512 KiB per file, **not** the peer's 256 MiB total default.

Under the existing settled code-owner lock and write deadline, an exact
repository ID (`1103012935`), authorized public local binding, still-current
grant generation and matching head permit publication at
`org_code_manifest_v1:1103012935`. A changed snapshot and receipt commit or
roll back together. If evidence is missing, changed legacy code still publishes
with no common receipt for the pruned generation. Initial adoption of an
unchanged snapshot verifies its stored text against the scan, but does not
reinsert code or rebuild FTS. A later unchanged accepted head needs no
settlement. The incumbent keeps its original private `source_root` and
`indexed_at`; the common `accepted_at` is the actual later acceptance time and
`source_time` is the provider default-head observation, **not** a synonym for
`indexed_at`. Readers must bind exact ID/commit/counts to the current snapshot,
use incumbent-specific root/cap/clock checks, and independently check the
current public grant. An old receipt is never proof of present access.

**Activation gate (not performed):** qualify both readers against the above
contracts first. The org scheduler and its public store writer must exclude this
immutable ID even on a renamed/suspended/unavailable controller; never infer
permission to take over from an expired receipt. Enable the switch only on the
original pinned controller. Observe its next ordinary code-specific
`last-code-result.json` with `org_manifest_owner: native-code`,
`org_manifest_repository_id: "1103012935"`, fresh `scanned_at`, clean Git SHA
and the existing upstream proof before enabling the peer lane. This proves
owner activity, not coverage: `org_manifest_current: false` is expected without
a matching head observation. Require subsequent positive accepted DB receipt,
independent current grant, the exact current snapshot and ordinary collector
restoration before declaring common coverage. If management rolls back the
switch, stop treating common receipts as active and re-verify reader binding;
legacy-only replacement does not maintain prior common pointers.

Local synthetic qualification (`BenchmarkNativeManifestFlagship`, 3 iterations,
M3 Ultra, `GOMAXPROCS=2`): 67,970 reversed paths × 9,200 resident bytes
(625,324,000 bytes), 0.330 s per off-lock digest, 54.4 MB cumulative allocation.
Shared fixture text keeps physical memory bounded; this measures repeated Git
hashing and tuple serialization, **not** disk scan, initial stored-text
comparison, SQLite replacement, controller downtime or live throughput. The
existing full rewrite budget is unchanged; never schedule it in an 8 s peer
turn. Validate actual adoption/changed-head timing on the owner's authorized
ordinary cycle, not by a second publisher or a foreground live benchmark.

An enrolled flagship publication uses an independent managed GitHub App
default-head observation and the official main Git capture. Grant, physical
archive, repository, tree and observation order are rechecked before the
atomic pointer switch. If a candidate is unconfirmed, the controller writes
a separate deferred receipt and retains the last accepted files, manifest and
successful result. A GitHub retry deadline is honored before the next attempt.
