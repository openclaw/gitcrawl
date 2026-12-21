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
members and reaps the direct child before releasing the lock. If a check for
remaining group members returns a permission error, cleanup keeps waiting
within the original deadline. macOS can also deny stop signals when only
exited processes await collection. The controller checks the group's process
states in that case and reports the error if any member could still be running.
It does not wait for individual exit notifications from grandchildren after a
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
