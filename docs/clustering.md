---
title: Clustering
nav_order: 9
permalink: /clustering/
---

# Clustering
{: .no_toc }

Group related issues and pull requests using vector similarity, hardened with deterministic GitHub reference evidence and cross-kind safeguards.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## How it works

Clustering builds a sparse nearest-neighbor graph over the local vector store. For each thread, gitcrawl picks the top `k` most similar threads (default 16). Edges below the cosine threshold (default 0.80) are dropped. The remaining graph is split into connected components capped at `--max-cluster-size` members.

Two safeguards keep mega-clusters from forming:

- **Title-token overlap.** A weak embedding edge needs concrete shared title tokens (4+ char alphanumeric tokens) unless its similarity is already high (≥ 0.90) or there is direct GitHub reference evidence (`#123`, `pull/123`, `issues/123`).
- **Cross-kind pruning.** Edges connecting issues to pull requests need a higher floor (`--cross-kind-threshold`, default 0.93) than issue↔issue or PR↔PR edges.

GitHub references found in titles or in the first ~240 characters of bodies generate **deterministic reference edges** with score 0.94. Body-only references later in the document are treated as weak evidence (need title-token overlap or other support). Single-digit numbers in prose are ignored as ambiguous; references must be at least two digits or use a fully qualified form.

The result is written to two tables that survive across runs:

- `durable_clusters` — stable cluster rows with stable IDs derived from the representative thread
- `durable_cluster_members` — thread-to-cluster mappings with override metadata

## Generate clusters

```bash
gitcrawl cluster owner/repo
```

The defaults match ghcrawl's tuning so the output is comparable across tools:

| Flag | Default | Description |
| --- | --- | --- |
| `--threshold <float>` | `0.80` | Minimum cosine score for an edge |
| `--cross-kind-threshold <float>` | `0.93` | Minimum cosine score for issue↔PR edges |
| `--min-size <n>` | `1` | Minimum members per emitted cluster |
| `--max-cluster-size <n>` | `40` | Hard cap on cluster size |
| `--k <n>` | `16` | Nearest-neighbor fanout per thread |
| `--limit <n>` | _(no limit)_ | Maximum fresh vector rows to consider; explicitly permits a partial run |
| `--model <name>` | _(config)_ | Embedding model override |
| `--basis <name>` | _(config)_ | Embedding basis override |
| `--include-closed` | _(off)_ | Include closed threads |
| `--strict-vectors` | _(off)_ | Require complete fresh configured vectors before mutation |

Every active vector-backed thread is represented in the result: singleton clusters use `kind = singleton_orphan`, multi-member clusters use `kind = duplicate_candidate`.

Clustering excludes stale configured vectors and reports incomplete work as `partial` without retiring clusters outside the processed subset. When no fresh configured vectors exist, the default preserves the established compatible fallback to existing vectors from another model or basis. Use `--strict-vectors` to require complete fresh configured coverage and fail before mutation; `--limit` remains an explicit non-retiring partial run even in strict mode.

## List clusters

```bash
gitcrawl clusters owner/repo
gitcrawl clusters owner/repo --sort size --min-size 5
gitcrawl clusters owner/repo --sort recent
gitcrawl clusters owner/repo --hide-closed
```

| Flag | Default | Description |
| --- | --- | --- |
| `--sort recent\|oldest\|size` | `size` | Ordering |
| `--min-size <n>` | _(none)_ | Minimum active member count |
| `--limit <n>` | _(no limit)_ | Maximum cluster rows |
| `--hide-closed` | _(off)_ | Hide locally closed clusters |
| `--include-closed` | _(deprecated)_ | Closed clusters are included by default |

`gitcrawl clusters` shows the latest raw run's clusters first and merges closed durable rows in as historical context. For a strict durable-only audit view (no merging with the latest run), use:

```bash
gitcrawl durable-clusters owner/repo --include-closed
```

GitHub-closed members are hidden from latest-run cluster summaries by default; pass `--include-closed` to see the full historical view.

## Cluster report

```bash
gitcrawl clusters-report owner/repo --limit 10 --min-size 5
gitcrawl clusters-report owner/repo --json
```

| Flag | Default | Description |
| --- | --- | --- |
| `--sort recent\|oldest\|size` | `size` | Ordering |
| `--min-size <n>` | `5` | Minimum active member count |
| `--limit <n>` | `10` | Maximum cluster rows |
| `--member-limit <n>` | `8` | Maximum member rows per cluster |
| `--body-chars <n>` | `240` | Body snippet length per member |
| `--hide-closed` | _(off)_ | Hide locally closed clusters |
| `--json` | _(off)_ | Emit the hydrated report payload |

The Markdown report uses the same display view as `gitcrawl clusters`, then adds an at-a-glance table, per-cluster metadata, member tables, and key snippets.

## Inspect a cluster

```bash
gitcrawl cluster-detail owner/repo --id 123
gitcrawl cluster-explain owner/repo --id 123    # alias
```

| Flag | Default | Description |
| --- | --- | --- |
| `--id <n>` | _(required)_ | Cluster ID |
| `--source auto\|run\|durable` | `auto` | Choose latest raw-run cluster IDs or durable cluster IDs when they collide |
| `--member-limit <n>` | _(no limit)_ | Maximum members to return |
| `--body-chars <n>` | `280` | Body snippet length per member |
| `--hide-closed` | _(off)_ | Hide locally closed members |

`cluster-explain` is the same command — it exists so the verb reads naturally in agent prompts ("explain why these things ended up together").

## Find similar threads (neighbors)

```bash
gitcrawl neighbors owner/repo --number 123 --limit 10
```

| Flag | Default | Description |
| --- | --- | --- |
| `--number <n>` | _(required)_ | Source issue/PR |
| `--limit <n>` | `10` | Maximum neighbors |
| `--threshold <float>` | `0.2` | Minimum cosine score |
| `--include-closed` | _(off)_ | Include closed issue and pull request vectors |
| `--open-at <time>` | _(off)_ | Only rows created by the time and not closed by then; implies `--include-closed` |
| `--created-after <time\|ref>` | _(off)_ | Only rows created after the time, or numbered after the issue/PR reference |
| `--merged-after <time>` | _(off)_ | Only pull requests merged after the time; implies `--include-closed` |

Time filters take an RFC 3339 time or a `YYYY-MM-DD` date (UTC) and apply before `--limit`. Comparisons use SQLite date functions with millisecond precision. `--created-after` also takes an issue or pull request reference (`456`, `#456`, or its URL) and keeps rows numbered after it.

Each neighbor row carries the thread's `state`, `html_url`, `is_draft`, and, when known, `author_login`, `author_association`, `created_at_gh`, `closed_at_gh`, `merged_at_gh`, and `closed_at_local`, so a closed row can be told apart from a merged one without a second lookup. The output's `state_as_of` is the start of the newest successful complete open (or all) sync, one without `--numbers`, `--limit`, or `--since`; it is omitted when none is recorded. Failed runs and partial checkpoints do not advance it. This is a sync-and-sweep watermark, not a guarantee that all historical threads have been imported.

### How far row state and time filters can be trusted

The archive keeps each thread's current GitHub values, not its history. What follows from that:

- **Each row is current as of `state_as_of` or later.** A complete sync lists every open thread and sweeps closed threads updated since the previous complete sync started, and `state_as_of` is the start of the newest one, so it is no later than the time any row's `state`, `closed_at_gh`, and `merged_at_gh` were read: the listing runs after the start, and `sync --numbers` can refresh a row afterwards. Changes after a row was read are not in the archive. This holds once sweeps cover the time since each row was stored. The first sweep of an archive reaches back only to the earliest pull of a row that is still open (or 24 hours when there is none), so a closed row stored earlier keeps an older `closed_at_gh` if it was reopened and closed again before that; `sync --state all` refreshes every row.
- **A merge is final.** `merged_at_gh` never changes once set. For archived rows covered by the sweeps above, `--merged-after` filters recorded merge times through `state_as_of`; later merges may be missing. Threads never imported into the archive cannot appear in results. Use `sync --state all` to backfill historical threads and refresh legacy closed rows.
- **Creation is fixed, and numbers follow it.** `created_at_gh` and the number never change, and GitHub numbers issues and pull requests together in creation order, so `--created-after <ref>` needs no clock.
- **`--open-at` errs only by including rows.** It reads the current `created_at` and `closed_at`, and reopening clears `closed_at`, so a row with a reopen in its history counts as open from creation to its latest close. It can list a row that was closed at that moment, but never drops one that was open, apart from the stale closed rows described above.

Similarity and these filters find candidates; confirm the current state with `gh` before acting on one.

```bash
# Pull requests that were open when issue 123 was filed.
gitcrawl neighbors owner/repo --number 123 --open-at 2026-09-01T10:00:00Z --json \
  | jq '.neighbors[] | select(.kind == "pull_request")'

# Similar pull requests merged after my pull request was opened.
gitcrawl neighbors owner/repo --number 456 --merged-after 2026-09-15 --json
```

Useful for "what else looks like this?" without committing to a cluster. If the source row is present but lacks a current embedding, the CLI command backfills that one row when an OpenAI key is configured; otherwise it prints the exact `gitcrawl embed --number ... --limit 1` command to run. The TUI's `n` shortcut and "Enter on a member" also load vector neighbors for the selected row.

Large `--limit` values are supported without hitting SQLite's SQL variable limit when loading result metadata. Neighbor search still scores all eligible stored vectors, so larger archives can take longer even with a small result limit.

## Tuning recipes

### My clusters are too greedy

Symptom: unrelated bug reports merged together.

```bash
gitcrawl cluster owner/repo --threshold 0.85 --cross-kind-threshold 0.95
```

Tighter thresholds drop more weak edges. The `--cross-kind-threshold` raise specifically helps when an issue and a PR keep getting glued together because of shared boilerplate.

### My clusters are too sparse

Symptom: clear duplicates landing in separate clusters.

```bash
gitcrawl cluster owner/repo --threshold 0.75 --k 24
```

Lower threshold + higher fanout. Watch for false merges via `cluster-detail`.

### Make a single big cluster smaller

Symptom: one cluster has 40 members and is incoherent.

```bash
gitcrawl cluster owner/repo --max-cluster-size 20
```

Or slice it manually:

```bash
gitcrawl exclude-cluster-member owner/repo --id 12 --number 456 --reason "different repro"
```

See [Governance](/governance/) for the full override workflow.

## Re-clustering and stable IDs

Durable cluster IDs are derived from the representative thread, so they survive re-runs of `cluster` and `refresh`. This means:

- Local closes (`close-cluster`), exclusions, and canonical member overrides persist across re-clustering
- You can safely re-cluster after every refresh without losing maintainer state

Cluster runs are recorded in `run_records` and visible via `gitcrawl runs --kind cluster`.

## Computed candidate generations

The native available-subset producer keeps durable IDs stable by quarantining
any computed candidate whose identity is ambiguous: merges, splits and
protected targets. Those threads keep their retained durable membership, but
the current computation would otherwise be invisible. Every accepted native run
now also records its complete computed partition as an immutable
`gitcrawl.cluster-candidates.v3` generation, and selects it, in the same
transaction:

- Candidate IDs are `GENERATION:ORDINAL`. They are scoped to that run and are
  not claimed stable across topology changes. Durable IDs remain the stable,
  curated domain.
- `observed_overlaps` lists durable groups that share active members with a
  candidate. These are lineage observations, not aliases or equivalence. The
  six durable history tables (`cluster_groups`, `cluster_memberships`,
  `cluster_overrides`, `cluster_closures`, `cluster_aliases`,
  `cluster_events`) are never written by generations.
- `durable_status` says whether the v2 run published the candidate under a
  durable ID (`published`, with `durable_cluster_id`) or quarantined it
  (`identity_quarantined`). Both are present in the computed generation.
- Generation rows cannot be updated or deleted, with one exception: owner
  removal (`purge`) deletes a removed thread, then its member rows, and readers derive
  counts and representatives from the remaining members.
- `cluster-candidates --rollback` selects the previous generation. The next
  accepted run selects its own generation again. A ref no-op run records
  nothing.

```bash
gitcrawl cluster-candidates openclaw/openclaw --limit 20 --json
gitcrawl cluster-candidates openclaw/openclaw --generations --json
```

The dedicated native cluster reader also permits `cluster-candidates`, but not
`--rollback`. Strict v2 scope metadata is unchanged; consumers that need
current computed clusters read this explicit, versioned domain rather than
reinterpreting v2 scope fields.

## See also

- [Governance](/governance/) — close clusters, exclude members, set canonical
- [TUI](/tui/) — the interactive cluster browser
- [Concepts](/concepts/#cluster) — durable clusters and cluster kinds


### Configured native publication

For a complete enrolled model and its ordinary full partition, `gitcrawl cluster`
uses the repository's native identity reconciliation. The full calculated
partition is stored as an immutable candidate generation. Unambiguous groups
may refresh. Previously protected identities, source-owned manual decisions
and historical groups retain their rows. The durable run, candidate generation
and selected pointer commit together. A replay of unchanged input preserves an
operator's explicit generation rollback.

The command reports the model, basis, dimensions, computed counts, durable
counts, selected generation and publication scope. A filtered computation
against an existing authoritative generation can report `computed_only` without
changing the durable selection. `cluster-candidates` returns the selected
computed partition; `clusters` returns durable groups and their reconciliation
status. The TUI JSON identifies the selected candidate generation and its run.

Local graph computation uses previously acquired native data. Its evidence
records the source collection frontier, the graph-input capture and the local
publication recheck independently. Public source identity, exact enrolled
vector bytes, model input hashes, owner exclusions, the producer's consumer
exclusion file and curation are verified at publication. The model-dispatch
lease continues to govern actual provider requests. An explicit source
withdrawal or changed input refuses publication until fresh evidence exists.

The native source qualification clock includes the most recent recorded coverage, lane frontier and latest discovery-attempt clocks. A later successful lane can qualify the preceding complete source observation. Failed or stale discovery still prevents an authoritative publication.
