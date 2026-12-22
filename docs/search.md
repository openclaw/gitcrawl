---
title: Search
nav_order: 8
permalink: /search/
---

# Search
{: .no_toc }

Local full-text and semantic search over the SQLite mirror, plus a `gh search`-compatible surface for scripts.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## Why local search

`gitcrawl search` runs against the local SQLite cache and the local vector store. It does not consume GitHub REST search quota and it returns deterministically ordered hits with full thread metadata. It is intended for **discovery**, not for write actions — use `gh` for the final live verification before commenting, closing, labeling, or merging.

Both local search forms omit transferred, deleted and unreadable threads
before applying the limit. Add `--include-unavailable` to include them. When
selecting JSON fields, request `availability` for the reason. See
[missing-thread evidence](/sync/#missing-thread-availability-evidence).

## Direct mode

```bash
gitcrawl search owner/repo --query "download stalls"
gitcrawl search owner/repo --query "manifest cache" --mode hybrid --limit 30 --json
gitcrawl search owner/repo --query "RefreshManifest" --scope code --json
gitcrawl search owner/repo --query "manifest cache" --scope all --json
```

| Flag | Default | Description |
| --- | --- | --- |
| `--query <text>` | _(required)_ | Search text |
| `--mode keyword\|semantic\|hybrid` | `keyword` | `keyword` uses SQLite FTS, `semantic` uses vector cosine, `hybrid` blends them |
| `--scope threads\|code\|all` | `threads` | Search GitHub thread documents, indexed source files, or both |
| `--limit <n>` | _(implementation default)_ | Maximum hits |

**Hybrid mode** is the most robust default — it blends full-text recall with semantic neighbors so typos, synonyms, and stack-trace fragments still surface relevant rows.

Code search is keyword-only. With `--scope all`, the selected thread mode runs
alongside keyword code search and the result streams are interleaved. Run
`gitcrawl code index` first; an unindexed repository simply contributes no code
hits.

JSON output:

```json
{
  "repository": "owner/repo",
  "query": "download stalls",
  "mode": "hybrid",
  "hits": [
    { "number": 123, "kind": "issue", "title": "...", "score": 0.81, "url": "...", "updated_at": "..." }
  ]
}
```

## `gh search` compatibility mode

The same command also accepts the `gh search` shape so scripts that already speak `gh` work without rewriting:

```bash
gitcrawl search issues "download stalls" \
  -R owner/repo \
  --state open \
  --json number,title,state,url,updatedAt,labels \
  --limit 30

gitcrawl search prs "manifest cache" \
  -R owner/repo \
  --state open \
  --json number,title,state,url,updatedAt,isDraft,author \
  --limit 20
```

To list issues without search terms, omit the query argument. An explicit
empty query, blank `--state`, or blank `--limit` exits with code 2.

In direct mode, `--query "- first item"` accepts a leading dash. Use
`--query=--help` to search for a literal flag name. For positional terms in
compatibility mode, put options first and use `--` before the query, as in
`gitcrawl search issues -R owner/repo --json number,title -- --verbose`.

Recognized flags in this mode:

| Flag | Description |
| --- | --- |
| `-R` / `--repo` | Target repository (also reads `GH_REPO`) |
| `--state open\|closed\|all` | Issue state filter |
| `--json` | Comma-separated field list (gh-compatible) |
| `--limit` / `-L` | Maximum rows |
| `--sync-if-stale <duration>` | Run one metadata sync first if the local mirror is older than the duration |

`--match`, `--sort`, and `--order` are unsupported in this mode and are
rejected with usage exit code 2. Remove them from migrated invocations; earlier
versions accepted these options without applying them.

Query qualifiers: `repo:`, `state:`, `is:open` and `is:closed` are applied, and
`is:issue` (for `search issues`) or `is:pr` / `is:pull-request` (for
`search prs`) are accepted. Other GitHub search qualifiers, such as `label:`,
`author:`, `assignee:`, `is:merged` and `created:`, and negated qualifiers are
not applied by local search. They are rejected with usage exit code 2; earlier
versions searched for them as plain text. Words that only contain a colon,
such as `TypeError:` or URLs, are still searched as text.

The output shape matches `gh search issues|prs --json ...` exactly so you can pipe into the same `jq` filters you already have.

## `--sync-if-stale`

```bash
gitcrawl search issues "hot loop" \
  -R owner/repo \
  --state open \
  --sync-if-stale 5m \
  --json number,title,url
```

If the most recent successful sync for this repo is older than `5m`, gitcrawl runs one metadata sync first and then answers the search from the freshly populated cache. The search result still comes from SQLite — only the staleness check triggers GitHub.

This is the right pattern for agents: keep latency predictable on cache hits, and bound the staleness window for everything else.

## Search and Octopool

`gitcrawl search issues|prs ...` is the local mirror search path. It accepts the common `gh search` argument shape for easy migration:

```bash
gitcrawl search issues "download stalls" -R owner/repo --json number,title,url
```

The old `gitcrawl gh` compatibility cache moved to Octopool. Use `octopool gh ...` for pooled GitHub reads.

## Combining with sync

A common discovery pattern:

```bash
# 1. Find candidates locally.
NUMS=$(gitcrawl search issues "download stalls" -R owner/repo \
        --json number --limit 20 \
        | jq -r '[.[].number] | join(",")')

# 2. Hydrate them with comments + PR detail in one round-trip.
gitcrawl sync owner/repo --numbers "$NUMS" --include-comments --with pr-details

# 3. Re-query with full conversational context (or open in TUI).
gitcrawl tui owner/repo
```

## Limits

- The keyword index covers titles, bodies, and (when synced) comments and review comments.
- Hydrated PR changed paths and commit subjects are included in thread keyword and embedding documents.
- Code scope covers the latest locally indexed tracked-text snapshot.
- Semantic search relies on the local vector store. Run `gitcrawl embed` first.
- Code documents are not embedded and do not participate in neighbors or clustering.
- Hybrid mode degrades gracefully: with no vectors, it behaves like keyword.
- Closed threads are included by the FTS index when synced; locally closed threads are filtered out by the `--hide-closed` flag where applicable.
