---
title: Commands reference
nav_order: 15
permalink: /commands/
---

# Commands reference
{: .no_toc }

Complete CLI surface, one row per command. Use as a lookup table; deep documentation lives in the feature pages.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## Global flags

Put global flags before the command name. Use `gitcrawl help <command>` or
`gitcrawl help <command> <subcommand>` to inspect a command. Anywhere before
`--`, `--help` and `-h` show the most specific command's help and exit
successfully, even in place of a missing value.

Supply a nonblank value for each option and positional argument you include.
Omit optional arguments to use their defaults. Missing values, empty strings,
and whitespace-only values exit with code 2 before Gitcrawl opens the config
or archive. The one clearing operation is `gitcrawl configure --embed-base-url ""`,
which restores the shared endpoint.

Values can start with a dash, as in `gitcrawl search owner/repo --query "- first item"`
or `gitcrawl init --db -local.db`. Gitcrawl treats registered flags and tokens
that look like long flags (such as `--jsn`) as a missing value. To use a flag
as literal text, write `--query=--help`. For a positional query, put the text
after `--`, as in `gitcrawl search issues -R owner/repo -- --help`.

| Flag | Default | Description |
| --- | --- | --- |
| `--config <path>` | `$GITCRAWL_CONFIG` or default | Override config path |
| `--github-token-command <path>` | _(off)_ | Absolute executable for managed GitHub credentials; Unix only |
| `--format text\|json\|log` | `text` | Output format |
| `--json` | _(off)_ | Shorthand for `--format json` |
| `--no-color` | _(off)_ | Suppress ANSI color |
| `--version` | _(off)_ | Print version and exit (global only) |
| `--help` / `-h` | — | Print usage |

## Setup

| Command | Purpose | Detailed docs |
| --- | --- | --- |
| `gitcrawl init [--db --runtime-dir --portable-store --portable-db --store-dir --json]` | Create config, local database, and runtime directories; isolate all local paths under one root or clone a portable store | [Configuration](/configuration/#path-selection-edge-cases), [Portable stores](/portable-stores/) |
| `gitcrawl doctor [--json] [--locks]` | Health check for config, database, credentials, model selection, repo/thread counts, and optional SQLite lock diagnostics | [Configuration](/configuration/#gitcrawl-doctor) |
| `gitcrawl metadata [--json]` | Print the crawlkit command/control manifest for launchers and automation | — |
| `gitcrawl status [--json]` | Print read-only archive status, database inventory, and control state | — |
| `gitcrawl configure [--summary-model --embed-model --embed-base-url --embedding-basis --json]` | Update model fields in `config.toml` | [Configuration](/configuration/#gitcrawl-configure) |
| `gitcrawl version` | Print version | — |

## Repository metrics

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl metrics collect --config metrics.json [--json]` | Observe stars, forks, actual watchers, open PRs/issues, optional daily clones, and stable releases in a separate database | [Repository metrics](/metrics/) |
| `gitcrawl metrics import --config metrics.json [--json]` | Atomically import scoped NDJSON history from stdin, preserving NULLs and IDs | [Repository metrics](/metrics/#storage-imports-and-failures) |
| `gitcrawl metrics status --config metrics.json [--json]` | Inspect the metrics database without writes or network calls | [Repository metrics](/metrics/) |

For `metrics`, `--config` selects an independent JSON config; it never selects or
initializes the normal thread archive. No embedding or model calls are made.

## Sync

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl sync owner/repo [--state --since --numbers <refs> --limit --include-comments --include-pr-details --with pr-details --graphql-history --force --progress-file <absolute-path> --json]` | Sync issues and PRs from GitHub into local SQLite | [Sync](/sync/) |
| `gitcrawl analytics owner/repo [--apply --enrich --watch --once --org-grants-only --json]` | Audit/repair source publication dates, enrich stable identities, and maintain GraphQL updates ([opt-in public organization watch](/org-watch/)) | [Analytics source preparation](/analytics-source/) |
| `gitcrawl sync-failures owner/repo [--include-resolved --limit N --json]` | List failed issue, comment, and PR hydration attempts and optional resolved history | [Sync](/sync/#hydration-depth) |
| `gitcrawl coverage [owner/repo \| --repos owner/a,owner/b] [--min-missing-pr-details N --json]` | Report archive, PR-detail, and enrichment coverage/freshness | — |
| `gitcrawl fill-pr-details owner/repo [--limit --order --batch-size --reserve-rate-limit --include-comments --json-progress --json]` | Hydrate locally missing pull request detail rows in bounded batches | — |
| `gitcrawl capture owner/repo [--schema gitcrawl.capture.v1 --since RFC3339 --output path --json]` | Export a deterministic code-free conversation snapshot | [Conversation capture](/capture/) |
| `gitcrawl change-contract status\|enable [--retention N]\|bump --reason TEXT\|disable [--json]` | Report or manage the archive's in-store reader change contract | [Reader change contract](/change-contract/) |
| `gitcrawl refresh owner/repo [--with pr-details --no-sync --no-embed --no-cluster --strict-vectors ...]` | Wrapper that runs sync → embed → cluster | [Refresh and embed](/refresh-and-embed/) |
| `gitcrawl embed owner/repo [--number <ref> --limit --force --include-closed --json]` | Generate OpenAI embeddings for thread documents | [Refresh and embed](/refresh-and-embed/#embed) |
| `gitcrawl runs owner/repo [--kind sync\|embedding\|cluster --limit --json]` | List recorded run history | [Refresh and embed](/refresh-and-embed/#runs) |
| `gitcrawl code index owner/repo [--path --max-file-bytes --max-total-bytes --max-files --json]` | Index tracked text files from a local Git checkout | [Code indexing](/code-index/) |

`fill-pr-details --reserve-rate-limit` defaults to a floor of 1500 remaining
requests. Before every costful GitHub request, Gitcrawl reads `/rate_limit` and
stops when the latest shared-token snapshot shows that dispatching the next
request would cross that floor. The live probe observes other processes and
tools that share the token. This is best-effort because an unrelated consumer
can spend quota between the probe and request; the 1500 default provides
concurrency headroom. Pass `--reserve-rate-limit N` to choose another floor.
An incomplete fill, including a quota stop, exits nonzero while returning the
counts already committed. See [partial failures](/sync/#partial-failures).

For an end-to-end first-run sequence that combines `status --json`, `doctor --json`, `sync --numbers`, bounded `--sync-if-stale` search, `gitcrawl runs`, and Octopool live reads, see the [maintainer archive workflow](/maintainer-archive/).

## Inspect

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl threads owner/repo [--include-unavailable --include-closed --numbers --limit --json]` | List threads from local cache | — |
| `gitcrawl search owner/repo --query <text> [--include-unavailable --scope threads\|code\|all --mode keyword\|semantic\|hybrid --limit --json]` | Local thread/source search (direct mode) | [Search](/search/) |
| `gitcrawl search issues\|prs [query] -R owner/repo [--include-unavailable --state --json --limit --sync-if-stale]` | Local search (`gh search` shape) | [Search](/search/#gh-search-compatibility-mode) |
| `gitcrawl neighbors owner/repo --number <ref> [--limit --threshold --include-closed --open-at --created-after --merged-after --json]` | Vector-similar threads to a specific issue/PR | [Clustering](/clustering/#find-similar-threads-neighbors) |

## Thread References

Commands that accept a thread number also accept thread references:

- bare numbers: `123`
- hash references: `#123`
- path references: `issues/123`, `pull/123`
- scoped references: `owner/repo#123`
- full GitHub issue or pull request URLs

This applies to `sync --numbers`, `threads --numbers`, `summarize --number`, `embed --number`,
`neighbors --number`, all governance `--number` flags, and TUI jump input.

## Summaries and embeddings

| Command | Purpose |
| --- | --- |
| `gitcrawl summarize owner/repo [--number --limit --force --include-closed --json]` | Generate compact key summaries for current thread revisions |
| `gitcrawl embed owner/repo [--number --limit --force --include-closed --json]` | Generate thread vectors using the configured embedding basis |

## Cluster

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl cluster owner/repo [--threshold --min-size --max-cluster-size --k --cross-kind-threshold --limit --model --basis --include-closed --strict-vectors --json]` | Build durable clusters from vectors | [Clustering](/clustering/#generate-clusters) |
| `gitcrawl clusters owner/repo [--include-unavailable --sort size\|recent\|oldest --min-size --limit --hide-closed --json]` | Latest-run cluster summary, merged with closed durable rows | [Clustering](/clustering/#list-clusters) |
| `gitcrawl clusters-report owner/repo [--include-unavailable --sort size\|recent\|oldest --min-size --limit --member-limit --body-chars --hide-closed --json]` | Markdown or JSON report for top display clusters | [Clustering](/clustering/#cluster-report) |
| `gitcrawl durable-clusters owner/repo [--include-unavailable --include-closed --sort --min-size --limit --json]` | Strict durable-cluster audit view | [Clustering](/clustering/#list-clusters) |
| `gitcrawl cluster-detail owner/repo --id <n> [--include-unavailable --source auto\|run\|durable --member-limit --body-chars --hide-closed --json]` | Cluster + members detail | [Clustering](/clustering/#inspect-a-cluster) |
| `gitcrawl cluster-explain owner/repo --id <n> [...]` | Alias for `cluster-detail` | [Clustering](/clustering/#inspect-a-cluster) |
| `gitcrawl cluster-candidates owner/repo [--generation N --generations --limit N --members --rollback --json]` | Run-scoped computed candidate generations | [Clustering](/clustering/#computed-candidate-generations) |

## Governance

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl close-thread owner/repo --number <ref> [--reason --json]` | Local close on a thread | [Governance](/governance/#local-close) |
| `gitcrawl reopen-thread owner/repo --number <ref> [--json]` | Inverse | — |
| `gitcrawl close-cluster owner/repo --id <n> [--reason --json]` | Local close on a cluster | [Governance](/governance/#local-close) |
| `gitcrawl reopen-cluster owner/repo --id <n> [--json]` | Inverse | — |
| `gitcrawl exclude-cluster-member owner/repo --id <n> --number <ref> [--reason --json]` | Pull a thread out of a cluster | [Governance](/governance/#member-exclusion) |
| `gitcrawl include-cluster-member owner/repo --id <n> --number <ref> [--reason --json]` | Inverse | — |
| `gitcrawl set-cluster-canonical owner/repo --id <n> --number <ref> [--reason --json]` | Pin canonical thread for a cluster | [Governance](/governance/#canonical-member) |

## TUI

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl tui [owner/repo] [--include-unavailable --min-size --sort --layout --limit --hide-closed --json]` | Interactive cluster browser; `--json` emits a snapshot instead of launching the UI | [TUI](/tui/) |

## gh shim

`gitcrawl gh` moved to Octopool and now exits with a migration note.

Use:

```bash
octopool login
octopool gh api repos/openclaw/openclaw/pulls/123
```

`gitcrawl search issues|prs ...` remains the local mirror search path.

## Portable stores

| Command | Purpose | Docs |
| --- | --- | --- |
| `gitcrawl portable refresh --expected-remote URL [--store-dir PATH --portable-db PATH --branch main --git PATH --timeout 2m --min-free-bytes N --max-growth-bytes N --json]` | Validate and fast-forward a clean configured subscriber without regenerating config or invoking repair | [Portable stores](/portable-stores/#routine-subscriber-refresh) |
| `gitcrawl portable prune [--body-chars --no-vacuum --include-sync-failures --no-publish --json]` | Build a compact portable v2 backup and (optionally) `VACUUM` for publishing | [Portable stores](/portable-stores/#publishing-gitcrawl-portable-prune) |
| `gitcrawl portable export --profile current-state-v1 --output-dir PATH [--repository owner/repo --body-chars --database-name --public-path --max-bytes --json]` | Create a validated, optionally repository-scoped database-and-manifest generation without changing or publishing the active database | [Portable stores](/portable-stores/#derived-generations-gitcrawl-portable-export) |

## Not yet implemented

These command ideas appear in `SPEC.md` but are not available in the CLI. Invoking them returns an unknown-command usage error (exit code 2):

`key-summaries`, `merge-clusters`, `split-cluster`, `export-sync`, `import-sync`, `validate-sync`, `portable-size`, `sync-status`, `optimize`, `completion`

If you need any of these to land sooner, [open an issue](https://github.com/openclaw/gitcrawl/issues).
