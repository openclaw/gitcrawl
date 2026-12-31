---
title: Code indexing
nav_order: 9
permalink: /code-index/
---

# Code indexing
{: .no_toc }

Load tracked source files from a local Git checkout into gitcrawl's separate
code-document index.
{: .fs-6 .fw-300 }

1. TOC
{:toc}

## Public organization manifests

`analytics OWNER/PRIMARY --org-watch --watch --org-code` enables a bounded default-branch file lane on the **same** native owner as ordinary issue and PR collection. Without `--org-code`, organization history behavior is unchanged. The code lane runs after ordinary history, honors the flagship safety margin and shared cooldown, and has its own durable repository rotation. It cannot produce positive history scheduling credit. There is no second organization watch or per-repository clone. Do not turn the flag on while another writer is responsible for any of the same snapshots. The existing official OpenClaw main code producer remains the sole file publisher for GitHub repository ID `1103012935`; its opt-in manifest bridge and owner handoff are described in the [native-code runbook](https://github.com/openclaw/gitcrawl/blob/main/scripts/native-code/README.md).

Only a fresh existing [public grant](/org-watch/) qualifies. A repository's provider ID, node, current full name, owner, visibility and default branch must agree; a name or blob hash alone grants nothing. Capture pins the default commit and root tree, traverses bounded non-recursive trees, and verifies Git object identities. Eligible regular UTF-8 text is addressed by exact path and SHA-256. Unchanged or renamed blobs in an already populated repository cache need no new body fetch. Binary, oversized and nonregular entries are accounted separately. A truncated response, grant loss, deadline, policy cap or cache pressure is not an empty repository or a complete manifest. Current state is per repository; no global all-repositories atomicity is implied.

If the per-repository staging engine spends its own time slice, it can yield to another eligible repository using only committed progress. A completed response that contradicts public visibility or repository identity instead withdraws the grant and stops the wave, even if the slice has just expired. Expired positive evidence cannot authorize another object request or publication. A helper that times out is not proof of a clean yield: the production token command reports an opaque failure, so selection fails closed. Only a selector that explicitly returns the observed context sentinel (possibly wrapped, with no other cause) can qualify as a clock-only failure.

On acceptance the native transaction publishes `code_snapshots`, its exact `code_documents` membership and `org_code_manifest_v1:<GitHub repository ID>`. It removes superseded derived paths for that repository; it does not remove issue/PR history. A verified unborn repository is a separate observation, not a synthetic commit. Published rows retained when authority expires are not permission to read or send them. Consumers must revalidate current grant, selected repo/type policy and accepted source version; full-reader code permissions and model-provider egress are independent.

The enrolled local file worker alternates staging and retirement pages on its
existing single archive connection. Each retirement transaction uses the existing
limit of 512 files or 4 MiB, a two-second deadline and an 8 GiB free-space reserve,
and rotates across native repositories outside the separate flagship publisher.
It drains `gitcrawl:retired-v1` snapshots even when no successor is being staged;
it verifies inside the transaction that the snapshot is not the accepted or
staged pointer. Retirement can run while issue/PR coverage is incomplete, without
provider requests or a current public grant. Collection, staging and publication
retain their existing provider authorization and primary-safe windows. This
prevents fast local staging from outpacing cleanup tied to less frequent provider
head checks. Paging pauses and owner shutdown stop both lanes.
Retirement emits ordinary native journal deletions for downstream readers.
Freed SQLite pages become reusable within the archive; this is not a claim that
the database file or filesystem allocation has shrunk.

Use `analytics OWNER/PRIMARY --org-code-status --json` on the existing local archive for read-only coverage, with the pinned `--org-id` for an organization other than OpenClaw. Distinguish an accepted manifest matching the **last observed** head from present-time provider freshness, and incomplete staging from an accepted zero-file snapshot. For deployment verification compare full-reader path/text/digest evidence from more than one repo, check an ordinary head update and removed path, and confirm issue/PR acquisition and reader-tier denials still behave normally. Do not infer code coverage from the conversation backfill or from an empty search result.

## Index a checkout

Mirror the GitHub repository first, then point gitcrawl at a checkout:

```bash
gitcrawl sync owner/repo
gitcrawl code index owner/repo --path /path/to/checkout
```

The repository identity comes from `owner/repo`; `--path` supplies the local
Git worktree. The command records the current `HEAD`, whether tracked files are
dirty, file counts, indexed bytes, and skip counts.

Defaults:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--path` | `.` | Git checkout to scan |
| `--max-file-bytes` | `524288` | Skip larger files |
| `--max-total-bytes` | `268435456` | Refuse unexpectedly large text corpora |
| `--max-files` | `100000` | Refuse unexpectedly large text corpora |

Only stage-0 regular blobs returned by `git ls-files --stage` are considered.
Symlinks, submodules, paths that resolve outside the checkout, other
non-regular files, tracked paths absent from the worktree, NUL-containing
files, invalid UTF-8 files, and oversized files are skipped. Untracked files
are ignored.

Each successful index replaces the previous code snapshot for that repository,
so deleted and renamed paths do not linger in search.

Code indexing requires a normal local database. Portable-store runtime mirrors
are refreshed from their published source and therefore reject `code index`;
the source corpus is never added to the portable payload.

## Search source

```bash
gitcrawl search owner/repo --query "RefreshManifest" --scope code
gitcrawl search owner/repo --query "manifest cache" --scope all
```

Code search uses local SQLite FTS. `--scope all` interleaves thread results and
code results within the requested limit.

## Boundaries

Code documents are deliberately separate from GitHub thread documents. They do
not enter OpenAI embedding requests, semantic neighbors, or durable duplicate
clusters. Portable-store and cloud publish flows also remain focused on GitHub
archive data.
