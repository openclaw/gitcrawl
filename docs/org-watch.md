---
title: Organization watch and public grants
permalink: /org-watch/
---

# Organization watch and public grants

The opt-in `analytics openclaw/openclaw --watch --enrich --org-watch` owner extends the primary history archive under its existing `runner.lock`; it is not an additional job. The explicit primary retains its existing discovery, retries, review recovery, actor and handoff receipts. Other public repositories receive bounded, restartable turns. This does not expand code indexing, metrics, model or embedding scope.

## Reader contract: `gitcrawl.org-public-grants.v1`

Read the single native SQLite row with a normal read transaction (never immutable mode on live WAL):

```sql
SELECT value FROM analytics_collection_state WHERE name='org_watch_public_v1:openclaw';
```

`value` is a full replacement JSON document:

```json
{"schema":"gitcrawl.org-public-grants.v1","complete":true,"org_login":"openclaw","org_id":"252820863","generation":"1","observed_at":"2026-12-03T07:00:00Z","expires_at":"2026-12-03T07:05:00Z","repositories":[{"github_repo_id":"1103012935","node_id":"R_kgDOQb6kRw","full_name":"openclaw/openclaw","visibility":"public","membership":"public_org"}]}
```

Numeric provider IDs and the positive incrementing publication generation are **strings**, not SQLite row IDs. `membership=installation` means present in the managed credential's installation list; `public_org` means confirmed by the separate public GitHub organization catalog. Public read access does not imply the app was installed on that repository. Both are current organization membership, not reader authorization for private material. The operator-pinned organization ID is `252820863`. Unknown members, ambiguous identity, internal and private repositories never appear. The supplied installation may select zero public repositories even when it can read the whole public organization. Do not describe the public catalog as selected installation membership.

Only trust `complete=true`, matching schema/organization ID/login, a positive generation, `observed_at <= now < expires_at`, an expiry at most five minutes after observation, exact supported membership, and `visibility=public`. Match repository ID, node ID and current full name against the native source in the **same SQLite snapshot**; a name prefix or old `raw_json.private=false` is not a grant. Missing, malformed, future, stale, ambiguous or absent entries deny. Capture this generation with derived work and revalidate it before publication/serving, including caches, aggregates and exports. Revoke prior projections when a tuple disappears. Existing retained history is not deleted and a grant does not imply history completeness.

Gitcrawl alone publishes this whole row atomically before expanded acquisition. Both source lists must finish; an interrupted refresh never renews old grants. A changed identity is held rather than automatically migrated; a failed selected-repository confirmation drops its grant before further collection. Revocation publishes a new generation without extending the original expiry. The single serialized scheduler rechecks live public identity for each selected repository, binds its response-level GraphQL checks and does not dispatch new expansion work after the grant expires. No reader may write the archive or its checkpoints.

Preflight with the same managed credential before changing any service:

```sh
gitcrawl --config SOURCE_CONFIG --github-token-command TOKEN_HELPER analytics openclaw/openclaw --org-census --json
```

This command does not open an archive or publish a grant. For another organization, specify `--org-id` explicitly. Keep all non-public census metadata in memory. Never infer installation membership from unauthenticated directory results or an unscoped user token.
