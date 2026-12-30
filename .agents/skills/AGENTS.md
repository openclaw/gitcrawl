# Shared Maintainer Skills

The Crabbox repository maintains the [Crabbox skill](https://github.com/openclaw/crabbox/tree/6b3bbea1b6b999e440c5f945280e2a58841602f9/skills/crabbox).
Maintainers must install it before running Crabbox proof. Use a GitHub CLI
version that supports `gh skill install`.

If the destination is already occupied, move the existing `crabbox` directory
or symlink entry outside the directories your agent scans for skills. Keep any
symlink target in place. Install into the empty destination.

```sh
gh skill install openclaw/crabbox skills/crabbox --pin 6b3bbea1b6b999e440c5f945280e2a58841602f9 --dir "$HOME/.agents/skills"
```

Read the complete installed `~/.agents/skills/crabbox/SKILL.md` and its required
references before use. Honor an alternate installation location configured by
the operator. If the skill is missing, report that prerequisite.

Repository test, platform, live-access, and approval rules still apply. Installing
a skill grants no credentials or authority to run remote or live operations.
Follow the [source comment rules](../../AGENTS.md#source-comments) for repository-owned tooling.
Make shared skill changes in the Crabbox repository.
