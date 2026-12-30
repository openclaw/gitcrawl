# Shared Maintainer Skills

The Crabbox repository maintains the [Crabbox skill](https://github.com/openclaw/crabbox/tree/6b3bbea1b6b999e440c5f945280e2a58841602f9/skills/crabbox).
Maintainers must install it before running Crabbox proof. For a fresh install,
use the revision linked above and follow the
[Crabbox agent guide](https://github.com/openclaw/crabbox/blob/main/docs/integrations/agents.md).
Choose an empty `crabbox` destination in a skill discovery directory you
control that resolves outside any shared catalog checkout.

Keep a working installation active until you can follow the owner guide's
staged migration and rollback instructions.

Read the complete installed `~/.agents/skills/crabbox/SKILL.md` and its required
references before use. Honor an alternate installation location configured by
the operator. If the skill is missing, report that prerequisite.

Repository test, platform, live-access, and approval rules still apply. Installing
a skill grants no credentials or authority to run remote or live operations.
Follow the [source comment rules](../../AGENTS.md#source-comments) for repository-owned tooling.
Make shared skill changes in the Crabbox repository.
