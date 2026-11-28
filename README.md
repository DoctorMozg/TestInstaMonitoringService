# Comment-Triggered Automations: Blotato Take-Home

Backend design for automations that start when someone comments on a customer's social media post. Written in TypeScript.

## Brief

> Saved verbatim from the assignment.

Blotato Take Home

We want to let customers create automations that begin when someone comments on one of their social media posts.

For example:

When someone comments "pricing" on any Instagram post:

1. Reply to the comment with "Sent you a DM!"
2. Send the user a DM asking for their email address.
3. Wait for the user to respond.
4. Once an email address is received, send them another DM containing a link.

Design the backend system that would support this automation.

You are free to decide how general or extensible the automation system should be, as long as you explain and justify your decisions.

This feature already exists in my product. I am not evaluating whether your solution matches my implementation; I am evaluating your reasoning and engineering decisions.

You can assume the system already supports receiving comments and messages, replying to comments, and sending messages to social media platforms.

Describe the architecture, data model, and execution model, as well as any important reliability or concurrency considerations.

In addition, include a short write-up describing which parts of your solution you developed yourself and where you used AI.

## AI use

I worked in Claude Code (Claude Opus 5.5) with my own `mz-*` plugin pipelines: `mz-research-pipe` for research and `mz-gov` (`govern`) for architecture decisions. There is no implementation code yet. The repo holds research, decisions and a design doc.

### What the AI did

- **Research.** I set the topic. AI web-research agents (deep-research) produced `.mz/research/2026_11_28_research_automation_backend_strict_ts.md`.
- **Drafting.** AI wrote all eight ADRs in `docs/decisions/` and the design doc `docs/design/0001-backend-architecture.md`.
- **Review.** AI critic panels (alternatives, reversibility, blast radius, assumptions) reviewed each draft. Separate AI audits then checked the ADRs against each other and the design doc against the ADRs. The coverage audit checked 480 claims.

AI also produced, from my prompts, the original architecture proposal the decisions started from (`.mz/task/2026_11_28_govern_program/proposal.md`) and the initial `CLAUDE.md`. The only text I put in by hand is the brief, copied verbatim from the assignment.

### What I did

I didn't write the ADR text. What I contributed was judgment at the gates. I read the full text of every ADR and the design doc before signing off, and each one's provenance footer records my approval and its timestamp. Seven amendment rounds were shown to me as diffs, and I approved them. The first sign-off on ADR-0001 and ADR-0002 was rejected, because I had been asked to approve text I hadn't seen. I approved both once the full text was pasted.

At each decision point I chose between options. Examples:

- moving `migrate` to `app/migrate.ts`
- replacing a dead-count alert with a last-OK-age gauge
- storing undecodable webhook items and acking 2xx
- letting ADR-0005's "treated as delivered" rule win for dead sends
- stripping NUL bytes from every item
- an operator script for account-less dead jobs
- taking "guidance" instead of a fourth review round

### Where the AI was wrong

Review caught these:

- An alert rule ("more than 4 dead in 1 h") that could never fire.
- Amendment wording that read as if `subscription_check` jobs carried no account id.
- An edit to a signed ADR made before its approval gate. It was reverted.

The decision trail with timestamps is in the `## Decisions` and `## Lessons` sections of `.mz/task/2026_11_28_govern_*/state.md`.
