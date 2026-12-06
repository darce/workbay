# Heuristics canon — consumer contract

WorkBay does not vendor or project heuristics; this is the consumer pointer and
authored pin contract. The operator's `heuristics-canon-current` link (or
`WORKBAY_HEURISTICS_CANON_ROOT`), verified against its manifest, is the reviewed pin.
The block below is the shipped fallback for hosts without that live source.
The payload file is the sole authored fallback pin source; the orchestrator
`_assets` copy is derived and kept byte-identical by an integrity test.
The canon lives in the [public repository](https://github.com/darce/heuristics-canon).

```json heuristics-canon-pin
{
  "repository": "https://github.com/darce/heuristics-canon",
  "release_tag": "v0.28.0",
  "manifest": "meta/release-manifest.json",
  "manifest_schema": "heuristics-canon/release@5",
  "release_commit": "ebf4b9d8b5e47b5aa1d3261643f88b305b7eb679",
  "manifest_sha256": "6db0ea4cccad40fe8e2868c9f14a756a2f9f8bcf679effa40b331893f9a7eeea"
}
```

## Pin and verify

Read the reviewed pin from `~/Development/heuristics-canon-current`, or from
`WORKBAY_HEURISTICS_CANON_ROOT` when configured. Verify its manifest and file
digests; lane prompts name the manifest's version, SHA-256 prefix and schema.
Prompts warn when the live release and the shipped fallback disagree. When the
default published link is absent, prompts identify the shipped fallback and
require verification before use. A configured source or existing published link
that fails validation is reported as unavailable.

For the shipped fallback, check out `release_tag`; confirm `git rev-parse <release_tag>^{commit}` equals
`release_commit`, then confirm the SHA-256 of `manifest` equals `manifest_sha256`.
Only then compare SHA-256 digests of all `lexicons/*.md` files and every file under
`reasoning/` against the manifest. A moved tag, rewritten manifest, or digest mismatch
means this is not that release; stop.

## Bump

Moving the operator's link to a verified release is the operator's bump; there is
no silent upgrade. Refresh the shipped fallback after verifying its digests.
Review all six fields together and update the tag, commit, and manifest digest in one commit.
Rule IDs keep their meaning; withdrawing an ID or card is major, adding one is minor, and editing
content at an existing path is patch. Before a major bump, compare every cited repository ID with
the new manifest's ID set and withdrawn-to-successor map; citations are schema references
([DATA-03] **Schema evolution compat** (Designing Data-Intensive Applications, ch. 4)). Report a
newer upstream release and keep the reviewed pin until the operator bumps it. Keep one authored pin source
([REF-45] **One authored token source** (Design Systems for Developers (Michael Mangialardi),
ch. 4)); the version stays pinned and retrievable ([REF-46] **Pin the dependency version**
(Continuous Delivery, ch. 2)).

## When to consult

Consult the verified release's `AGENTS.md` when the user requests a canon check
or before deciding on or approving a change that touches any of these surfaces.

- Access control, secrets, or untrusted input entering SQL, shells, paths, templates, or prompts.
- Locks, shared state, ordering, retries, or timeouts.
- Database schemas, migrations, or data deletion.
- Agent instructions, prompts, tool definitions, or skills.
- Evaluation datasets, splits, metrics, or thresholds.
- Exported names, routes, flags, or wire formats.
- Architecture proposals or ADRs.
- Claims about results, safety, security, or performance.

Apply the gate based on the surface affected, regardless of the size of the change.
Use the Quick check when the affected surface is uncertain.
[v0.28.0 standalone gate](https://github.com/darce/heuristics-canon/blob/v0.28.0/GATE.md).

## How to apply

Treat rule IDs as the canon's public API: published IDs keep their meaning until a major release
withdraws them. Rules are evidence-backed defaults; task instructions, observed facts, and
documented exemptions take precedence. Retrieve only rows triggered by the changed artifact, never
the full rule set. Tiers set force: `B` blocks, `S` is a strong default with named exemptions, and
`J` needs context; escalate context-poor `J` rows instead of skipping them. Inspect each kept row's
tier and exemptions.

1. Route the changed artifact through the canon routing table.
2. Open only the rule families listed by that route.
3. Keep only triggered rows; report untraceable sources as corpus defects,
   not as authority.
4. For a kept row listed in `PRINCIPLES.md`, inspect siblings from unrelated
   domains as mechanism checks, not as votes.
5. Open each reasoning card whose `Rule IDs` section lists a kept ID once, in
   ascending slug order, and follow its Verification section.
6. Resolve conflicts by partitioning the surface, object, or sequence; if
   that does not resolve them, record a contextual judgment. Do not average
   rules; apply both when they govern different stages.
7. Cite each kept rule beside its decision as `[ID] **Rule name** (Source as printed)`; deep-link as
   `lexicons/<file>.md#<lower-case-id>`. Label bootstrap, agent-operations, and video-pipeline-
   practice sources as `practice label`; never cite unfired rules or card slugs alone.
8. Stop when every applicable `B` and `S` row is satisfied, exempted with
   evidence, or escalated.

## Network-less sandboxes

When the gate fires and the sandbox lacks a readable release, use a dispatch
brief that supplies the fired rows and matching cards tagged with the pinned
release. If the material is unavailable, continue unless the user requires a
hard stop. Report a missing root as `Canon: not run (unavailable at <canon-path>)`
and an unreadable root as `Canon: not run (unreadable at <canon-path>)`.
If the manifest digest check fails, withhold citations from that copy and
report `Canon: not run (digest mismatch at <canon-path>)`.

Floating-release guidance is withdrawn. The operator's link, verified against its
manifest, takes precedence over this block and over older skills and notes.
