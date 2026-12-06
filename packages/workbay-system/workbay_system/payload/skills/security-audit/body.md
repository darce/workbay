# Security Audit

Use for a scoped security review, secrets scan, dependency audit, or threat
model of repository-owned systems. Do not use when the request is a general
branch or planning review.

- Heuristics: route **security sensitive change** via the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md#how-to-apply).

## Core Process

Map trust boundaries before testing findings. Read the package map and
[WorkBay contracts](../../../docs/workbay/contracts/). Trace agent-to-MCP
transport, workspace and SQLite access, worker process boundaries, and external
services for the target code. Record owners, inputs, trusted state, and expected
authorization. Exclude external platform internals and local operator config
unless included in the agreed scope.

1. **Secrets.** Inspect tracked config, recent sensitive file additions, test
   fixtures, and CI environment exposure. Identify confirmed credentials by
   location, type, and exposure without reproducing their value. Prioritize
   rotation and scope reduction if the credential may still be live.
2. **Dependencies.** Read manifests and lockfiles. Check advisories against
   pinned versions, whether vulnerable code is reachable, and install-time
   script and build provenance. Record supported remediation.
3. **MCP and persistence.** Trace trust decisions in the handoff and
   orchestrator API methods and owning storage and lane modules. Verify
   parameter validation, bounded input, resolved path containment, workspace
   authorization, transport binding, and safe subprocess invocation. Check
   parameterized queries, multi-step transactions, idempotent migration, and
   redacted errors.
4. **Build and release.** Verify action and artifact pins, handling of untrusted
   PR input, token/secret permissions, and ownership for sensitive paths.
5. **Applications and services.** Use the relevant OWASP categories. Inspect
   access control, crypto and secret lifecycle, input handling, resource and
   request bounds, dependency integrity, logging, and outbound requests.
6. **Adjudicate.** Trace each suspected issue to an actual security boundary
   and impact. Check existing controls, local versus deployed exposure, and
   related occurrences. In standard mode require high confidence (8/10).
   For a requested comprehensive pass, record plausible uncertainties (2/10
   or higher) as `TENTATIVE` with the missing evidence.

## Recording and closure

Use `review_findings` in `release_audit` mode. Use `SECAUD-<n>` for findings and
`__repo__` for repository-level scope without an owning task. For each finding,
include severity, source and line range, affected boundary, conditions, impact,
and a proposed fix. Batch three or more rows. Keep canon IDs for citations.

List open findings, record the `security_audit_<date>` verdict decision with
`record_event`, and link it to `review_runs` with subject path `.`, kind `other`,
and mode `release_audit`. When only the shell surface is available, use
`make handoff-review-run`. Include severity counts, remediation priorities,
coverage gaps, and actual write receipts.

## Recovery

If recording is unavailable, return the structured findings and note the
handoff dependency.
