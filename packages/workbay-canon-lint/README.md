# WorkBay canon lint

Synchronize the WorkBay checkout with `uv sync --frozen`. Run these commands from the checkout.

```sh
uv run --frozen workbay canon check-drift --json
uv run --frozen workbay canon lint --json
```

The workspace installs the `workbay[canon]` extra. Consumer workspaces using
the extra need Python 3.12 or later and access to a WorkBay source checkout
that includes `workbay-canon-lint`.

A tracked `.workbay/canon-lint.toml` selects the adapters and Git glob paths
to check. The published `~/Development/heuristics-canon-current` link selects
the release. Set `WORKBAY_HEURISTICS_CANON_ROOT` to override the link, or pass
`--canon-root` to select a release for a single invocation. The linter records
the resolved version and manifest SHA-256 in its report. Each check binds to
the SHA-256 of its rule row, computed over the exact UTF-8 table line without
its line ending. Legacy `canon_root`, `canon_version`, and `manifest_sha256`
keys are ignored with a diagnostic on stderr.

`check-drift` checks every registered rule row, and `lint` additionally
scans tracked paths selected by the repository adapter configuration.
`bump` reads the workspace configuration when present and verifies all four
manifest indexes. It reports each check's row status as `ok` or `drift` and
exits nonzero if any row has drifted.
Use `lint --files PATH ...` to scan named workspace files, including untracked
and ignored files that match configured routes. `lint --staged` scans the
Git index, and `lint --changed` scans working copies of staged, unstaged,
and non-ignored untracked paths. The selectors are mutually exclusive.
`--quiet` suppresses stdout when a completed scan has zero findings, including
with `--json`.

Each finding carries the rule, check, adapter, release, digests and source
location. A tier S exemption has an exact repository path, check and rule
IDs, owner, rationale, and expiry date.

The Python timeout check covers direct `requests`, `httpx`, and
`urllib.request.urlopen` calls without an explicit bounded timeout. Other
checks cover broad catches that discard an error before immediately
returning an unassigned result and isolated placeholder text in finished Markdown.

`workbay canon lint-decision --decision TEXT [--rationale TEXT] [--files PATH ...]`
checks the decision and rationale for policy signals. It accepts associated
file paths as context and evaluates only the supplied text. It works without
a Git workspace or local Canon release. Policy advisories exit 0. An unmeasured
performance decision exits 5 and sets `degraded: true` in the `--json` report.
Invalid decision payloads exit 2 and emit a JSON usage error with `--json`.
Use `--quiet` to suppress output when the report has no advisories.

- [DATA-14] **No dual writes** (Designing Data-Intensive Applications, ch. 11)
  flags proposals to author the same change in two places.
- [AGT-13] **No silent ADR override** (Software Architecture: The Hard Parts, ch. 1)
  flags explicit ADR contradictions without an amendment.
- [SECD-05] **Fail-safe defaults** (Security Engineering) flags proposals
  to bypass verification or fail open.
- [RES-02] **Timeout on every blocking call** (Release It!, ch. 5) flags
  explicit unbounded waits and supports the Python timeout check.
- [AGT-10] **Degrade loudly** (The Art of UNIX Programming, ch. 1) informs
  the silent exception check and typed errors for inaccessible Canon roots.

An enabled gate requires exit `0` and a valid report. Findings from tier B
exit `1`, CLI usage errors exit `2`, verification or runtime errors exit
`3`, and unexempted tier S findings exit `5`. Successful J-only reports
exit `0`.
