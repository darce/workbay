# workbay-canon-lint

Condensed public changelog — internal references removed, one headline
per change. Auto-generated from the project's release notes.

## [0.1.19] — 2026-12-30

### Changed
- Synchronized the package version with the WorkBay `v0.2.11` public release tag.

## [0.1.18] — 2026-12-25

### Changed
- Synchronized `workbay-protocol>=0.3.46` dependency floor for WorkBay `v0.2.10`.

## [0.1.17] — 2026-12-15

### Changed
- Synchronized `workbay-protocol>=0.3.45` dependency floor for WorkBay `v0.2.9`.

## [0.1.16] — 2026-12-11

### Changed
- Aligned `workbay-protocol>=0.3.44` dependency floor and canonical path-scope vocabulary for WorkBay v0.2.8.

## [0.1.15] — 2026-12-10

### Changed
- Raised internal dependency floor (`workbay-protocol>=0.3.43`) for WorkBay v0.2.7.

## [0.1.14] — 2026-12-10

### Changed
- Added Canon rule usage telemetry helpers (`telemetry.py`) and updated query support (`query.py`) for WorkBay v0.2.6.
- Updated `workbay-protocol` (>=0.3.42) dependency floor.

## [0.1.13] — 2026-12-07

### Changed
- Raised the minimum workbay-protocol dependency to 0.3.41 for WorkBay v0.2.5 stack alignment.

## [0.1.12] - 2026-12-05

### Added
- Add digest-verified `workbay canon route`, `workbay canon search`, and `workbay canon retrieve` commands.

### Changed
- Report truncation and unknown route notices on stderr in text mode.
- Raise the `workbay-protocol` floor to `0.3.40`.

## [0.1.11] - 2026-12-04

### Changed
- Synchronize the package version and protocol dependency floor with the WorkBay `v0.2.3` stack.

## [0.1.10] — 2026-12-03

### Fixed
- Add `adapters/__init__.py` to qualify adapters as a regular package.

## [0.1.9] — 2026-12-03

### Changed
- Raise the minimum `workbay-protocol` version to `0.3.37` and exclude Git ignore files from the source distribution.

## [0.1.8] — 2026-12-02

### Changed
- Align Canon `v0.27.1` lint telemetry compatibility with `mcp-workbay-handoff` `handoff_canon_lint_runs` rollup and bump `workbay-protocol>=0.3.36` floor for WorkBay `v0.2.0`.

## [0.1.7] — 2026-12-01

### Changed
- Add 5 Tier-0 adapters and 9 Canon `v0.27.1` static lint checks with full adapter/checkout guards.

## [0.1.6] — 2026-11-30

### Changed
- Add `canon sync-vm` CLI integration and bump dependency pin to `workbay-protocol>=0.3.34`.

## [0.1.5] — 2026-11-30

### Changed
- Synchronized family version bump for `v0.1.110`.

## [0.1.4] — 2026-11-30

### Changed
- Refresh `workbay-protocol` dependency floor (`>=0.3.32`) for WorkBay v0.1.109.

## [0.1.3] — 2026-11-30

### Changed
- Refresh `workbay-protocol` dependency floor (`>=0.3.31`) for WorkBay v0.1.108.

## [0.1.2] — 2026-11-30

### Changed
- Resolve the active canon release exclusively through `workbay_protocol.canon_pin.resolve_canon_pin` and remove hardcoded canon version/digest fallbacks.
- Record canon lint run telemetry.

## [0.1.1] - 2026-11-27

### Added
- Add `workbay canon bump` and advance the WorkBay canon pin to v0.27.1.
- Support file, staged, and changed scans, decision advisories, and reversal metrics.

### Fixed
- Preserve typed errors and evidence and tighten timeout checks, silent-error detection, and reversal-link validation.

## [0.1.0] - 2026-11-27

- Add deterministic Canon checks, provenance reports and manifest drift validation through the WorkBay CLI.
