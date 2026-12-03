# Native Swift offload to Linux

The offload setup uses the official Swift toolchain on an Ubuntu 24.04 `aarch64`
VM. Native Linux builds also work on hosts that lack Arm pointer authentication
(`FEAT_PAuth`, or PAC), which AFK-surf/xnulinux requires. Apple framework builds,
UI tests, simulator work, and signing use the local Mac.
[xnulinux host requirements](https://github.com/AFK-surf/xnulinux#requirements)
[Swift for Ubuntu 24.04](https://www.swift.org/install/linux/ubuntu/24_04/)

The routing policy uses Canon v0.27.1, manifest SHA-256 prefix `92ddf97e0607`.
[Release manifest](https://github.com/darce/heuristics-canon/blob/v0.27.1/meta/release-manifest.json)

- [OPS-14] **Commercial-first gate** supports using the upstream toolchain
  (*The Technological Republic* (Karp/Zamiska), ch. 13).
  [Canon row](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/planning.md#ops-14)
- [ARCH-08] **Keep the existing stack until scale forces change** supports reusing the VM
  (*Observability Engineering*, ch. 3 and *Designing Data-Intensive Applications*, ch. 10).
  [Canon row](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#arch-08)
- [ARCH-06] **Everything is a trade-off** accounts for keeping two toolchains and
  depending on VM disk headroom and SSH (*Software Architecture: The Hard Parts*, ch. 1).
  [Canon row](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#arch-06)

## Route a build or test

Call `workbay_protocol.swift_routing.classify_swift_command(argv, package_dir=...)`
from the source checkout. A `linux_offload_eligible` result uses the `remote_host`
argument or the `WORKBAY_REMOTE_GATE_HOST` environment variable, such as
`remote-linux-vm`. With neither configured, the result carries the symbolic
label `remote-linux-aarch64`. Configure an SSH host before dispatch.

The classifier checks explicit SDK, destination, and compiler target options
before reading the package. Apple destinations such as `--sdk MacOSX.sdk` and
`--triple arm64-apple-macos14` return `explicit_apple_destination`. Custom SDK
paths, SDK selectors, destination files, and foreign triples return
`explicit_destination_unverified`. A native GNU/Linux `aarch64` triple such as
`--triple aarch64-unknown-linux-gnu` continues to package classification.
[SEC-01 · Validate at every trust boundary (The Developer's Playbook for LLM Security, ch. 3)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/security.md#sec-01)
[SwiftPM build options](https://github.com/swiftlang/swift-package-manager/blob/swift-6.4.2-RELEASE/Sources/CoreCommands/Options.swift)
[Clang command-line options](https://clang.llvm.org/docs/ClangCommandLineReference.html)

`swift build --target WorkBayFleetCore` checks the selected target and all its
local dependencies. `--product` checks the targets of a declared product. Swift
Testing and XCTest unit tests can run on Linux. `swift test --filter` selects
which tests run after SwiftPM builds the package, so the classifier checks the
whole test build.
[SwiftPM test build implementation](https://github.com/swiftlang/swift-package-manager/blob/swift-6.4.2-RELEASE/Sources/Commands/SwiftTestCommand.swift#L1877-L1897)

`apple_frameworks_detected` sends Apple imports, XCTest UI, Apple-only platform
declarations, and binary targets to macOS. The import scan covers Swift, C,
C++, Objective-C, and Objective-C++ sources, plus headers and module maps.
An Objective-C source with no named framework returns `objective_c_source_detected`.
Other Clang inputs and system-library targets stay local with
`native_clang_dependency_unverified` because the source scan cannot verify their
host libraries and compiler settings.
[ARCH-13 · Architecture hoisting (Just Enough Software Architecture, ch. 2)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#arch-13)
[Clang module maps](https://clang.llvm.org/docs/Modules.html#module-map-language)

SwiftPM uses `platforms` declarations for deployment minimums. `xcodebuild`,
`xcrun`, `codesign`, and `simctl` always route to macOS. An unreadable package,
unknown target, or unsupported manifest blocks offload with its own reason.
The classifier reads literal manifests and local source, counts imports in
conditional branches, and leaves external package resolution to SwiftPM.
[SwiftPM platform declarations](https://docs.swift.org/package-manager/PackageDescription/PackageDescription.html)

Before dispatch, call `probe_remote_swift_toolchain()` with
`WORKBAY_REMOTE_GATE_HOST` set, or pass the configured SSH host explicitly.
Proceed on `available`. The 10-second default SSH probe checks Linux, `aarch64`,
`swift --version`, and 15 GiB of free space on the toolchain filesystem. Missing
host configuration returns `unreachable` before SSH. `not_installed`,
`unreachable`, and `insufficient_disk` carry remediation.
[RES-02 · Timeout on every blocking call (Release It!, ch. 5)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#res-02)
[AGT-10 · Degrade loudly (The Art of UNIX Programming, ch. 1)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#agt-10)

## Provision the VM

From the WorkBay checkout on the configured Linux VM, run as the build user with the
Ubuntu 24.04 Swift prerequisites and `curl` available. The dry run prints the
preflight JSON and install plan without changing the host. If free space is
below 15 GiB, reclaim space on the toolchain filesystem and repeat the dry run.
After it reports `ready`, install, check, and export the toolchain for the
build shell. [Swift Linux prerequisites and verification](https://www.swift.org/install/linux/tarball/)

```sh
./scripts/vm/provision_vm_swift_linux.sh --dry-run
./scripts/vm/provision_vm_swift_linux.sh
./scripts/vm/provision_vm_swift_linux.sh --check
export PATH="$HOME/.local/share/swiftly/workbay/current/usr/bin:$PATH"
```

Enter the staged Swift package in that VM shell and run the routed
`swift build` or `swift test` command there.

The script defaults to Swift 6.4.2 and checks the archive against the pinned
Swift release signer before extraction. `WORKBAY_SWIFT_VERSION` selects a
published release. Set `WORKBAY_SWIFT_SHA256` to verify against an independently
trusted archive digest. `WORKBAY_SWIFT_MIN_FREE_GB` changes the installer floor
in GiB. Installation is versioned under `$HOME/.local/share/swiftly/workbay`
and safe to rerun. The installer verifies `swift` and `swiftc` before selecting
the installed version. Cleanup is scoped to its own staging directory.
[Swift release signing keys](https://www.swift.org/keys/active/)
[ARCH-13 · Architecture hoisting (Just Enough Software Architecture, ch. 2)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#arch-13)
[RES-27 · Bound destructive automation (Site Reliability Engineering: How Google Runs Production Systems, ch. 7)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#res-27)

Keep the root and shipped payload scripts byte-identical so both paths enforce
the same preflight.
[REF-26 · Shared rendering contract (The Pragmatic Programmer, ch. 2 and Frontend Architecture for Design Systems, ch. 10)](https://github.com/darce/heuristics-canon/blob/v0.27.1/lexicons/engineering.md#ref-26)
