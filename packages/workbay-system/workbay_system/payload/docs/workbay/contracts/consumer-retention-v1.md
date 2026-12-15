# Consumer retention v1 (R0)

The canonical Python module is `workbay_protocol.resource_lifecycle`; the generated
Draft 2020-12 artifact is `packages/workbay-protocol/schemas/resource-lifecycle-v1.json`.
The adjacent JSON manifest freezes hashes, importable interfaces, ownership and
synthetic fixtures. R1–R4 read the frozen module, schema and manifest; they must not
edit those files. This is executable contract validation, not runtime activation.

Use `ResourceLifecycleContract.model_validate(packet).root` to parse a tagged
packet. Non-Python consumers validate against the generated schema, then use a
qualified admission implementation: schema validation cannot compare identities,
plan hashes, evidence or clocks across packets. Python admission is:

```python
from datetime import datetime
from workbay_protocol.resource_lifecycle import (
    ApplyRequest, ExecutionObservation, ExecutionRequest, Owner,
    admit_execution, admit_retention,
)

# fixture_examples are in consumer-retention-v1.json; all evidence is synthetic.
execution = manifest["fixture_examples"]["execution_gate_sol_high_standard"]
now = datetime.fromisoformat(manifest["fixture_clock"])
execution_result = admit_execution(
    ExecutionRequest.model_validate(execution["requested"]),
    ExecutionObservation.model_validate(execution["observed"]), now=now,
)
request = ApplyRequest.model_validate(
    manifest["fixture_examples"]["external_nonlane_retention"]["request"]
)
retention_result = admit_retention(request, owner=Owner(
    repository="repo:github.com/darce/workbay"), now=now)
assert execution_result.kind == retention_result.kind == "allow"
assert execution_result.effects_authorized is False
```

`allow` is pure eligibility on supplied evidence. Every R0 result explicitly
carries `effects_authorized: false`. Neither function launches jobs, probes a host,
retries a provider, writes events, reads a database, nor deletes a resource.
`held.holds` gives stable `code` plus specific `subject`. A verified proof requires
immutable digest-bearing references and an inclusive, timezone-aware observation
window covering the supplied `now`. Missing, denied, unknown, contradictory,
future or stale proof holds. Callers must qualify the original evidence; setting
`state=verified` does not create it. Pass the actual clock in production, never
the fixture clock. JSON Schema cannot enforce cross-packet admission.

An owner is a `repo:` repository namespace, not a bare path or numeric action ID.
An identity may name an external directory or a nonlane artifact. Registration
binds resource kind/identity, Git HEAD **and tree** or Docker digest, operation,
policy version and evidence. `canonical_digest` hashes sorted compact UTF-8 JSON
with ASCII escaping, including explicit defaults/nulls; array order is binding.
Persist the original packet and digest. Changing registration, source, operation,
policy, dependencies or custody requires a new plan and fresh probe. Apply is
dry-run by default. `completion` means an operation-specific durable release or
withdrawal receipt; terminal execution or age cannot substitute. Withdrawal may
preserve unfinished logical work without claiming merge.

R1 supplies complete consumer -> provider dependency observations, reachable
consumer clearances, SCC verdicts and custody. A required/unknown incoming edge
holds its provider. A single-resource plan cannot reclaim a multi-member SCC;
R1 must break the cycle with independently proved releases or hold it whole.
No order is guessed here. Custody binds resource/source, archive hash, full bytes,
types, links, ignored scope and Git refs/reflogs plus restored fsck when applicable.
Unsupported FIFO/link/unborn-Git fidelity remains a denied/unknown proof. R0 checks
these bindings; it does not inventory links, restore archives or run fsck.

R2 supplies allowlisted privileged/Docker facts. A failed privileged inventory is
unknown, never an empty census. Running containers, stopped containers, child
images, rollback and DB-volume references each require separate clearance.
DB/recovery volumes also need explicit permission. There is no global-prune
operation. All fixtures are invented; retained providers are never fixtures.

Execution admission compares requested and observed user, absolute agent binary,
workspace accessibility, Git HEAD/tree, resource owner, backend/provider,
`opaque:` nonsecret account/profile references, effort and service tier.
Catalogue support and independently observed served execution are separate proof
obligations. A tracked model pin does not prove service. The spooled/no-live-row
case holds `handoff_available`; wrong imported runtime holds `runtime_verified`.
The ubuntu/gate mismatch, missing PATH binary, inaccessible gate workspace and
Terra `model_not_found` remain named holds. No third retry or substitution occurs.
`standard` is the semantic tier; an observed raw `default` value needs a qualified
producer normalization, not an assumption inside admission.

WorkBay task/lane/pass/job and optional Orca Run/Task/Dispatch occupy distinct
fields. Missing IDs remain null. ID presence proves no correlation; only an
independently evidenced `verified_join` may support a join. Orca is replaceable
and never WorkBay's task authority. No external job becomes an Orca dispatch,
`running`, `worker_done` or exit status through this contract.

R3/R5 must persist authoritative lifecycle and event atomically, using a single
transaction/outbox authority. `LifecycleEvent` includes owner/resource/operation,
source/evidence lineage, hold/outcome, observation windows, measured vs estimated
bytes, independent lifecycle facts and true correlation. `event_identity` derives
a stable resource/operation/phase key; replay must retain its first payload even
if redelivery differs. Validation alone does not implement replay or transaction
safety. History and authority must survive checkout retirement. R3 owns the
writer/replay/viewer repair; R5 owns actual task/lane transaction integration.

While connected, a uniquely tagged synthetic event targets visibility within
30 seconds of durable commit. An **active** stream targets visible staleness
within 30 seconds after missing its registered cadence/deadline plus grace.
Cadence/deadline and grace are registration data (original collector: 60 seconds).
Connection health, active-stream freshness and historical event age are separate.
Idle/dormant/completed age is not failure. R3 must test these behaviors; R0 encodes
expectations only. No collector restart or Nov 5 deadline/inference change occurs.

Exact-source anchors at the base: `lane_event_log.append_lane_event:183` returns
`(event_id, inserted)` on an existing connection and preserves the original
payload on replay; `read_lane_events:225` returns dictionaries;
`ack_lane_events:248` returns the advanced cursor. Its required lane IDs cannot
be faked for nonlane artifacts. `remote_sandbox_reap.plan_remote_sandboxes:346`
and `reap_remote_sandboxes:377` (corrected from source700's older 328/359), and
`lane_census.census_lanes:1191`, remain sandbox APIs with their existing guards.
R0 does not edit these producers or shared facades. Connected graph/MCP tools
were unavailable; these anchors were checked in exact source.

Canon v0.26.2, manifest SHA256
`46636aa71f2e2e0c413b6ccff1cae4959543026c6ee7e4abde2bc7f30645a260`:
all 53 listed digests verified in the supplied read-only release. Applied rules:

- SECD-05 **Fail-safe defaults**, `lexicons/security.md:268`, *Security Engineering*:
  unknown or denied evidence holds admission.
- DATA-14 **No dual writes**, `lexicons/engineering.md:232`, *Designing
  Data-Intensive Applications*, ch. 11; DOM-06 **Outbox or it didn't happen**,
  `lexicons/engineering.md:684`, *Learning Domain-Driven Design*, ch. 9:
  one atomic lifecycle/event authority, with runtime implementation owed by R3/R5.
- OBS-02 **One wide event per unit of work**, `lexicons/engineering.md:608`,
  *Observability Engineering*, ch. 5; OBS-08 **Silence is not success**,
  `lexicons/engineering.md:614`, *Observability Engineering*, ch. 18:
  structured lineage and explicit synthetic-event/freshness targets.
- GRPH-02 **A cycle is one indivisible unit**, `lexicons/graph-theory.md:76`,
  *Graph Theory with Applications*, ch. 10; GRPH-03 **Answer by reachability,
  not intuition**, `lexicons/graph-theory.md:77`, *The Algorithm Design Manual*,
  ch. 18: consumer/provider and SCC clearance interfaces, with R1 traversal owed.
- GRPH-14 **Record provenance as a walkable lineage graph**,
  `lexicons/graph-theory.md:117`, *Building Knowledge Graphs*, ch. 8 +
  *Mental Models*, ch. 8: digest-bearing evidence and source lineage.
- TEAM-08 **Treat the platform as a product**, `lexicons/planning.md:167`,
  *Team Topologies*: importable interfaces and exercised self-service examples.

Routing, matching CARD-02/CARD-07, requested CARD-01/CARD-05, principles 1/6/7/9/12/16/18,
and source registry were consulted. GRPH-09's scheduling mechanism is not
implemented in R0. Original distilled corpus is unavailable; bibliography and
verified published rows are not original-book corroboration. The remote GitHub
release lookup failed; the verified pinned local release remains the rule source.
