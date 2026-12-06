# WorkBay harness control

Use `/wb-harness embeddings <on|off|status>` to control semantic embeddings.
Do not use when provisioning models, repairing an install, or changing compaction.

## Core Process

1. Resolve the consumer workspace from the Git root or `.workbay-bootstrap.json`
   and run the CLI there. `workbay embeddings` owns `.workbay/embedding.env`.
2. If the action is omitted and `AskUserQuestion` is available, offer status, on,
   and off. Otherwise take the explicit positional action or ask for it.
3. Run the corresponding `workbay embeddings --status`, `--enable`, or `--disable`
   once. For status requests, return the CLI JSON. Summarize enabled/disabled,
   source, and whether semantic reinjection honors the gate.

## Recovery

Report degraded recall per the [handoff contract](../../../docs/workbay/contracts/workbay-handoff-mcp.md).
For blocked execution, follow [lifecycle recovery](../../../docs/workbay/rules/lifecycle-recovery.md).
