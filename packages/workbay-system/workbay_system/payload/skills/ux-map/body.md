# UX Map

Use `/wb-ux-map` to map screens, states and flows before planning UI work.
Do not use when editing production UI, drawing freeform layouts, or diagramming
service calls.

- Heuristics: route as **ui or frontend change** and critique as **usability evaluation or metric** via the [heuristics canon pointer](../../../docs/workbay/rules/heuristics-canon.md#how-to-apply).

## Core Process

1. Find the authored `*.uxmap.json` in the consumer workspace. Pass its actual
   `--workspace-root` and `--maps-dir` (default `docs/ux-maps`). Use
   `workbench-operator-loop.uxmap.json` for fixture verification. For dogfood,
   copy to `$CONSUMER_ROOT` and leave its commit to the operator.
2. Map jobs, screens/overlays/exits, zones, states, actions, and flows. Set
   `code_ref` relative to the consumer root. Preserve Workbench's exclusion
   of a confirm tab. `map_ref` identifies the map.
3. Use `ux-map render|critique|project --path …` or the Design Canvas map tools.
   Render Markdown with ASCII and Mermaid for planning. `--out-dir` writes the
   Markdown bundle.
4. Address high and medium critique findings before UI slices. Use
   `ux-map critique --task-ref … --emit-handoff` or `critique_ux_map` for
   `review_findings` receipts on the owning task. The CLI needs the consumer
   root for handoff and exits 1 on an emit failure. Use `record_event` for
   decisions beyond critique findings.
5. Optionally project `--flow-id` via `project_ux_flow` into a FREEFORM canvas.
   Projection is one way from the map. Use `export_canvas` for Mermaid.
6. For repos with design assets, configure `docs/design/design-sources.json`
   per the Design Canvas package `docs/ux-map.md` guide.
   Use `workbay canvas --workspace-root <consumer-root>` for Map review and
   Library inspection, or `ux-map bundle list|get|status|refresh` and
   `ux-map inventory collect|check` headlessly. Refresh and inventory collection
   require the Node collector. Use the read-only Library for inspection.
   Keep the text-map workflow for repos without design assets.

## Recovery

Fix validation errors at the map or consumer config. Confirm a failed
`config_invalid` file is readable under the selected workspace. Use the CLI
when the MCP server is unavailable. If no consumer is present, verify the
fixture and report the dogfood gap.
