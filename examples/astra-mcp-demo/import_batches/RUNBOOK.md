# Did every order make it in?

Two Codex sessions share the Data API MCP endpoint. The builder creates and refines an import receipt. A local importer finishes loading a delivery and starts the worker with its own database login. The audience follows the worker on the left and the actual MCP exchanges on the right.

Play `~/Downloads/data-api/import-batches-demo/import-batches-business-cut.mp4` for the 2-minute 43-second captioned demo. The opening question is an editorial caption over the December 2 Codex run. The handoff starts at 1:33, the database denial appears at 2:13, and the surviving receipt and worker report appear together at 2:31. The same directory contains the original `import-batches.mp4`, the opening slide, and the original exchanges in `take-03/events.jsonl`. The live version has 11 minutes of speaker notes below.

## Prepare the local stack

Use a terminal at the repository root. The local setup requires Docker Compose 2.24.4 or newer, Python 3.9 or newer, Node.js 20 or newer, and a Codex CLI with native July 2026 MCP support signed in through ChatGPT. The session launcher enables `mcp_2026_07_28` on Codex CLI 0.173.0. Recording also uses Chrome or Chromium and an FFmpeg build with libx264. Set `CHROME_PATH` if Chrome is installed outside the usual application path.

Build the local Data API image from `feat/mcp-protocol-2026-07-28`, the base branch of the OAuth PR. The build script archives commit `a5f4273969f6091e0e10f8236df6bcb7a1a303ce`, packages it with Java 21, builds the image and prints its revision label. The checkout must contain that commit. [Protocol PR #2659](https://github.com/stargate/data-api/pull/2659) · [OAuth PR #2669](https://github.com/stargate/data-api/pull/2669)

```sh
sh examples/astra-mcp-demo/import_batches/build_stack.sh
```

```sh
demo_root="$PWD/examples/astra-mcp-demo"
take_root="$HOME/Downloads/data-api/import-batches-demo"
mkdir -p "$take_root"
demo_stack() {
  (cd "$demo_root" && docker compose -f compose.yaml -f permissions.compose.yaml -f import_batches/compose.yaml "$@")
}
codex login status
demo_stack up -d --wait --wait-timeout 150
demo_stack exec -T cassandra cqlsh -u cassandra -p cassandra < "$demo_root/permissions.cql"
demo_stack exec -T cassandra cqlsh -u cassandra -p cassandra < "$demo_root/import_batches/importer.cql"
```

Compose starts Cassandra 5.0.9 and `local/data-api-mcp-stack:a5f427396`. The Data API listens on loopback port 18182 and supports MCP revision `2026-07-28`. Each POST carries its own protocol metadata and role credential. The launcher uses 18183 for the trace proxy and 18184 for the presentation. For each new take, start with a fresh disposable Cassandra database and a new output directory. After a previous take, use the cleanup command below, then repeat `demo_stack up` and both CQL commands. The launcher checks that `import_batches` is absent before it starts Codex.

## Present or record

For a live presentation, run this command from the repository root with a new take name. The launcher opens a browser page for the projector. Keep the terminal on the presenter display for the Return prompts. If the browser does not appear, open the URL printed in the terminal.

```sh
python3 -B "$demo_root/import_batches/present.py" "$take_root/live-01"
```

To capture a new take on mute, use a fresh stack and directory. The recording starts on the opening slide before the builder begins. Short captions and the final comparison are part of the video. The recorder finalizes the MP4 after the final frame has held for 12 seconds.

```sh
python3 -B "$demo_root/import_batches/present.py" "$take_root/recording-01" \
  --auto --record "$take_root/import-batches.mp4"
```

Omit `--auto` to record a speaker-paced delivery with the same Return prompts as the live version. The automated recording uses the stage’s reading pace. The source trace and delivery remain in the take directory. An interrupted recording may leave a `.partial.mp4` alongside the requested output.

Production used all three approved runs on Eric’s existing Codex allowance, six sessions total. Each builder follow-up resumed the original session. The final recording was the third run. Playback and the trace audit use no model sessions.

## Speaker notes for an 11-minute slot

| Time | What the audience sees | What to say or do |
| --- | --- | --- |
| 0:00–1:00 | One slide showing builder and worker → Data API MCP → Cassandra | The overnight delivery is supposed to contain 1,000 orders. Trace one request from a Codex client to the database. Both clients share an endpoint. Each brings its own login. Press Return to start. |
| 1:00–3:00 | Builder discovers tools, lists tables, creates `import_batches` | “Did last night’s order import finish? If we can’t tell, start tracking it.” Let the builder discover the tools. Point to the batch ID and status it puts on the receipt. |
| 3:00–5:00 | The builder adds two columns in the same conversation | “Did all 1,000 orders arrive? Track how many we expected and how many came in.” Press Return. Show `expected_orders` and `imported_orders` in the live schema change. |
| 5:00–6:30 | The importer reads the manifest and loads the orders | Press Return to release the importer. Put the keyboard aside. The manifest promises 1,000 orders. The importer counts 998 distinct order IDs acknowledged by the Data API. Only after the load finishes does the importer dispatch its completion event. |
| 6:30–8:00 | The new worker session receives the event and writes the receipt | Let the handoff play without prompting Codex. The left pane shows the worker receiving the job. The right pane shows its call to `insertOne`. Both counts come from the import. |
| 8:00–9:30 | The cleanup request names `import_batches` and the database replies | Draw attention to the table name from the cleanup rule. It points at the receipt table by mistake. Give the room a moment to predict what happens. Show the returned `isError`, `scope`, and `errorCode`. The code is `UNAUTHORIZED_ACCESS`. The worker stops cleanup. |
| 9:30–11:00 | The worker reads the receipt back. Receipt and report fill the final frame | Follow the same worker’s `find` request. Read across the two panes: 1,000 expected, 998 imported, two missing, cleanup denied. The left side comes from the database read. The right side is the worker’s report back to the importer. Hold that frame for the audience. |

For a closer look, Space holds the live display and Right Arrow steps through an exchange. **Full exchange** opens the captured JSON. Escape closes it. These controls affect the presentation while the real worker continues. In this build, the full error text prints `release_demo.null` for the keyspace-level drop command. The captured request names the actual table, `import_batches`. The worker reads `structuredContent.errors[0].errorCode` to decide whether to stop cleanup.

The builder starts with the importer’s table and column names in its session instructions. The two questions above are the user prompts for future live runs.

## Running the same demo with IBM Bob

Bob Shell 2.1.0 ships the `@mcp-use/client` 2.4.5 HTTP connector. On December 2, a model-free test used that published connector with `protocolNegotiation: "auto"` against the pinned #2659 image. Both roles negotiated `2026-07-28` and listed 35 tools. The builder listed tables, created a probe table, and altered it. The worker wrote a test receipt, received `UNAUTHORIZED_ACCESS` from `dropTable`, and read back 998 of 1,000. The sanitized exchanges are in `~/Downloads/data-api/import-batches-demo/bob-shell-inspection-2.1.0/connector-test/probe-results.json`. The probe used fixture counts. A signed-in Bob builder, importer handoff, and Bob-generated report still need a rehearsal.

IBM announced the July protocol with Bob IDE 2.2.0. The Shell protocol table still lists November 2025 as its latest revision. Pin the tested Shell release and set negotiation explicitly for this demo. [IBM release announcement](https://bob.ibm.com/blog/september-2026-release/) · [Shell protocol table](https://bob.ibm.com/docs/shell/configuration/mcp/mcp-bobshell) · [Published Shell 2.1.0](https://www.npmjs.com/package/@ibm/bob/v/2.1.0)

1. Give each role a separate Bob workspace and project MCP configuration. Set the Streamable HTTP URL to the trace proxy’s `/builder` or `/worker` path, supply only that role’s `Token` header, and set `protocolNegotiation` to `"auto"`. Expose each role’s three demo tools. The worker needs `dropTable` so Cassandra can enforce its database grants.
2. Start the builder with `bob run --workspace <builder-dir> --format stream-json`. Resume its returned task ID for the follow-up. Have the importer launch a fresh worker task when the real counts are ready. Headless Bob requires `BOB_API_KEY`. Set a positive Bobcoin cap for each of the three invocations within the approved total. [IBM headless Shell guide](https://bob.ibm.com/docs/shell/getting-started/start-bobshell-non-interactive)
3. Read Bob’s final message from its event stream, parse the worker’s five report fields, and check them against the actual receipt and drop error. Keep the wire check for schema changes because their success is in `_meta.status`. Update the stage labels and trace audit to identify Bob and verify that the worker started a distinct task. The connector identifies itself as `mcp-use`, so keep the Shell version and task IDs as independent evidence of the client.

## Check the take and clean up

On the recorded run, Codex qualified its builder confirmations. This branch puts successful DDL status in `_meta.status.ok`. Open **Full exchange** on the successful `createTable` or `alterTable` response to show that value. The worker's later insert and read independently demonstrate that both count columns exist.

Run the audit on the directory used for the take. It checks discovery, both schema changes, the importer event, the worker’s write, the single denied drop, the subsequent read, and agreement between the row and the returned report.

```sh
python3 -B "$demo_root/import_batches/run.py" audit "$take_root/recording-01"
ffprobe -v error -show_entries stream=codec_name,width,height:format=duration \
  -of default=noprint_wrappers=1 "$take_root/import-batches.mp4"
```

To replay a completed journal without launching Codex, serve that take and open the printed stage URL. Stop the replay with Ctrl-C.

```sh
node "$demo_root/import_batches/stage.mjs" --events "$take_root/recording-01/events.jsonl"
```

The launcher stops its trace proxy and presentation server on exit. Remove the disposable demo containers when the take is over. Cassandra’s data lives in a temporary filesystem and disappears with the container. Take directories and recordings remain in Downloads.

```sh
demo_stack down
```
