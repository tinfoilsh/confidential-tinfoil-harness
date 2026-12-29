# Layout

Package `main` starts `internal/server`, which holds the routes, wiring, and integration tests; each layer under `internal/` depends only on the ones above it. `api` is what every route shares; `convert` runs `cmd/image-convert`, the program that decodes the pixels of every image the harness takes, in a process of its own; `auth` is who a request is from; `domain` is what a chat is made of; `inference` is the models the harness serves and how it reaches them; `summarize` writes the summaries the harness uses, each a task, on the harness's account or its caller's; `jobs` runs one background job per caller at a time and keeps its last report for a while; `seal` is the sealed row format and its keys; `controlplane` and `buckets` are the clients of the control plane's storage API and of the buckets sidecar; `bunker` reaches a chat account's Bunker, the machine where its stored chats' replies keep working files and run commands, and holds the rules for the Bunker keys and the paths within it (`bunker/bunkerstub` is its in-memory stand-in for tests); `searchindex` is the search index format; `store` seals, stores and reads what a caller keeps through them; `search` keeps each caller's encrypted chat index in step with their stored chats and answers queries from it; `attach` is what a chat carries besides text; `connectors` reaches the MCP servers users connect and signs in to them; `importer` reads other assistants' exports; `archives` moves chats in and out whole; `engine` carries out turns and holds the live runs. A change goes in the lowest layer that has what it needs, and nothing reaches back up.

# Harness-Owned Configuration

Anything shared across chat clients that can be configured by the harness belongs in the harness rather than hardcoded in web, iOS, or Android clients: internal behavior such as the system prompt stays embedded in the measured image, while client-facing configuration — models, voices, presets, the connector catalog, limits, defaults, and feature flags — is served over the harness API. Keep a single source of truth here so all clients stay in sync without client releases.

# Error Handling

Do not add fallbacks. When required data is unavailable, return a clear error with the appropriate action. Never silently substitute stale data or hardcoded defaults.

Enforce shared rules in the harness and make repeatable writes idempotent in durable storage. A client flag, process lock, or prior read cannot guarantee uniqueness. Test concurrent requests from independent clients and retries after a lost response.

# Protocol

`protocol/openapi.yaml` is the contract with every client. A change to what a route accepts or returns, or to a run's events or error codes, changes it in the same commit, following the rules in its description. The tests check every request, response and event against it, so the harness cannot send a member it does not name.

`protocol/fixtures` holds recorded runs that clients replay through their reducers. A change to what a run sends records them again in the same commit: `RECORD_FIXTURES=1 GOWORK=off go test ./...`.

# Testing

A test earns its place by failing on a plausible wrong implementation that no other test catches. Before adding or keeping one, name that bug. If the test still passes when the production code is replaced with a no-op or the obvious wrong branch, delete it.

Run what CI runs: `GOWORK=off go test -race -count=1 -shuffle=on ./...`, plus `gofmt -l .` and `go vet ./...`. Timing-sensitive tests should also pass with `-cpu=1`.

Prefer an end-to-end test through `postRoute`/`eventsIn` or the handler over a unit test of a helper the same route already exercises. Several rows in the coercion, quirk and widget tables were deleted because a chat test failed on exactly the same mutation.

## Shared fixtures

Use these instead of building new fakes:

- `testChatHarness`: a harness wired to a fake model server, a stub of the Tinfoil API whose storage routes go to `cpstub`, a `bucketstub`, and `memoryRows`.
- `useBunker`, `testBunkerKeys`, `bunkerKeysOf` and `bunkerTurn`: a harness that offers Bunkers through `bunkerstub` (its `Stub` keeps each chat's files, answers commands as its `Answer` scripts them, records `Calls`, and can be `Set` to `Starting` or `Unavailable` or `Lapse` an account's lease; `useControlplaneBunker` uses the real client over `cpstub` instead, for the routes that reach no further); client keys for refusal tests; and a new chat's first turn with `bunker: true`. Use `seedBunker` before placing files in an existing workspace.
- `memoryRows`: the in-memory row store. Like `store.Rows`, it refuses to load or push a row with a key other than the one that sealed it (409 `KEY_MISMATCH`), and deletes without checking the key. Rows a test seeds directly count as sealed with the harness's test key. Its `cp` and `bk` are the control plane and buckets stubs the harness stores attachments through.
- `storedThread`, `seedAttachment` and `attachmentBytes`: stored chats, and attachments held as the harness stores them (bytes in `bucketstub`, index in `cpstub`).
- `cloudImportHarness` and `importEnded`: a harness whose test key is the registered one, as a cloud import requires, and an import job waited for and read back as its client polls it.
- `archiveRoute`, `importOf` and the archives in `internal/server/testdata`: multipart archive requests, an import's NDJSON lines, backups and exports written by the web app's own code (`web-*`, `tinfoil-export.zip`), and small exports in ChatGPT's and Claude's formats (`chatgpt-export.zip`, `claude-export.zip`, `claude-projects.json`).
- `routerHarness`, `serveWebsearch`, `toolTurns`, `screenedBy`: the model router, the websearch enclave, a scripted tool turn, and the safeguards sidecar.
- `serveConnector`, `connectorHarness`, `connect`, `awaitApproval`, `changeConnector`, `expireToken`: a remote MCP server and its authorization server at public names, a harness that reaches them, a connector added and signed in to, a call waiting for the user's approval, and a connector changed as stored or left with an expired token.
- `workspaceRoute`, `inWorkspace` and `keptAtControlplane`, with `cpstub`'s `Seat` and `Workspace`: requests in an organization workspace with its chat token, rows kept at the control plane stub as the harness stores them, and the seats and workspace accounts the stub serves them from.
- `converttest.Main`, called from a package's `TestMain`: builds the image converter, so tests convert images as the harness does; `converttest.Fake` stands a script in for it, and `converttest.ExtentsBomb` is a small HEIC that drives the decoder to exhaust memory. In the server tests, `photoAsSeen` reads back the images made from `testdata/rotated-photo.heic`.

## Patterns that were removed

- Asserting what a fake copied or returned instead of what the harness built from it (fork and share tests once re-read a fake storage service's copy).
- Assertions inside a loop over a result that can be empty, and status-only checks (`w.Code == 200`, `err == nil` and nothing else).
- Table rows that take the same branch as another row, and rows whose input already satisfies the expected output (sorted keys, values already of the right type).
- Unit tests of a check whose caller is never tested, such as screening conditions without a turn that proves a failed chat is not screened.

## Things that only fail in CI

- Waiting on a fake's flush instead of on the harness: a cancel test that waited for the fake model to write its chunk failed every run with `-cpu=1`. Wait for the run log to contain the frame you need.
- A recorded run in `protocol/fixtures` whose frames can come in more than one order: the harness runs tool calls concurrently, so a run with two of them is not recorded. Check a new fixture with `-count=20 -cpu=1,4`.
