# Confidential Tinfoil Harness

Tinfoil's chat harness is the enclave that runs conversations for [Tinfoil Chat](https://docs.tinfoil.sh/chat/overview). It builds prompts and runs tool calls and model turns. Cloud chats are sealed under the account's content key and stored through the control plane and the buckets sidecar beside the harness, with each artifact the replies draw sealed and kept apart from the chat, as versions any of the account's chats can add, so the artifact list opens no chat once it has indexed the chats stored before artifacts were kept apart; a chat kept on a device is sent with each turn and returned when the run ends. The harness never logs or persists a client's key, and it keeps no chat state once a run ends, apart from what the chat list shows of each chat (its title, counts and times), which it holds in memory for up to an hour so a listing reopens only the chats that changed, a stored chat's text and the key to its owner's search index, which it holds for up to a minute after the write until the index takes the chat, and the events of a device chat's run, which it holds for up to thirty minutes after the run ends, until the client collects them or deletes the chat, so a client that lost its stream can collect the chat the run returns.

The harness fetches remote chat images so image hosts see its network address instead of the user's. It returns bounded PNG copies and does not cache the images.

The harness decodes no image's pixels itself: a converter beside it, [cmd/image-convert](cmd/image-convert), decodes each image uploaded, sent with a turn or fetched, in a process of its own under its own memory and CPU limits. The harness reads only image headers, with Go's standard library: those of the JPEGs and PNGs the converter writes, and of a browser screenshot's JPEG.

Users can connect remote MCP servers, whose tools their stored chats' replies call. The harness signs in to them on the user's behalf and seals their tokens under the account's content key, so they never leave the enclave unsealed. It reaches these servers only at public HTTPS addresses, and asks the user before a reply calls a tool they did not allow outright.

## Development

```sh
GOWORK=off go test -race -count=1 -shuffle=on ./...
GOWORK=off go vet ./...
GOWORK=off go build ./...
```

[protocol/openapi.yaml](protocol/openapi.yaml) describes the API clients use, and the tests hold the harness to it. After a change to what runs send, record the runs in [protocol/fixtures](protocol/fixtures), which clients replay, with `RECORD_FIXTURES=1 GOWORK=off go test ./...`.

Anonymous chat works only from a deployed harness, because Tinfoil trades the `free_` key a chat app holds for the key models accept only with the harness's service secret, and validates other `free_` keys only for registered Tinfoil hosts.

## Deployment

[tinfoil-config.yml](tinfoil-config.yml) is the measured configuration. The harness reads its hosts from it and nowhere else, except the hosts of the document service, which the control plane lists and which must attest before they are used. It provides:

- `USAGE_CONTEXT_SECRET`: required secret for usage accounting
- `TINFOIL_API_KEY`: secret for the safeguards sidecar, and for embedding chats and search queries and writing chat titles, reasoning labels and compaction summaries through the inference service
- `TINFOIL_CONTROLPLANE_URL` and `CLERK_ISSUER`: required. The control plane also serves the model router's config, which the harness reads at boot and every minute for the hosts of the document service. It uses a document host only once the host attests to the document service's repository. A request goes to the host that last answered one, and to the next listed host when a host does not attest or cannot be reached, three hosts at most. The control plane serves that config only to the addresses of Tinfoil's hosts, and a harness it refuses does not boot.
- `TINFOIL_GATEWAY_URL`: required; the gateway that takes every model request, sealed to a replica of the model that the harness verifies on the model's first request
- `TINFOIL_TOOLS_ENCLAVE`: the web search enclave, used once its attestation succeeds
- `SYNC_ENCLAVE_SECRET`, `BUCKETS_URL`, `CHAT_ATTACHMENTS_BUCKET`, `SEARCH_BUCKETS_URL`, `SEARCH_INDEXES_BUCKET` and `EMBEDDING_MODEL`: required; the control plane's service secret for its storage API, the buckets sidecar that holds attachments and search indexes, and the model that embeds chats for search
- `SUMMARY_MODEL`: required; the model that writes chat titles and reasoning labels
- `LONG_SUMMARY_MODEL`: required; the model that summarizes a chat's older messages when its prompt outgrows the chat model's window
- `CONTEXT_DEV_API_KEY`: required secret for reading link previews through [context.dev](https://docs.context.dev), which needs zero data retention enabled for its organization; site favicons come from DuckDuckGo by host
- `CONNECTOR_CLIENT_ID` and `CONNECTOR_REDIRECT_URL`: the client metadata document the harness registers with users' connectors under, and the web app page users come back to after signing in to one; connectors are off without both
- `SAFEGUARDS_URL`: the [safeguards](https://github.com/tinfoilsh/confidential-safeguards) sidecar that classifies completed first-party and API-key chats

A chat model is offered when Tinfoil's model catalog lists it with a context window, and the system prompt names it as the catalog does. A turn reaches its model through the gateway, sealed to a replica the harness verifies, so the gateway reads the turn's headers and never the chat. The headers carry cache hints, which keep a chat on the replica that cached it: the size of the request, and hashes that stand for its cache scope, tools, system message and first user message, under a key derived from that scope. The scope is the secret the client sends with the turn, or for a turn without one a value under a key that the harness instance draws when it starts, so the hints of such a chat change when another instance serves it or its instance restarts. For an Auto turn the harness chooses the model as Tinfoil's model router does: the one whose published intelligence score is nearest the level the turn asks for, among those that read images when the turn carries images or files. The gateway decides which replicas serve a caller, the ones reserved for it among them: when it has no replica of that model for the caller, the turn goes to the next nearest one, three models at most, and is then answered as the nearest model being unavailable.

`GET /metrics` exports aggregate HTTP rates and latency, active and queued turns, retained replies, completed/canceled/failed run durations, and Go runtime metrics. The measured shim requires an admin key with `metrics.read`; metrics contain no chat text, caller identifiers, keys, URLs, or model/tool arguments.

## Reporting Vulnerabilities

Please report security vulnerabilities by either:

- Emailing [security@tinfoil.sh](mailto:security@tinfoil.sh)
- Opening an issue on GitHub on this repository

We aim to respond to (legitimate) security reports within 24 hours.
