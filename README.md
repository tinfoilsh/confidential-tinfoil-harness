# Confidential Tinfoil Harness

Tinfoil's chat harness is the enclave that runs conversations for [Tinfoil Chat](https://docs.tinfoil.sh/chat/overview). It builds prompts and runs tool calls and model turns. Cloud chats are sealed under the account's content key and stored through the control plane and the buckets sidecar beside the harness, with each artifact the replies draw sealed and kept apart from the chat, as versions any of the account's chats can add, so the artifact list opens no chat once it has indexed the chats stored before artifacts were kept apart; a chat kept on a device is sent with each turn and returned when the run ends. The harness never logs or persists a client's key, and it keeps no chat state once a run ends, apart from what the chat list shows of each chat (its title, counts and times), which it holds in memory for up to an hour so a listing reopens only the chats that changed, a stored chat's text and the key to its owner's search index, which it holds for up to a minute after the write until the index takes the chat, and the events of a device chat's run, which it holds for up to thirty minutes after the run ends, until the client collects them or deletes the chat, so a client that lost its stream can collect the chat the run returns. A spoken conversation is carried by the [voice harness](https://github.com/tinfoilsh/voice-harness) beside this one: the harness relays its connection without reading it, trades the session's ticket for the caller's inference credential when the voice harness asks, writes each reply as a turn of one device chat, and holds what the conversation started from (the chat, the profile, the preset and the options its client sent) in memory until the voice harness has left the session for ten minutes, for a minute when it never takes it up, or until its client has left it for fifteen seconds.

The harness fetches remote chat images so image hosts see its network address instead of the user's. It returns bounded PNG copies, or re-encoded GIFs that keep their animation for clients that ask, and does not cache the images.

The harness decodes no image's pixels itself: a converter beside it, [cmd/image-convert](cmd/image-convert), decodes each image uploaded, sent with a turn or fetched, in a confined process of its own under its own memory and CPU limits. The harness reads only image headers, with Go's standard library: those of the JPEGs, PNGs and GIFs the converter writes, and of a browser screenshot's JPEG.

Behind the enclave's TLS and EHBP shim, an unprivileged front coordinator authenticates request headers and proxies each caller scope's HTTP streams to a dedicated Landlock- and seccomp-confined worker process without parsing chat payloads, indexing text, or retaining content keys; archive imports and exports run in single-use confined processes with isolated scratch directories. When `HARNESS_WORKER_IDS=unique` is set on a container started as root with `KILL`, `SETGID` and `SETUID`, a privilege-separated spawner gives every worker, archive job and converter process a unique kernel user and group ID and drops the front coordinator to an unprivileged identity.

Users can connect remote MCP servers, whose tools their stored chats' replies call. The harness signs in to them on the user's behalf and seals their tokens under the account's content key, so they never leave the enclave unsealed. It reaches these servers only at public HTTPS addresses, and asks the user before a reply calls a tool they did not allow outright.

## Development

```sh
GOWORK=off go test -race -count=1 -shuffle=on ./...
GOWORK=off go vet ./...
GOWORK=off go build ./...
```

`TINFOIL_API_KEY=... GOWORK=off go run ./cmd/localstack` runs the harness on this machine with stand-ins for Clerk, the control plane and the buckets, for the [web app](https://github.com/tinfoilsh/tinfoil-webapp)'s `npm run dev:local`. Load the app once it logs `listening`. With rootless `podman` installed, Bunkers run the real sandbox image in a container on port 30022, without attestation, a persistent disk or the Nix toolchain; a chat uses one once cloud sync is on. Model turns and web search use the real enclaves and are billed to your key; stored data is in memory. `nix develop` provides the toolchain.

[protocol/openapi.yaml](protocol/openapi.yaml) describes the API clients use, and the tests hold the harness to it. After a change to what runs send, record the runs in [protocol/fixtures](protocol/fixtures), which clients replay, with `RECORD_FIXTURES=1 GOWORK=off go test ./...`.

Outside `cmd/localstack`, anonymous chat works only from a deployed harness, because Tinfoil trades the `free_` key a chat app holds for the key models accept only with the harness's service secret, and validates other `free_` keys only for registered Tinfoil hosts.

## Deployment

[tinfoil-config.yml](tinfoil-config.yml) is the measured configuration and the only place the harness reads its hosts from, but for a Bunker's: that host comes from the control plane, and the harness trusts it only once the Bunker's attestation is verified. It provides:

- `USAGE_CONTEXT_SECRET`: required secret for usage accounting
- `TINFOIL_API_KEY`: secret for the safeguards sidecar, and for embedding chats and search queries and writing chat titles, reasoning labels and compaction summaries through the inference service
- `TINFOIL_CONTROLPLANE_URL` and `CLERK_ISSUER`: required
- `TINFOIL_ROUTER_ENCLAVE`: required, must attest at boot, and serves every chat model turn
- `TINFOIL_TOOLS_ENCLAVE`: the web search enclave, used once its attestation succeeds
- `SYNC_ENCLAVE_SECRET`, `BUCKETS_URL`, `CHAT_ATTACHMENTS_BUCKET`, `SEARCH_BUCKETS_URL`, `SEARCH_INDEXES_BUCKET` and `EMBEDDING_MODEL`: required; the control plane's service secret for its storage API, the buckets sidecar that holds attachments and search indexes, and the model that embeds chats for search
- `SUMMARY_MODEL`: required; the model that writes chat titles and reasoning labels
- `LONG_SUMMARY_MODEL`: required; the model that summarizes a chat's older messages when its prompt outgrows the chat model's window
- `CONTEXT_DEV_API_KEY`: required secret for reading link previews through [context.dev](https://docs.context.dev), which needs zero data retention enabled for its organization; site favicons come from DuckDuckGo by host
- `CONNECTOR_CLIENT_ID` and `CONNECTOR_REDIRECT_URL`: the client metadata document the harness registers with users' connectors under, and the web app page users come back to after signing in to one; connectors are off without both
- `CONNECTOR_PROXY_URL`: the [egress sidecar](https://github.com/tinfoilsh/tinfoil-egress-sidecar#configuration) beside the harness. Connector requests and DNS lookups use its tunnel, and fail if the proxy is unavailable. The host can still observe timing and traffic volume.
- `WIREGUARD_SLOT`: set this instance variable to `blue` or `green` for the sidecar. Choose the unused identity on every overlapping update, including rollbacks. Both key and address pairs are project secrets; only the sidecar receives them.
- `BUNKER_ENABLED`: a true value (`true`, `1`, `t`, as Go's `strconv.ParseBool` reads it) offers Bunkers to stored turns that request `bunker: true`. The harness generates and seals both keys the first time a Bunker tool needs a workspace. An unset or false value disables new executions. An invalid value stops the harness at boot. The harness verifies the sandbox release, measured owner and instance, and attested SSH key before connecting. See [Bunker security](https://docs.tinfoil.sh/bunkers/security).
- `SAFEGUARDS_URL`: the [safeguards](https://github.com/tinfoilsh/confidential-safeguards) sidecar that classifies completed first-party and API-key chats
- `VOICE_URL`: the [voice harness](https://github.com/tinfoilsh/voice-harness) sidecar that carries spoken conversations, which names this harness's dedicated internal voice listener (`:8082` by default, or `VOICE_INTERNAL_ADDR`) at `/internal/voice/chat/completions` as its `VOICE_RESPONDER_URL` and `/internal/voice/credential` as its `VOICE_CREDENTIAL_URL`; when overriding `VOICE_INTERNAL_ADDR`, update both callback URLs to match. Without it the harness offers no voice sessions. The external listener (`:8081`) and the shim's paths do not serve `/internal/`

A chat model is offered when Tinfoil's model catalog lists it with a context window, and the system prompt names it as the catalog does. Turns reach it through the router, which verifies the replica serving it.

`GET /metrics` exports aggregate HTTP rates and latency, active and queued turns, retained replies, completed/canceled/failed run durations, sessions opened by chat app and app version, open and ended voice sessions, spoken replies by how they ended, and Go runtime metrics. The measured shim requires an admin key with `metrics.read`; metrics contain no chat text, caller identifiers, keys, URLs, or model/tool arguments.

## Reporting Vulnerabilities

Please report security vulnerabilities by either:

- Emailing [security@tinfoil.sh](mailto:security@tinfoil.sh)
- Opening an issue on GitHub on this repository

We aim to respond to (legitimate) security reports within 24 hours.
