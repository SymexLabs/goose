---
sidebar_position: 92
title: goose Server Daemon
sidebar_label: Server Daemon
---

# goose Server Daemon

`goose serve` includes a daemon API for running agent sessions over plain HTTP. Clients send commands with `POST` and receive events over [Server-Sent Events](https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events) (SSE).

The server owns the runs. A run continues when every client disconnects, and a client that reconnects receives the events it missed. Several sessions can run at the same time, and the events of a session's subagents arrive in the same stream as those of its main agent.

The API is served next to the [ACP](/docs/oi-kit/acp) endpoint, on the same host and port.

## Start the Server

```bash
export GOOSE_SERVER__SECRET_KEY=$(openssl rand -hex 32)
goose serve
```

The server listens on `http://127.0.0.1:3284` by default. See [`goose serve`](/docs/guides/goose-cli-commands#serve-options) for all options.

## Use goose from Another Machine

goose on your computer can drive the daemon on a server. The agent, its files, and its provider keys stay on the server.

```bash
goose daemon connect me@server
goose session --daemon --dir ~/my-project   # a directory on the server
goose session --daemon --resume             # continue the latest session
goose daemon run --detach "update the changelog"
goose daemon disconnect                     # use this machine's daemon again
```

`connect` needs goose on both machines and an SSH key that works without a password. It starts the daemon on the server if necessary, and goose opens an SSH tunnel whenever it talks to it, so no port has to be open except SSH. When the connection drops, goose reconnects and shows what it missed.

To connect without SSH, serve goose over HTTPS and pass its URL. The secret key is read from `GOOSE_DAEMON_SECRET`, or asked for:

```bash
goose daemon connect https://goose.example.com
```

## Endpoints

| Request | Response |
|---------|----------|
| `POST /v1/sessions` | `201` with the new session |
| `GET /v1/sessions` | Sessions this server process has events for; with `?stored=true`, the saved sessions, latest first |
| `GET /v1/sessions/{id}` | One session, including its `active_run_id` |
| `GET /v1/sessions/{id}/settings` | Provider, model, mode, and context usage |
| `PATCH /v1/sessions/{id}/settings` | The settings after the change |
| `POST /v1/sessions/{id}/commands` | `202` with the `run_id` the command applies to |
| `GET /v1/sessions/{id}/events` | SSE stream |
| `POST /v1/shutdown` | `202`, then the server stops |

Requests with a body must use `Content-Type: application/json` and may be up to 10 MB. Failed API calls return `{"error": "..."}`. A request without a valid secret (`401`) or from a disallowed origin (`403`) has an empty body.

### Create a Session

`working_dir` is an absolute path on the server, or starts with `~`. `name` is optional.

```bash
curl http://127.0.0.1:3284/v1/sessions \
  -H "X-Secret-Key: $GOOSE_SERVER__SECRET_KEY" \
  -H "Content-Type: application/json" \
  -d '{"working_dir": "/path/to/project", "name": "my-task"}'
```

Use the returned `id` in the following requests:

```bash
SESSION_ID='<id>'
```

### Follow the Events

```bash
curl -N "http://127.0.0.1:3284/v1/sessions/$SESSION_ID/events" \
  -H "X-Secret-Key: $GOOSE_SERVER__SECRET_KEY"
```

Each event has an `id`, an `event` name, and JSON `data` whose `type` equals the event name:

| Event | Meaning |
|-------|---------|
| `run_started` | A run began, with its `run_id` and `prompt` |
| `message` | A streamed part of a message, or a complete message |
| `history_replaced` | The conversation was rewritten; replace what you show with `conversation` |
| `usage` | Token usage |
| `run_finished` | The run ended; `outcome.status` is `completed`, `cancelled`, or `failed` |
| `reset` | Missed events are no longer available; see [Reconnect](#reconnect) |

### Send Commands

```bash
curl "http://127.0.0.1:3284/v1/sessions/$SESSION_ID/commands" \
  -H "X-Secret-Key: $GOOSE_SERVER__SECRET_KEY" \
  -H "Content-Type: application/json" \
  -d '{"type": "start", "prompt": "Run the tests and fix what fails"}'
```

| Command | Purpose |
|---------|---------|
| `{"type": "start", "prompt": "..."}` | Start a run |
| `{"type": "steer", "run_id": "...", "message_id": "...", "text": "..."}` | Add guidance to the active run |
| `{"type": "cancel", "run_id": "..."}` | Stop the run and its subagents |
| `{"type": "confirm", "request_id": "...", "permission": "allow_once"}` | Answer a tool approval request |
| `{"type": "answer", "request_id": "...", "action": "accept", "data": {...}}` | Answer a form |

For `steer`, choose a `message_id` that is unique in the session. The agent has read the guidance when a `message` event with that id arrives. If the run finishes without one, the guidance was not read. An id that is already used returns `409`.

Approval requests and forms arrive as a `message` event with an `actionRequired` content block. Its `data.id` is the `request_id`.

- **Approval requests:** `permission` is one of `allow_once`, `always_allow`, `deny_once`, `always_deny`, or `cancel`.
- **Forms:** `action` is `accept`, `decline`, or `cancel`. With `accept`, `data` is an object with the values for the form's `requested_schema`. Otherwise, send `{}`. A form that is no longer waiting for an answer returns `409`.

### Change the Settings

```bash
curl -X PATCH "http://127.0.0.1:3284/v1/sessions/$SESSION_ID/settings" \
  -H "X-Secret-Key: $GOOSE_SERVER__SECRET_KEY" \
  -H "Content-Type: application/json" \
  -d '{"provider": "anthropic", "model": "claude-sonnet-4-5", "mode": "approve"}'
```

Send only what you want to change: `provider`, `model`, `mode` (`auto`, `approve`, or `smart_approve`), or `name`. The response has the current `provider`, `model`, `mode`, `context_used`, and `context_limit`.

The request returns `409` while the session has an active run, and `400` for an unknown provider or a model that cannot be used with it. Providers that manage their own conversation context, such as ACP providers, cannot be switched. If a request returns `400`, nothing is changed.

### Stop the Server

```bash
curl -X POST http://127.0.0.1:3284/v1/shutdown \
  -H "X-Secret-Key: $GOOSE_SERVER__SECRET_KEY"
```

This cancels active runs, ends the event streams, and exits. `Ctrl+C` and `SIGTERM` do the same.

## Reconnect

- Remember the `id` of the last event you processed. Send it as the `Last-Event-ID` header, or as `?after=<id>`, to receive only the events after it. If both are present, the header is used.
- Without a position, the server replays everything still buffered.
- Treat event ids as opaque. A malformed id returns `400`.
- If the events after your position are no longer buffered, for example after a server restart, the stream sends `reset`. Discard what you have, show its `conversation`, and continue with the events that follow. Open approval requests and forms are sent again.
- An open stream also sends `reset` when another client of the same server, such as an ACP client, starts or finishes a run in the session. The events of that run are not sent.
- The server sends a comment every 15 seconds to keep idle connections open. SSE clients ignore it.

A browser's `EventSource` sends `Last-Event-ID` by itself when it reconnects. It cannot set other headers, so pass the secret as `?token=<secret>`.

## Security

- Anyone who has the secret can run commands on the server with your permissions. Treat it like a password.
- Prefer the `X-Secret-Key` header. A `?token=` URL can end up in proxy logs and browser history.
- Use `--tls` when the server is reachable from other machines. See [Running a Remote goose Server](/docs/guides/remote-goose-server).
- Requests from web pages are accepted only from loopback origins, or only from the origins given with `--allowed-origin`. With a secret set, local files and packaged desktop apps are accepted too, unless `--allowed-origin` is used.
- With `--dangerously-unauthenticated`, every program that can reach the port can start runs. Do not combine it with a non-loopback `--host`. Requests are accepted only when their `Host` is `localhost` or an IP address; others return `403`. This keeps web pages from reaching the server through a host name of their own.
