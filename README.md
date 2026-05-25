# 🧵 IdeaWeave

An AI canvas for visual idea generation — an infinite, pannable canvas where every
card is an AI prompt. Branch any node into N parallel variations, let parent context
flow down the edges, and watch generations stream in live.

Single-file React frontend (`canvas.html`, no build step) + a zero-dependency Node
server (`server.js`) that proxies generation and broadcasts live updates over WebSocket.

## Run

```bash
node server.js            # http://localhost:3456
node server.js --open     # and open the browser
PORT=8080 node server.js  # custom port
```

> Open the **served URL** (e.g. `http://localhost:3456`) — not the `canvas.html`
> file directly. Generation and live updates only work through the server.

## Providers

Pick a text provider in Settings (no key needed for OpenClaw or Ollama):

- **OpenClaw** (default) — routes through your local [OpenClaw](https://openclaw.ai)
  agent via the `openclaw` CLI. Prefers the warm gateway (`openclaw gateway run`,
  ~5s/gen) and falls back to a local cold-start if it isn't running. Images too.
- **Anthropic** (Claude) / **OpenAI** (GPT + image) — paste an API key.
- **Ollama** — local models, no key.

Override with env: `IDEAWEAVE_PROVIDER`, `OPENCLAW_MODE` (`auto|gateway|local`),
`OPENCLAW_MODEL`, `ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `OLLAMA_URL`.

## Features

- Node types: **idea · text · image · social · blog**
- **Fan-out** — generate N branching variations in parallel from any node
- **Live activity log** + per-node status (engine, elapsed time, errors with retry)
- Pan/zoom canvas, dot grid, minimap, export/import JSON
- Minimal UI: inlined [Lucide](https://lucide.dev) icons + Geist type

## Agent API

The canvas is fully drivable by an agent over REST or WebSocket; tool definitions
live in [`mcp-tools.json`](./mcp-tools.json).

```bash
# Fan out 5 tweet variations from a prompt
curl -X POST http://localhost:3456/api/fan-out \
  -H "Content-Type: application/json" \
  -d '{"prompt":"Write a tweet about AI tools","count":5,"type":"social"}'
```

Key routes: `GET /api/canvas`, `POST /api/nodes`, `POST /api/nodes/:id/generate`,
`POST /api/nodes/:id/branch`, `POST /api/fan-out`, `GET/PATCH /api/config`.
WebSocket (`ws://localhost:PORT`) streams `node_*`, `edge_*`, and `log` events.

## License

MIT
