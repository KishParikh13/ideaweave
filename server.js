#!/usr/bin/env node
/**
 * IdeaWeave Server — Lightweight canvas + agent API
 *
 * Usage:
 *   node server.js                    # starts on port 3456
 *   PORT=8080 node server.js          # custom port
 *   node server.js --open             # auto-open browser
 *
 * API:
 *   GET  /api/canvas                  — full canvas state
 *   GET  /api/nodes                   — list all nodes
 *   GET  /api/nodes/:id               — get single node
 *   POST /api/nodes                   — create a node
 *   PATCH /api/nodes/:id              — update a node
 *   DELETE /api/nodes/:id             — delete a node
 *   POST /api/nodes/:id/generate      — trigger AI generation
 *   POST /api/nodes/:id/branch        — branch from node (count=N for multi-branch)
 *   POST /api/edges                   — create an edge
 *   DELETE /api/edges/:id             — delete an edge
 *   POST /api/fan-out                 — generate N variations from a prompt
 *   GET  /api/config                  — get provider config (no keys)
 *   PATCH /api/config                 — update provider config
 *
 * WebSocket: ws://localhost:PORT
 *   Receives real-time canvas updates as JSON events
 *   Can send commands: { action: "create_node", ... }
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const net = require('net');
const { URL } = require('url');
const crypto = require('crypto');
const { execFile } = require('child_process');

const PORT = parseInt(process.env.PORT || '3456', 10);
const AUTO_OPEN = process.argv.includes('--open');

// ---- State ----
const state = {
  nodes: [],
  edges: [],
  logs: [],
  config: {
    // Default to the local OpenClaw agent; override with IDEAWEAVE_PROVIDER=anthropic|openai|ollama
    provider: process.env.IDEAWEAVE_PROVIDER || 'openclaw',
    apiKey: process.env.ANTHROPIC_API_KEY || '',
    model: process.env.IDEAWEAVE_MODEL || 'claude-sonnet-4-20250514',
    imageProvider: 'openai',
    imageApiKey: process.env.OPENAI_API_KEY || '',
    ollamaUrl: process.env.OLLAMA_URL || 'http://localhost:11434',
    // OpenClaw local agent — shells out to the `openclaw` CLI, so no API key lives in IdeaWeave.
    openclawBin: process.env.OPENCLAW_BIN || 'openclaw',
    openclawModel: process.env.OPENCLAW_MODEL || '',            // blank = the agent's selected default
    openclawImageModel: process.env.OPENCLAW_IMAGE_MODEL || '', // blank = the provider's default image model
    // Routing: 'auto' prefers the warm gateway (~5s) and falls back to local cold-start (~100s).
    openclawMode: process.env.OPENCLAW_MODE || 'auto',          // 'auto' | 'gateway' | 'local'
    openclawGatewayPort: parseInt(process.env.OPENCLAW_GATEWAY_PORT || '18789', 10),
  },
};

const wsClients = new Set();
const genId = () => crypto.randomBytes(4).toString('hex');

// ---- Broadcast to WebSocket clients ----
function broadcast(event) {
  const msg = JSON.stringify(event);
  for (const ws of wsClients) {
    try { ws.send(msg); } catch(e) { wsClients.delete(ws); }
  }
}

// ---- Live activity log (broadcast to clients + console) ----
function logEvent(message, level = 'info', extra = {}) {
  const evt = { type: 'log', ts: Date.now(), level, message, ...extra };
  state.logs.push(evt);
  if (state.logs.length > 300) state.logs.shift();
  broadcast(evt);
  const tag = level === 'error' ? 'ERR' : level === 'success' ? 'OK ' : level === 'warn' ? 'WARN' : '   ';
  console.log(`[log] ${tag} ${message}`);
}

// ---- AI API calls ----
async function fetchJSON(url, options) {
  const { default: fetch } = await import('node:https'.startsWith('node:') ? 'node:http' : 'node:https');
  // Use built-in fetch (Node 18+)
  const res = await globalThis.fetch(url, options);
  return res.json();
}

// ---- OpenClaw local agent (CLI client) ----
// Pull the first complete top-level JSON object out of mixed CLI output
// (OpenClaw interleaves colored plugin/startup log lines around the JSON).
function extractJSON(raw) {
  const s = String(raw || '').replace(/\x1b\[[0-9;]*m/g, '');
  const start = s.indexOf('{');
  if (start < 0) return null;
  let depth = 0, inStr = false, esc = false;
  for (let i = start; i < s.length; i++) {
    const c = s[i];
    if (inStr) { if (esc) esc = false; else if (c === '\\') esc = true; else if (c === '"') inStr = false; }
    else if (c === '"') inStr = true;
    else if (c === '{') depth++;
    else if (c === '}') { if (--depth === 0) { try { return JSON.parse(s.slice(start, i + 1)); } catch { return null; } } }
  }
  return null;
}

function runOpenClaw(config, args, timeoutMs = 180000) {
  return new Promise((resolve, reject) => {
    execFile(config.openclawBin || 'openclaw', args, { timeout: timeoutMs, maxBuffer: 64 * 1024 * 1024 }, (err, stdout, stderr) => {
      const data = extractJSON(stdout) || extractJSON(stderr);
      if (data) return resolve(data);
      const msg = String(stderr || (err && err.message) || 'openclaw produced no output')
        .replace(/\x1b\[[0-9;]*m/g, '').split('\n').filter(Boolean).slice(-2).join(' ').trim();
      reject(new Error(msg || 'OpenClaw call failed'));
    });
  });
}

// Is the OpenClaw gateway accepting connections? Cached briefly so we don't probe every call.
let _gwProbe = { ts: 0, up: false };
function gatewayReachable(config) {
  const port = config.openclawGatewayPort || 18789;
  return new Promise((resolve) => {
    if (Date.now() - _gwProbe.ts < 5000) return resolve(_gwProbe.up);
    const sock = net.connect({ host: '127.0.0.1', port });
    let done = false;
    const finish = (up) => { if (done) return; done = true; try { sock.destroy(); } catch {} _gwProbe = { ts: Date.now(), up }; resolve(up); };
    sock.setTimeout(700);
    sock.once('connect', () => finish(true));
    sock.once('timeout', () => finish(false));
    sock.once('error', () => finish(false));
  });
}

// Run `infer model run`, preferring the warm gateway (~5s) and falling back to local cold-start (~100s).
async function runOpenClawInfer(config, baseArgs) {
  const mode = config.openclawMode || 'auto';
  if (mode === 'gateway') return runOpenClaw(config, [...baseArgs, '--gateway']);
  if (mode === 'local') return runOpenClaw(config, [...baseArgs, '--local']);
  if (await gatewayReachable(config)) {
    try {
      return await runOpenClaw(config, [...baseArgs, '--gateway']);
    } catch (e) {
      // Gateway died between probe and call — fall back to local rather than failing the generation.
      if (/gateway|1006|econnrefused|refused|timeout|closed|unreachable|no close/i.test(e.message)) {
        _gwProbe = { ts: Date.now(), up: false };
        return runOpenClaw(config, [...baseArgs, '--local']);
      }
      throw e;
    }
  }
  return runOpenClaw(config, [...baseArgs, '--local']);
}

async function callOpenClawText(prompt, config) {
  const args = ['infer', 'model', 'run', '--json', '--prompt', prompt];
  if (config.openclawModel) args.push('--model', config.openclawModel);
  const data = await runOpenClawInfer(config, args);
  if (data.ok === false) throw new Error(data.error || 'OpenClaw inference failed');
  const text = (data.outputs || []).map(o => o && o.text).filter(Boolean).join('\n').trim();
  if (!text) throw new Error('OpenClaw returned no text');
  return text;
}

async function callOpenClawImage(prompt, config) {
  const out = path.join(os.tmpdir(), `ideaweave-${genId()}.png`);
  const args = ['infer', 'image', 'generate', '--json', '--count', '1', '--size', '1024x1024', '--prompt', prompt, '--output', out];
  if (config.openclawImageModel) args.push('--model', config.openclawImageModel);
  const data = await runOpenClaw(config, args);
  if (data.ok === false) throw new Error(data.error || 'OpenClaw image generation failed');
  const o = (data.outputs || [])[0] || {};
  const file = o.path || out;
  if (!fs.existsSync(file)) throw new Error('OpenClaw did not produce an image file');
  const buf = fs.readFileSync(file);
  fs.unlink(file, () => {});
  return `data:${o.mimeType || 'image/png'};base64,${buf.toString('base64')}`;
}

async function callTextAPI(prompt, config, parentContext) {
  const fullPrompt = parentContext
    ? `Context from parent idea:\n${parentContext}\n\n---\nNew request: ${prompt}`
    : prompt;

  if (config.provider === 'openclaw') {
    return await callOpenClawText(fullPrompt, config);
  } else if (config.provider === 'anthropic') {
    const res = await globalThis.fetch('https://api.anthropic.com/v1/messages', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'x-api-key': config.apiKey,
        'anthropic-version': '2023-06-01',
      },
      body: JSON.stringify({
        model: config.model || 'claude-sonnet-4-20250514',
        max_tokens: 1024,
        messages: [{ role: 'user', content: fullPrompt }],
      }),
    });
    const data = await res.json();
    if (data.error) throw new Error(data.error.message);
    return data.content[0].text;
  } else if (config.provider === 'openai') {
    const res = await globalThis.fetch('https://api.openai.com/v1/chat/completions', {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${config.apiKey}`,
      },
      body: JSON.stringify({
        model: config.model || 'gpt-4o',
        messages: [{ role: 'user', content: fullPrompt }],
      }),
    });
    const data = await res.json();
    if (data.error) throw new Error(data.error.message);
    return data.choices[0].message.content;
  } else if (config.provider === 'ollama') {
    const res = await globalThis.fetch((config.ollamaUrl || 'http://localhost:11434') + '/api/generate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: config.model || 'llama3',
        prompt: fullPrompt,
        stream: false,
      }),
    });
    const data = await res.json();
    return data.response;
  }
  throw new Error('No provider configured');
}

async function callImageAPI(prompt, config) {
  const key = config.imageApiKey || config.apiKey;
  if (!key) throw new Error('OpenAI API key required for image generation');
  const res = await globalThis.fetch('https://api.openai.com/v1/images/generations', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Authorization': `Bearer ${key}`,
    },
    body: JSON.stringify({
      model: 'dall-e-3',
      prompt,
      n: 1,
      size: '1024x1024',
      response_format: 'url',
    }),
  });
  const data = await res.json();
  if (data.error) throw new Error(data.error.message);
  return data.data[0].url;
}

// ---- Node operations ----
function createNode({ type = 'text', title = '', prompt = '', x, y, parentId }) {
  const parent = parentId ? state.nodes.find(n => n.id === parentId) : null;
  const node = {
    id: genId(),
    type,
    title: title || '',
    prompt: prompt || '',
    output: '',
    outputType: null,
    x: x ?? (parent ? parent.x + 400 : 100 + Math.random() * 300),
    y: y ?? (parent ? parent.y : 100 + Math.random() * 300),
    loading: false,
    error: null,
    genMode: null,
    genStartedAt: null,
    createdAt: Date.now(),
  };
  state.nodes.push(node);

  if (parentId) {
    const edge = { id: genId(), from: parentId, to: node.id };
    state.edges.push(edge);
    broadcast({ type: 'edge_created', edge });
  }

  broadcast({ type: 'node_created', node });
  return node;
}

function updateNode(id, updates) {
  const idx = state.nodes.findIndex(n => n.id === id);
  if (idx === -1) return null;
  Object.assign(state.nodes[idx], updates);
  broadcast({ type: 'node_updated', node: state.nodes[idx] });
  return state.nodes[idx];
}

function deleteNode(id) {
  state.nodes = state.nodes.filter(n => n.id !== id);
  state.edges = state.edges.filter(e => e.from !== id && e.to !== id);
  broadcast({ type: 'node_deleted', id });
}

// Human-readable label for which engine a generation will use (for live status).
async function genModeLabel(config) {
  if (config.provider !== 'openclaw') return config.provider;
  const m = config.openclawMode || 'auto';
  if (m !== 'auto') return m;
  return (await gatewayReachable(config)) ? 'gateway' : 'local';
}

async function generateForNode(id) {
  const node = state.nodes.find(n => n.id === id);
  if (!node) throw new Error('Node not found');
  if (!node.prompt.trim()) throw new Error('Node has no prompt');

  const mode = await genModeLabel(state.config);
  const startedAt = Date.now();
  updateNode(id, { loading: true, error: null, genMode: mode, genStartedAt: startedAt });
  const slow = node.type !== 'image' && mode === 'local';
  logEvent(`generating ${id} · ${node.type} · ${mode}${slow ? ' (cold start, may take ~100s)' : ''}`, 'info', { nodeId: id });

  // Find parent context
  const parentEdge = state.edges.find(e => e.to === id);
  const parentNode = parentEdge ? state.nodes.find(n => n.id === parentEdge.from) : null;
  const parentContext = parentNode?.output || parentNode?.prompt || '';

  try {
    let systemHint = '';
    if (node.type === 'social') systemHint = 'You are a social media content expert. Write engaging, concise content optimized for social platforms. Include relevant hashtag suggestions.\n\n';
    if (node.type === 'blog') systemHint = 'You are a professional blog writer. Write well-structured, engaging blog content with clear sections.\n\n';

    if (node.type === 'image') {
      const url = state.config.provider === 'openclaw'
        ? await callOpenClawImage(node.prompt, state.config)
        : await callImageAPI(node.prompt, state.config);
      updateNode(id, { output: url, outputType: 'image', loading: false, genMode: null, genStartedAt: null, genDurationMs: Date.now() - startedAt });
    } else {
      const result = await callTextAPI(systemHint + node.prompt, state.config, parentContext);
      updateNode(id, { output: result, outputType: 'text', loading: false, genMode: null, genStartedAt: null, genDurationMs: Date.now() - startedAt });
    }
    logEvent(`done ${id} in ${((Date.now() - startedAt) / 1000).toFixed(1)}s`, 'success', { nodeId: id });
    return state.nodes.find(n => n.id === id);
  } catch (err) {
    updateNode(id, { loading: false, error: err.message, genMode: null, genStartedAt: null });
    logEvent(`error ${id}: ${err.message}`, 'error', { nodeId: id });
    throw err;
  }
}

async function branchAndGenerate(parentId, { count = 1, type, promptTemplate, variationHint } = {}) {
  const parent = state.nodes.find(n => n.id === parentId);
  if (!parent) throw new Error('Parent node not found');

  if (count > 1) logEvent(`fan-out ${parentId} → ${count} variations (parallel)`, 'info', { nodeId: parentId });

  const results = [];
  const baseY = parent.y - ((count - 1) * 100);

  for (let i = 0; i < count; i++) {
    let prompt = promptTemplate || parent.prompt || '';
    if (variationHint || count > 1) {
      const hint = variationHint || `Create variation ${i + 1} of ${count}. Be creative and take a different angle.`;
      prompt = `${hint}\n\nOriginal: ${parent.output || parent.prompt}`;
    }

    const node = createNode({
      type: type || parent.type,
      title: count > 1 ? `${parent.title || 'Branch'} #${i + 1}` : `${parent.title || 'Branch'} — variation`,
      prompt,
      x: parent.x + 420,
      y: baseY + i * 200,
      parentId,
    });

    results.push(node);
  }

  // Generate all in parallel
  const generated = await Promise.allSettled(
    results.map(n => generateForNode(n.id))
  );

  return results.map((n, i) => ({
    ...state.nodes.find(nd => nd.id === n.id),
    error: generated[i].status === 'rejected' ? generated[i].reason.message : null,
  }));
}

async function fanOut({ prompt, type = 'text', count = 3, title = '' }) {
  // Create a root idea node, then branch N children and generate them all
  const root = createNode({
    type: 'idea',
    title: title || 'Prompt',
    prompt,
    x: 200,
    y: 300,
  });

  return branchAndGenerate(root.id, { count, type });
}

// ---- HTTP Server ----
function parseBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => body += chunk);
    req.on('end', () => {
      try { resolve(body ? JSON.parse(body) : {}); }
      catch(e) { reject(e); }
    });
  });
}

function sendJSON(res, data, status = 200) {
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, PATCH, DELETE, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  });
  res.end(JSON.stringify(data));
}

function sendError(res, msg, status = 400) {
  sendJSON(res, { error: msg }, status);
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://localhost:${PORT}`);
  const method = req.method;
  const pathname = url.pathname;

  // CORS preflight
  if (method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, PATCH, DELETE, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });
    res.end();
    return;
  }

  // ---- Serve the HTML UI ----
  if (pathname === '/' || pathname === '/index.html') {
    const htmlPath = path.join(__dirname, 'canvas.html');
    try {
      const html = fs.readFileSync(htmlPath, 'utf-8');
      res.writeHead(200, { 'Content-Type': 'text/html' });
      res.end(html);
    } catch(e) {
      res.writeHead(500); res.end('canvas.html not found');
    }
    return;
  }

  // ---- API Routes ----
  try {
    // GET /api/canvas
    if (method === 'GET' && pathname === '/api/canvas') {
      return sendJSON(res, { nodes: state.nodes, edges: state.edges });
    }

    // GET /api/nodes
    if (method === 'GET' && pathname === '/api/nodes') {
      return sendJSON(res, state.nodes);
    }

    // GET /api/nodes/:id
    const nodeMatch = pathname.match(/^\/api\/nodes\/([^/]+)$/);
    if (method === 'GET' && nodeMatch) {
      const node = state.nodes.find(n => n.id === nodeMatch[1]);
      if (!node) return sendError(res, 'Not found', 404);
      return sendJSON(res, node);
    }

    // POST /api/nodes
    if (method === 'POST' && pathname === '/api/nodes') {
      const body = await parseBody(req);
      const node = createNode(body);
      return sendJSON(res, node, 201);
    }

    // PATCH /api/nodes/:id
    if (method === 'PATCH' && nodeMatch) {
      const body = await parseBody(req);
      const node = updateNode(nodeMatch[1], body);
      if (!node) return sendError(res, 'Not found', 404);
      return sendJSON(res, node);
    }

    // DELETE /api/nodes/:id
    if (method === 'DELETE' && nodeMatch) {
      deleteNode(nodeMatch[1]);
      return sendJSON(res, { ok: true });
    }

    // POST /api/nodes/:id/generate
    const genMatch = pathname.match(/^\/api\/nodes\/([^/]+)\/generate$/);
    if (method === 'POST' && genMatch) {
      const node = await generateForNode(genMatch[1]);
      return sendJSON(res, node);
    }

    // POST /api/nodes/:id/branch
    const branchMatch = pathname.match(/^\/api\/nodes\/([^/]+)\/branch$/);
    if (method === 'POST' && branchMatch) {
      const body = await parseBody(req);
      const results = await branchAndGenerate(branchMatch[1], body);
      return sendJSON(res, results);
    }

    // POST /api/fan-out
    if (method === 'POST' && pathname === '/api/fan-out') {
      const body = await parseBody(req);
      if (!body.prompt) return sendError(res, 'prompt is required');
      const results = await fanOut(body);
      return sendJSON(res, results);
    }

    // POST /api/edges
    if (method === 'POST' && pathname === '/api/edges') {
      const body = await parseBody(req);
      if (!body.from || !body.to) return sendError(res, 'from and to required');
      const edge = { id: genId(), from: body.from, to: body.to };
      state.edges.push(edge);
      broadcast({ type: 'edge_created', edge });
      return sendJSON(res, edge, 201);
    }

    // DELETE /api/edges/:id
    const edgeMatch = pathname.match(/^\/api\/edges\/([^/]+)$/);
    if (method === 'DELETE' && edgeMatch) {
      state.edges = state.edges.filter(e => e.id !== edgeMatch[1]);
      broadcast({ type: 'edge_deleted', id: edgeMatch[1] });
      return sendJSON(res, { ok: true });
    }

    // GET /api/config
    if (method === 'GET' && pathname === '/api/config') {
      const { apiKey, imageApiKey, ...safe } = state.config;
      return sendJSON(res, { ...safe, hasApiKey: !!apiKey, hasImageApiKey: !!imageApiKey });
    }

    // PATCH /api/config
    if (method === 'PATCH' && pathname === '/api/config') {
      const body = await parseBody(req);
      Object.assign(state.config, body);
      return sendJSON(res, { ok: true });
    }

    // GET /api/schema — returns the MCP tool definitions
    if (method === 'GET' && pathname === '/api/schema') {
      const schemaPath = path.join(__dirname, 'mcp-tools.json');
      try {
        const schema = fs.readFileSync(schemaPath, 'utf-8');
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(schema);
      } catch(e) {
        return sendError(res, 'Schema file not found', 404);
      }
      return;
    }

    sendError(res, 'Not found', 404);
  } catch (err) {
    sendError(res, err.message, 500);
  }
});

// ---- WebSocket (RFC 6455 minimal impl, no deps) ----
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  const accept = crypto
    .createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11')
    .digest('base64');

  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  const ws = {
    send(data) {
      const buf = Buffer.from(data);
      const header = [0x81]; // text frame, FIN
      if (buf.length < 126) header.push(buf.length);
      else if (buf.length < 65536) { header.push(126, buf.length >> 8, buf.length & 0xFF); }
      else { header.push(127, 0, 0, 0, 0, (buf.length >> 24) & 0xFF, (buf.length >> 16) & 0xFF, (buf.length >> 8) & 0xFF, buf.length & 0xFF); }
      socket.write(Buffer.concat([Buffer.from(header), buf]));
    },
  };
  wsClients.add(ws);

  // Send current state on connect
  ws.send(JSON.stringify({ type: 'init', nodes: state.nodes, edges: state.edges, logs: state.logs.slice(-120) }));

  let buffer = Buffer.alloc(0);
  socket.on('data', (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (buffer.length >= 2) {
      const masked = (buffer[1] & 0x80) !== 0;
      let payloadLen = buffer[1] & 0x7F;
      let offset = 2;
      if (payloadLen === 126) {
        if (buffer.length < 4) return;
        payloadLen = buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (buffer.length < 10) return;
        payloadLen = Number(buffer.readBigUInt64BE(2));
        offset = 10;
      }
      const maskSize = masked ? 4 : 0;
      const totalLen = offset + maskSize + payloadLen;
      if (buffer.length < totalLen) return;

      const mask = masked ? buffer.slice(offset, offset + maskSize) : null;
      const payload = buffer.slice(offset + maskSize, totalLen);
      if (mask) for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
      buffer = buffer.slice(totalLen);

      const opcode = buffer.length > 0 ? chunk[0] & 0x0F : 0x01;
      // Handle close
      if ((chunk[0] & 0x0F) === 0x08) {
        wsClients.delete(ws);
        socket.end();
        return;
      }

      try {
        const msg = JSON.parse(payload.toString());
        handleWsMessage(ws, msg);
      } catch(e) {}
    }
  });

  socket.on('close', () => wsClients.delete(ws));
  socket.on('error', () => wsClients.delete(ws));
});

async function handleWsMessage(ws, msg) {
  try {
    switch (msg.action) {
      case 'create_node':
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: createNode(msg) }));
        break;
      case 'update_node':
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: updateNode(msg.nodeId, msg.updates) }));
        break;
      case 'delete_node':
        deleteNode(msg.nodeId);
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: { ok: true } }));
        break;
      case 'generate':
        const node = await generateForNode(msg.nodeId);
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: node }));
        break;
      case 'branch':
        const results = await branchAndGenerate(msg.nodeId, msg);
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: results }));
        break;
      case 'fan_out':
        const fanResults = await fanOut(msg);
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: fanResults }));
        break;
      case 'get_canvas':
        ws.send(JSON.stringify({ type: 'result', id: msg.id, data: { nodes: state.nodes, edges: state.edges } }));
        break;
    }
  } catch (err) {
    ws.send(JSON.stringify({ type: 'error', id: msg.id, error: err.message }));
  }
}

// ---- Start ----
server.listen(PORT, () => {
  console.log(`
  IdeaWeave  ·  AI canvas server
  ───────────────────────────────────────────

  Canvas    http://localhost:${PORT}
  API       http://localhost:${PORT}/api
  Socket    ws://localhost:${PORT}
  Provider  ${state.config.provider}${state.config.provider === 'openclaw' ? '  (local agent via openclaw CLI — no API key needed)' : (state.config.apiKey ? '  (API key set via env)' : '  (set API key in UI)')}

Quick test:
  curl http://localhost:${PORT}/api/canvas
  curl -X POST http://localhost:${PORT}/api/fan-out \\
    -H "Content-Type: application/json" \\
    -d '{"prompt":"Write a tweet about AI tools","count":3,"type":"social"}'
`);

  if (state.config.provider === 'openclaw' && state.config.openclawMode !== 'local') {
    gatewayReachable(state.config).then((up) => {
      console.log(up
        ? `  OpenClaw  gateway reachable on :${state.config.openclawGatewayPort} — generations ~5s`
        : `  OpenClaw  gateway not running — using local cold-start (~100s). For speed: openclaw gateway run`);
    });
  }

  if (AUTO_OPEN) {
    const { exec } = require('child_process');
    const cmd = process.platform === 'darwin' ? 'open' : process.platform === 'win32' ? 'start' : 'xdg-open';
    exec(`${cmd} http://localhost:${PORT}`);
  }
});
