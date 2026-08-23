import crypto from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import protobuf from "protobufjs";

const MIN_FORMAL_DURATION_SECONDS = 1800;
const here = dirname(fileURLToPath(import.meta.url));

if (process.argv.includes("--help")) {
  console.log(`Stage 13 headless WebSocket soak

Environment:
  SLG_SOAK_WS_URL                 ws://127.0.0.1:8080/v1/game/ws
  SLG_SOAK_JWT_SECRET              required, same secret as the candidate stack
  SLG_SOAK_PLAYERS                 1000
  SLG_SOAK_ACCOUNT_ID_BASE         1300000000000
  SLG_SOAK_RPS                     200
  SLG_SOAK_DURATION_SECONDS        1800
  SLG_SOAK_ALLOW_SHORT             true is required when duration is below 1800
  SLG_SOAK_CONNECT_CONCURRENCY     50
  SLG_SOAK_CONNECT_TIMEOUT_MS      300000
  SLG_SOAK_REQUEST_TIMEOUT_MS      10000
  SLG_SOAK_MAX_IN_FLIGHT           2000
  SLG_SOAK_EXPECTED_DELIVERIES     16
  SLG_SOAK_PROTO_FILE              backend proto path (normally auto-detected)
  SLG_SOAK_REPORT_FILE             optional JSON report path
  SLG_SOAK_DRY_RUN                 true validates configuration without connecting`);
  process.exit(0);
}

const config = loadConfig();
if (!config.dryRun && typeof globalThis.WebSocket !== "function") {
  throw new Error("Node WebSocket is unavailable; use Node.js 22 or newer");
}

const root = await protobuf.load(config.protoFile);
const types = {
  envelope: root.lookupType("slg.protocol.v1.Envelope"),
  authRequest: root.lookupType("slg.protocol.v1.WsAuthRequest"),
  authResponse: root.lookupType("slg.protocol.v1.WsAuthResponse"),
  snapshotRequest: root.lookupType("slg.protocol.v1.GetPlayerSnapshotRequest"),
  snapshotResponse: root.lookupType("slg.protocol.v1.PlayerSnapshotResponse"),
  errorResponse: root.lookupType("slg.protocol.v1.ErrorResponse"),
  wsDelivery: optionalType(root, "slg.protocol.v1.WsDelivery"),
  ackRequest: optionalType(root, "slg.protocol.v1.AckWsDeliveriesRequest"),
  ackResponse: optionalType(root, "slg.protocol.v1.AckWsDeliveriesResponse"),
  marchChanged: optionalType(root, "slg.protocol.v1.MarchChanged"),
  tileChanged: optionalType(root, "slg.protocol.v1.TileChanged"),
  taskChanged: optionalType(root, "slg.protocol.v1.TaskChanged"),
};

if (config.dryRun) {
  const probeFrame = encode(types.envelope, { schemaVersion: 1,
    messageType: "player.snapshot.request.v1", correlationId: "stage13-dry-run",
    commandId: "stage13-dry-run", actorId: config.accountIdBase.toString(),
    payload: encode(types.snapshotRequest, {}), sentAtMs: String(Date.now()) });
  const probeEnvelope = decodeEnvelope(types.envelope, probeFrame);
  if (probeEnvelope.messageType !== "player.snapshot.request.v1") {
    throw new Error("protobuf dry-run round trip failed");
  }
  console.log(JSON.stringify({ kind: "stage13_soak_dry_run", config: publicConfig(config),
    protocol: { ws_delivery: Boolean(types.wsDelivery), delivery_ack: Boolean(types.ackRequest &&
      types.ackResponse), envelope_round_trip: true } }, null, 2));
  process.exit(0);
}

let acceptingReconnects = true;

async function main() {
  const stats = createStats(config);
  const clients = Array.from({ length: config.players }, (_, index) =>
    new SoakClient(config.accountIdBase + BigInt(index), config, types, stats));

  process.once("SIGINT", () => { acceptingReconnects = false; });
  process.once("SIGTERM", () => { acceptingReconnects = false; });

  await connectWithLimit(clients, config.connectConcurrency);
  await waitForAllConnections(clients, config.connectTimeoutMs);

  stats.initialConnected = connectedCount(clients);
  stats.minConnected = stats.initialConnected;
  stats.maxConnected = stats.initialConnected;
  stats.startedAt = new Date().toISOString();
  const startedMs = Date.now();
  let roundRobin = 0;

  while (acceptingReconnects && Date.now() - startedMs < config.durationSeconds * 1000) {
    const elapsed = Date.now() - startedMs;
    const expected = Math.floor(elapsed * config.rps / 1000);
    let due = Math.min(expected - stats.requestsAttempted, Math.max(config.rps, 1));
    while (due > 0) {
      const client = nextAvailableClient(clients, roundRobin, config.maxInFlight, stats.inFlight);
      roundRobin = (roundRobin + 1) % clients.length;
      if (!client) {
        stats.generationShortfall += due;
        stats.requestsAttempted += due;
        break;
      }
      client.snapshot();
      due -= 1;
    }
    const connected = connectedCount(clients);
    stats.minConnected = Math.min(stats.minConnected, connected);
    stats.maxConnected = Math.max(stats.maxConnected, connected);
    await delay(50);
  }

  acceptingReconnects = false;
  const drainDeadline = Date.now() + config.requestTimeoutMs + 1000;
  while (stats.inFlight > 0 && Date.now() < drainDeadline) await delay(50);
  stats.finalConnected = connectedCount(clients);
  for (const client of clients) client.stop();

  stats.finishedAt = new Date().toISOString();
  stats.actualDurationSeconds = Number(((Date.now() - startedMs) / 1000).toFixed(3));
  const report = buildReport(config, stats, clients);
  const json = `${JSON.stringify(report, null, 2)}\n`;
  if (config.reportFile) {
    await mkdir(dirname(config.reportFile), { recursive: true });
    await writeFile(config.reportFile, json, "utf8");
  }
  process.stdout.write(json);
  process.exitCode = report.requests.error_rate < 0.001 &&
    report.connections.final === config.players && report.connections.minimum_during_soak === config.players &&
    report.load_generation.shortfall === 0 &&
    report.load_generation.achieved_sent_rps >= config.rps * 0.99 &&
    report.latency_ms.p95 !== null && report.latency_ms.p95 <= 250 &&
    report.latency_ms.p99 !== null && report.latency_ms.p99 <= 500 &&
    report.protocol.errors === 0 && report.protocol.delivery_ack_errors === 0 &&
    report.protocol.deliveries_received >= config.expectedDeliveries &&
    report.protocol.delivery_acks_confirmed >= config.expectedDeliveries ? 0 : 2;
}

class SoakClient {
  constructor(accountId, soakConfig, protocolTypes, sharedStats) {
    this.accountId = accountId;
    this.config = soakConfig;
    this.types = protocolTypes;
    this.stats = sharedStats;
    this.socket = undefined;
    this.playerId = undefined;
    this.connecting = false;
    this.connected = false;
    this.everConnected = false;
    this.stopped = false;
    this.reconnectAttempt = 0;
    this.pending = new Map();
    this.pendingAcks = new Map();
  }

  async connect() {
    if (this.connecting || this.connected || this.stopped) return;
    this.connecting = true;
    this.stats.connectAttempts += 1;
    try {
      await this.openAndAuthenticate();
      this.connected = true;
      this.reconnectAttempt = 0;
      if (this.everConnected) this.stats.reconnects += 1;
      this.everConnected = true;
    } catch (error) {
      this.stats.connectionFailures += 1;
      this.stats.errorsByCode[errorCode(error)] =
        (this.stats.errorsByCode[errorCode(error)] ?? 0) + 1;
      this.scheduleReconnect();
    } finally {
      this.connecting = false;
    }
  }

  openAndAuthenticate() {
    return new Promise((resolvePromise, rejectPromise) => {
      const socket = new WebSocket(this.config.wsUrl);
      socket.binaryType = "arraybuffer";
      this.socket = socket;
      const commandId = createId("auth");
      let settled = false;
      const timer = setTimeout(() => finish(new Error("auth_timeout")), this.config.requestTimeoutMs);
      const finish = (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (error) {
          try { socket.close(); } catch { /* best effort */ }
          rejectPromise(error);
        } else resolvePromise();
      };
      socket.addEventListener("open", () => {
        try {
          this.sendEnvelope("ws.auth.request.v1", "authRequest",
            { accessToken: accessToken(this.accountId, this.config.jwtSecret,
              this.config.durationSeconds + 1800) }, commandId, "0");
        } catch (error) { finish(error); }
      });
      socket.addEventListener("message", async (event) => {
        if (socket !== this.socket) return;
        try {
          const envelope = decodeEnvelope(this.types.envelope, await frameBytes(event.data));
          if (envelope.messageType === "ws.auth.response.v1" && envelope.commandId === commandId) {
            const auth = decode(this.types.authResponse, envelope.payload);
            if (auth.authenticated !== true) return finish(new Error(String(auth.errorCode || "auth_rejected")));
            this.playerId = String(auth.playerId);
            finish();
            return;
          }
          if (!settled) return finish(new Error(`unexpected_auth_frame:${envelope.messageType}`));
          await this.receive(envelope);
        } catch (error) {
          this.stats.protocolErrors += 1;
          this.stats.errorsByCode[errorCode(error)] =
            (this.stats.errorsByCode[errorCode(error)] ?? 0) + 1;
        }
      });
      socket.addEventListener("error", () => {
        if (socket === this.socket) finish(new Error("websocket_error"));
      });
      socket.addEventListener("close", () => {
        if (socket !== this.socket) return;
        if (!settled) finish(new Error("closed_before_auth"));
        const wasConnected = this.connected;
        this.connected = false;
        this.socket = undefined;
        this.failPending("connection_closed");
        this.failPendingAcks("ack_connection_closed");
        if (wasConnected && !this.stopped) this.stats.unexpectedCloses += 1;
        this.scheduleReconnect();
      });
    });
  }

  snapshot() {
    if (!this.connected || this.pending.size >= 4) return false;
    const commandId = createId("snapshot");
    const started = performance.now();
    const timer = setTimeout(() => this.finishRequest(commandId, "request_timeout"),
      this.config.requestTimeoutMs);
    this.pending.set(commandId, { started, timer });
    this.stats.inFlight += 1;
    this.stats.requestsAttempted += 1;
    try {
      this.sendEnvelope("player.snapshot.request.v1", "snapshotRequest", {}, commandId,
        this.playerId);
      this.stats.requestsSent += 1;
    } catch (error) {
      this.finishRequest(commandId, errorCode(error));
    }
    return true;
  }

  async receive(envelope) {
    if (envelope.messageType === "player.snapshot.response.v1") {
      decode(this.types.snapshotResponse, envelope.payload);
      this.finishRequest(envelope.commandId);
    } else if (envelope.messageType === "error.response.v1") {
      const payload = decode(this.types.errorResponse, envelope.payload);
      if (String(envelope.commandId).startsWith("delivery-ack-")) {
        this.finishAck(envelope.commandId, String(payload.errorCode || "delivery_ack_error"));
      } else {
        this.finishRequest(envelope.commandId, String(payload.errorCode || "server_error"));
      }
    } else if (envelope.messageType === "ws.delivery.v1" && this.types.wsDelivery &&
        this.types.ackRequest) {
      const payload = decode(this.types.wsDelivery, envelope.payload);
      const nestedTypes = {
        "march.changed.v1": this.types.marchChanged,
        "tile.changed.v1": this.types.tileChanged,
        "task.changed.v1": this.types.taskChanged,
      };
      const nestedType = nestedTypes[String(payload.eventType)];
      if (!nestedType || !(payload.payload instanceof Uint8Array)) {
        throw new Error(`unsupported_delivery_event:${payload.eventType}`);
      }
      decode(nestedType, payload.payload);
      this.stats.deliveriesReceived += 1;
      const ackCommandId = createId("delivery-ack");
      const ackTimer = setTimeout(() => this.finishAck(ackCommandId, "delivery_ack_timeout"),
        this.config.requestTimeoutMs);
      this.pendingAcks.set(ackCommandId, ackTimer);
      this.sendEnvelope("ws.delivery.ack.request.v1", "ackRequest",
        { deliveryIds: [String(payload.deliveryId)] }, ackCommandId, this.playerId);
      this.stats.deliveryAcksSent += 1;
    } else if (envelope.messageType === "ws.delivery.ack.response.v1" && this.types.ackResponse) {
      decode(this.types.ackResponse, envelope.payload);
      this.finishAck(envelope.commandId);
    }
  }

  sendEnvelope(messageType, typeKey, payload, commandId, actorId) {
    if (!this.socket || this.socket.readyState !== WebSocket.OPEN) throw new Error("socket_not_open");
    const payloadBytes = encode(this.types[typeKey], payload);
    const frame = encode(this.types.envelope, {
      schemaVersion: 1,
      messageType,
      correlationId: createId("corr"),
      commandId,
      actorId: String(actorId),
      payload: payloadBytes,
      sentAtMs: String(Date.now()),
    });
    this.socket.send(frame);
  }

  finishRequest(commandId, code) {
    const pending = this.pending.get(commandId);
    if (!pending) return;
    clearTimeout(pending.timer);
    this.pending.delete(commandId);
    this.stats.inFlight -= 1;
    if (code) {
      this.stats.requestErrors += 1;
      if (code === "request_timeout") this.stats.requestTimeouts += 1;
      this.stats.errorsByCode[code] = (this.stats.errorsByCode[code] ?? 0) + 1;
    } else {
      this.stats.requestsSucceeded += 1;
      this.stats.latenciesMs.push(performance.now() - pending.started);
    }
  }

  failPending(code) {
    for (const commandId of [...this.pending.keys()]) this.finishRequest(commandId, code);
  }

  finishAck(commandId, code) {
    const timer = this.pendingAcks.get(commandId);
    if (timer === undefined) return;
    clearTimeout(timer);
    this.pendingAcks.delete(commandId);
    if (code) {
      this.stats.deliveryAckErrors += 1;
      this.stats.errorsByCode[code] = (this.stats.errorsByCode[code] ?? 0) + 1;
    } else {
      this.stats.deliveryAcksConfirmed += 1;
    }
  }

  failPendingAcks(code) {
    for (const commandId of [...this.pendingAcks.keys()]) this.finishAck(commandId, code);
  }

  scheduleReconnect() {
    if (!acceptingReconnects || this.stopped || this.connected) return;
    this.reconnectAttempt += 1;
    const delayMs = Math.min(30000, 250 * 2 ** Math.min(this.reconnectAttempt - 1, 7));
    setTimeout(() => this.connect(), delayMs).unref();
  }

  stop() {
    this.stopped = true;
    this.connected = false;
    this.failPending("soak_stopped");
    this.failPendingAcks("ack_soak_stopped");
    try { this.socket?.close(1000, "soak complete"); } catch { /* best effort */ }
    this.socket = undefined;
  }
}

function loadConfig() {
  const durationSeconds = positiveInt("SLG_SOAK_DURATION_SECONDS", 1800);
  const allowShort = booleanEnv("SLG_SOAK_ALLOW_SHORT", false);
  if (durationSeconds < MIN_FORMAL_DURATION_SECONDS && !allowShort) {
    throw new Error("SLG_SOAK_ALLOW_SHORT=true is required for a run shorter than 1800 seconds");
  }
  const jwtSecret = process.env.SLG_SOAK_JWT_SECRET || process.env.SLG_JWT_SECRET || "";
  if (!booleanEnv("SLG_SOAK_DRY_RUN", false) && Buffer.byteLength(jwtSecret) < 32) {
    throw new Error("SLG_SOAK_JWT_SECRET (or SLG_JWT_SECRET) must contain at least 32 bytes");
  }
  return {
    wsUrl: process.env.SLG_SOAK_WS_URL || "ws://127.0.0.1:8080/v1/game/ws",
    jwtSecret,
    players: positiveInt("SLG_SOAK_PLAYERS", 1000),
    accountIdBase: BigInt(process.env.SLG_SOAK_ACCOUNT_ID_BASE || "1300000000000"),
    rps: positiveInt("SLG_SOAK_RPS", 200),
    durationSeconds,
    allowShort,
    connectConcurrency: positiveInt("SLG_SOAK_CONNECT_CONCURRENCY", 50),
    connectTimeoutMs: positiveInt("SLG_SOAK_CONNECT_TIMEOUT_MS", 300000),
    requestTimeoutMs: positiveInt("SLG_SOAK_REQUEST_TIMEOUT_MS", 10000),
    maxInFlight: positiveInt("SLG_SOAK_MAX_IN_FLIGHT", 2000),
    expectedDeliveries: positiveInt("SLG_SOAK_EXPECTED_DELIVERIES", 16),
    reportFile: process.env.SLG_SOAK_REPORT_FILE ? resolve(process.env.SLG_SOAK_REPORT_FILE) : undefined,
    protoFile: resolve(process.env.SLG_SOAK_PROTO_FILE ||
      resolve(here, "../../../apps/slg_protocol/priv/proto/slg_protocol_v1.proto")),
    dryRun: booleanEnv("SLG_SOAK_DRY_RUN", false),
  };
}

function positiveInt(name, fallback) {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value <= 0) throw new Error(`${name} must be a positive integer`);
  return value;
}

function booleanEnv(name, fallback) {
  const raw = process.env[name];
  if (raw === undefined) return fallback;
  if (raw === "true") return true;
  if (raw === "false") return false;
  throw new Error(`${name} must be true or false`);
}

function optionalType(protocolRoot, name) {
  try { return protocolRoot.lookupType(name); } catch { return undefined; }
}

function encode(type, value) {
  if (!type) throw new Error("protobuf_type_unavailable");
  const message = type.fromObject(value);
  const error = type.verify(message);
  if (error) throw new Error(`protobuf_encode:${type.name}:${error}`);
  return type.encode(message).finish();
}

function decode(type, bytes) {
  if (!type) throw new Error("protobuf_type_unavailable");
  return type.toObject(type.decode(bytes), { longs: String, bytes: Uint8Array,
    defaults: true, arrays: true, objects: true });
}

function decodeEnvelope(type, bytes) {
  return decode(type, bytes);
}

async function frameBytes(data) {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  if (typeof Blob === "function" && data instanceof Blob) return new Uint8Array(await data.arrayBuffer());
  throw new Error("non_binary_websocket_frame");
}

function accessToken(accountId, secret, lifetimeSeconds) {
  const now = Math.floor(Date.now() / 1000);
  const header = base64url(JSON.stringify({ alg: "HS256", typ: "JWT" }));
  const payload = base64url(JSON.stringify({ iss: "slg-server", aud: "slg-game", typ: "access",
    sub: accountId.toString(), iat: now, exp: now + lifetimeSeconds,
    jti: createId("soak-jti") }));
  const unsigned = `${header}.${payload}`;
  const signature = crypto.createHmac("sha256", secret).update(unsigned).digest("base64url");
  return `${unsigned}.${signature}`;
}

function base64url(value) {
  return Buffer.from(value).toString("base64url");
}

function createId(prefix) {
  return `${prefix}-${crypto.randomBytes(8).toString("hex")}`;
}

function createStats(soakConfig) {
  return { startedAt: undefined, finishedAt: undefined, actualDurationSeconds: 0,
    initialConnected: 0, finalConnected: 0, minConnected: soakConfig.players, maxConnected: 0,
    connectAttempts: 0, reconnects: 0, connectionFailures: 0, unexpectedCloses: 0,
    requestsAttempted: 0, requestsSent: 0, requestsSucceeded: 0, requestErrors: 0,
    requestTimeouts: 0, generationShortfall: 0, inFlight: 0, protocolErrors: 0,
    deliveriesReceived: 0, deliveryAcksSent: 0, deliveryAcksConfirmed: 0,
    deliveryAckErrors: 0,
    errorsByCode: {}, latenciesMs: [] };
}

async function connectWithLimit(allClients, limit) {
  let cursor = 0;
  await Promise.all(Array.from({ length: Math.min(limit, allClients.length) }, async () => {
    while (cursor < allClients.length) {
      const client = allClients[cursor++];
      await client.connect();
    }
  }));
}

async function waitForAllConnections(allClients, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (connectedCount(allClients) < allClients.length && Date.now() < deadline) await delay(100);
  const connected = connectedCount(allClients);
  if (connected !== allClients.length) throw new Error(`only ${connected}/${allClients.length} players connected`);
}

function connectedCount(allClients) {
  return allClients.reduce((count, client) => count + (client.connected ? 1 : 0), 0);
}

function nextAvailableClient(allClients, start, maxInFlight, currentInFlight) {
  if (currentInFlight >= maxInFlight) return undefined;
  for (let offset = 0; offset < allClients.length; offset += 1) {
    const client = allClients[(start + offset) % allClients.length];
    if (client.connected && client.pending.size < 4) return client;
  }
  return undefined;
}

function buildReport(soakConfig, sharedStats, allClients) {
  const sorted = [...sharedStats.latenciesMs].sort((a, b) => a - b);
  const errorRate = sharedStats.requestsSent === 0 ? 1 :
    sharedStats.requestErrors / sharedStats.requestsSent;
  return {
    kind: "stage13_websocket_soak",
    started_at: sharedStats.startedAt,
    finished_at: sharedStats.finishedAt,
    configured_duration_seconds: soakConfig.durationSeconds,
    actual_duration_seconds: sharedStats.actualDurationSeconds,
    config: publicConfig(soakConfig),
    connections: { target: soakConfig.players, initial: sharedStats.initialConnected,
      final: sharedStats.finalConnected, minimum_during_soak: sharedStats.minConnected,
      maximum_during_soak: sharedStats.maxConnected, attempts: sharedStats.connectAttempts,
      reconnects: sharedStats.reconnects, failures: sharedStats.connectionFailures,
      unexpected_closes: sharedStats.unexpectedCloses },
    requests: { attempted: sharedStats.requestsAttempted, sent: sharedStats.requestsSent,
      succeeded: sharedStats.requestsSucceeded, errors: sharedStats.requestErrors,
      timeouts: sharedStats.requestTimeouts, error_rate: Number(errorRate.toFixed(6)),
      errors_by_code: sharedStats.errorsByCode },
    latency_ms: { samples: sorted.length, p50: percentile(sorted, 0.50),
      p95: percentile(sorted, 0.95), p99: percentile(sorted, 0.99),
      average: sorted.length ? Number((sorted.reduce((a, b) => a + b, 0) / sorted.length).toFixed(3)) : null,
      maximum: sorted.length ? Number(sorted.at(-1).toFixed(3)) : null },
    load_generation: { target_rps: soakConfig.rps,
      achieved_sent_rps: Number((sharedStats.requestsSent /
        Math.max(sharedStats.actualDurationSeconds, 0.001)).toFixed(3)),
      expected_requests: soakConfig.rps * soakConfig.durationSeconds,
      offered_requests: sharedStats.requestsAttempted,
      shortfall: sharedStats.generationShortfall, in_flight_at_shutdown: sharedStats.inFlight },
    protocol: { errors: sharedStats.protocolErrors, deliveries_received: sharedStats.deliveriesReceived,
      delivery_acks_sent: sharedStats.deliveryAcksSent,
      delivery_acks_confirmed: sharedStats.deliveryAcksConfirmed,
      delivery_ack_errors: sharedStats.deliveryAckErrors },
  };
}

function publicConfig(soakConfig) {
  return { ws_url: soakConfig.wsUrl, players: soakConfig.players,
    account_id_base: soakConfig.accountIdBase.toString(), rps: soakConfig.rps,
    duration_seconds: soakConfig.durationSeconds, connect_concurrency: soakConfig.connectConcurrency,
    connect_timeout_ms: soakConfig.connectTimeoutMs, request_timeout_ms: soakConfig.requestTimeoutMs,
    max_in_flight: soakConfig.maxInFlight, expected_deliveries: soakConfig.expectedDeliveries,
    proto_file: soakConfig.protoFile };
}

function percentile(sorted, fraction) {
  if (sorted.length === 0) return null;
  const index = Math.max(0, Math.ceil(sorted.length * fraction) - 1);
  return Number(sorted[index].toFixed(3));
}

function errorCode(error) {
  return error instanceof Error ? error.message : String(error);
}

function delay(milliseconds) {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, milliseconds));
}

await main();
