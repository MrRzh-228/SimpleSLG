import type { JsonRecord, Protocol } from "./protocol";
import { RequestError } from "./polling-policy";

export interface ServerMessage {
  messageType: string;
  correlationId: string;
  commandId: string;
  actorId: string;
  payload: JsonRecord;
}

interface PendingRequest {
  expected: ReadonlySet<string>;
  resolve: (value: ServerMessage) => void;
  reject: (reason: Error) => void;
  timer: number;
}

const payloadTypes: Record<string, string> = {
  "ws.auth.request.v1": "WsAuthRequest",
  "ws.auth.response.v1": "WsAuthResponse",
  "ping.request.v1": "PingRequest",
  "pong.response.v1": "PongResponse",
  "error.response.v1": "ErrorResponse",
  "player.snapshot.request.v1": "GetPlayerSnapshotRequest",
  "player.snapshot.response.v1": "PlayerSnapshotResponse",
  "city.building.upgrade.request.v1": "UpgradeCityBuildingRequest",
  "city.building.upgrade.response.v1": "UpgradeCityBuildingResponse",
  "map.view.request.v1": "GetMapViewRequest",
  "map.view.response.v1": "GetMapViewResponse",
  "world.build.start.request.v1": "StartWorldBuildRequest",
  "world.build.start.response.v1": "StartWorldBuildResponse",
  "world.build.status.request.v1": "GetWorldBuildingStatusRequest",
  "world.build.status.response.v1": "GetWorldBuildingStatusResponse",
  "world.march.start.request.v1": "StartMarchRequest",
  "world.march.start.response.v1": "StartMarchResponse",
  "world.march.status.request.v1": "GetMarchStatusRequest",
  "world.march.status.response.v1": "GetMarchStatusResponse",
  "world.task.status.request.v1": "GetTaskStatusRequest",
  "world.task.status.response.v1": "GetTaskStatusResponse",
  "session.replaced.v1": "SessionReplaced",
};

/** WebSocket 只传输 Envelope，调用方无需了解二进制编码和超时清理细节。 */
export class GameSocket {
  private socket?: WebSocket;
  private readonly pending = new Map<string, PendingRequest>();
  private closedByClient = false;
  private authenticated = false;

  constructor(
    private readonly protocol: Protocol,
    private readonly onMessage: (message: ServerMessage) => void,
    private readonly onState: (state: "connecting" | "connected" | "closed", reason?: string) => void,
  ) {}

  async connect(accessToken: string): Promise<ServerMessage> {
    this.close();
    this.closedByClient = false;
    this.onState("connecting");
    const scheme = window.location.protocol === "https:" ? "wss" : "ws";
    const socket = new WebSocket(`${scheme}://${window.location.host}/v1/game/ws`);
    socket.binaryType = "arraybuffer";
    this.socket = socket;

    const auth = new Promise<ServerMessage>((resolve, reject) => {
      const openTimer = window.setTimeout(() => reject(new Error("WebSocket 连接超时")), 8_000);
      socket.onopen = () => {
        window.clearTimeout(openTimer);
        const commandId = createId("auth");
        this.pending.set(commandId, {
          expected: new Set(["ws.auth.response.v1"]), resolve, reject,
          timer: window.setTimeout(() => this.rejectPending(commandId, new Error("认证超时")), 8_000),
        });
        this.send("ws.auth.request.v1", { accessToken }, commandId, "0");
      };
      socket.onerror = () => {
        window.clearTimeout(openTimer);
        reject(new Error("WebSocket 连接失败，请确认 Gateway 已启动"));
      };
    });

    socket.onmessage = (event) => this.receive(event.data);
    socket.onclose = (event) => {
      // 重新认证时旧连接的 close 事件可能稍后到达；不得把新连接误判为断线。
      if (socket !== this.socket) return;
      this.socket = undefined;
      this.authenticated = false;
      this.rejectAll(new Error(event.reason || "WebSocket 已关闭"));
      this.onState("closed", this.closedByClient ? undefined : event.reason || "连接断开");
    };
    const result = await auth;
    const authenticated = result.payload.authenticated === true;
    if (!authenticated) {
      this.close();
      throw new Error(String(result.payload.errorCode || "认证失败"));
    }
    this.authenticated = true;
    this.onState("connected");
    return result;
  }

  request(
    messageType: string,
    body: JsonRecord,
    expectedResponse: string,
    actorId: string,
    commandId = createId("cmd"),
  ): Promise<ServerMessage> {
    if (!this.authenticated || this.socket?.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error("游戏连接未就绪"));
    }
    return new Promise((resolve, reject) => {
      this.pending.set(commandId, {
        expected: new Set([expectedResponse]), resolve, reject,
        timer: window.setTimeout(() => this.rejectPending(commandId, new Error("请求超时")), 10_000),
      });
      try {
        this.send(messageType, body, commandId, actorId);
      } catch (error) {
        this.rejectPending(commandId, asError(error));
      }
    });
  }

  close(): void {
    this.closedByClient = true;
    this.authenticated = false;
    this.rejectAll(new Error("客户端已断开"));
    const current = this.socket;
    this.socket = undefined;
    current?.close(1000, "client closed");
    this.onState("closed");
  }

  private send(messageType: string, body: JsonRecord, commandId: string, actorId: string): void {
    const payloadType = payloadTypes[messageType];
    if (!payloadType) throw new Error(`未知消息类型：${messageType}`);
    const frame = this.protocol.encodeEnvelope({
      schemaVersion: 1,
      messageType,
      correlationId: createId("corr"),
      commandId,
      actorId,
      sentAtMs: String(Date.now()),
      payload: this.protocol.encode(payloadType, body),
    });
    // protobufjs 在浏览器返回 Uint8Array；切成精确 ArrayBuffer 避免把底层缓冲区的无关字节发出。
    this.socket?.send(frame.buffer.slice(frame.byteOffset, frame.byteOffset + frame.byteLength) as ArrayBuffer);
  }

  private receive(frame: unknown): void {
    if (!(frame instanceof ArrayBuffer)) return;
    try {
      const envelope = this.protocol.decodeEnvelope(frame);
      const messageType = String(envelope.messageType || "");
      const payloadType = payloadTypes[messageType];
      if (!payloadType || !envelope.payload) throw new Error(`无法处理消息类型：${messageType}`);
      const message: ServerMessage = {
        messageType,
        correlationId: String(envelope.correlationId || ""),
        commandId: String(envelope.commandId || ""),
        actorId: String(envelope.actorId || "0"),
        payload: this.protocol.decode(payloadType, envelope.payload),
      };
      const pending = this.pending.get(message.commandId);
      if (messageType === "error.response.v1" && pending) {
        const code = String(message.payload.errorCode || "服务器拒绝请求");
        this.rejectPending(message.commandId,
          new RequestError(code, message.payload.retryable === true));
      } else if (pending?.expected.has(messageType)) {
        window.clearTimeout(pending.timer);
        this.pending.delete(message.commandId);
        pending.resolve(message);
      }
      this.onMessage(message);
    } catch (error) {
      this.onState("closed", `协议解码失败：${asError(error).message}`);
    }
  }

  private rejectPending(commandId: string, error: Error): void {
    const pending = this.pending.get(commandId);
    if (!pending) return;
    window.clearTimeout(pending.timer);
    this.pending.delete(commandId);
    pending.reject(error);
  }

  private rejectAll(error: Error): void {
    for (const commandId of [...this.pending.keys()]) this.rejectPending(commandId, error);
  }
}

export function createId(prefix: string): string {
  return `${prefix}-${crypto.randomUUID().replaceAll("-", "")}`;
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
