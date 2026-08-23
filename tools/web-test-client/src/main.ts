import "./style.css";
import { Protocol, type JsonRecord } from "./protocol";
import { isRetryableFailure, isTerminalStatus, RequestError } from "./polling-policy";
import { createId, GameSocket, type ServerMessage } from "./ws-client";

interface Session {
  accessToken?: string;
  refreshToken?: string;
  playerId?: string;
  worldId?: string;
}

const session: Session = {};
const notice = byId<HTMLParagraphElement>("notice");
const logNode = byId<HTMLOListElement>("log");
let polling: Polling;
let socket: GameSocket;

void start();

async function start(): Promise<void> {
  try {
    const protocol = await Protocol.load();
    polling = new Polling();
    socket = new GameSocket(protocol, handleServerMessage, handleSocketState);
    bindEvents();
    setNotice("本地 Protobuf 契约已加载。请先注册或登录。", "success");
  } catch (error) {
    setNotice(`无法加载 Protobuf 契约：${messageOf(error)}`, "error");
  }
}

function bindEvents(): void {
  byId<HTMLButtonElement>("health-button").addEventListener("click", () => void checkHealth());
  byId<HTMLFormElement>("register-form").addEventListener("submit", (event) => void register(event));
  byId<HTMLFormElement>("login-form").addEventListener("submit", (event) => void login(event));
  byId<HTMLButtonElement>("refresh-button").addEventListener("click", () => void refresh());
  byId<HTMLButtonElement>("logout-button").addEventListener("click", () => void logout());
  byId<HTMLButtonElement>("snapshot-button").addEventListener("click", () => void snapshot());
  byId<HTMLFormElement>("map-form").addEventListener("submit", (event) => void mapView(event));
  byId<HTMLFormElement>("world-build-form").addEventListener("submit", (event) => void worldBuild(event));
  byId<HTMLFormElement>("march-form").addEventListener("submit", (event) => void march(event));
  byId<HTMLButtonElement>("clear-log-button").addEventListener("click", () => logNode.replaceChildren());
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) polling.stop();
  });
  window.addEventListener("beforeunload", () => socket?.close());
}

async function checkHealth(): Promise<void> {
  try {
    const response = await fetch("/health/ready");
    setNotice(response.ok ? "Gateway 已就绪。" : `Gateway 未就绪（HTTP ${response.status}）`, response.ok ? "success" : "error");
  } catch (error) {
    setNotice(`无法连接 Gateway：${messageOf(error)}`, "error");
  }
}

async function register(event: SubmitEvent): Promise<void> {
  event.preventDefault();
  const form = event.currentTarget as HTMLFormElement;
  const accountName = formValue(form, "accountName");
  const password = formValue(form, "password");
  try {
    const data = await http("/v1/accounts/register", "POST", {
      command_id: createId("register"), account_name: accountName, password,
    });
    const registrationId = text(data.registration_id);
    byId("registration-result").textContent = registrationId
      ? `注册已受理，registration_id：${registrationId}`
      : "注册请求已完成，请使用相同凭据登录。";
    setNotice("注册请求成功。", "success");
  } catch (error) {
    setNotice(`注册失败：${messageOf(error)}`, "error");
  }
}

async function login(event: SubmitEvent): Promise<void> {
  event.preventDefault();
  const form = event.currentTarget as HTMLFormElement;
  try {
    const data = await http("/v1/sessions", "POST", {
      command_id: createId("login"), account_name: formValue(form, "accountName"), password: formValue(form, "password"),
    });
    setTokens(data);
    await connectGame();
    form.reset();
    setNotice("登录并完成 WebSocket 认证。", "success");
    await snapshot();
  } catch (error) {
    clearSession();
    setNotice(`登录失败：${messageOf(error)}`, "error");
  }
}

async function refresh(): Promise<void> {
  if (!session.refreshToken) return;
  try {
    const data = await http("/v1/sessions/refresh", "POST", {
      command_id: createId("refresh"), refresh_token: session.refreshToken,
    });
    setTokens(data);
    await connectGame();
    setNotice("会话已刷新并重新认证。", "success");
  } catch (error) {
    clearSession();
    setNotice(`刷新会话失败：${messageOf(error)}`, "error");
  }
}

async function logout(): Promise<void> {
  const refreshToken = session.refreshToken;
  polling.stop();
  socket.close();
  try {
    if (refreshToken) {
      await http("/v1/sessions/current", "DELETE", {
        command_id: createId("logout"), refresh_token: refreshToken,
      });
    }
    setNotice("已退出；令牌只保存在当前页面内存中。", "success");
  } catch (error) {
    setNotice(`本地已断开，但服务端退出请求失败：${messageOf(error)}`, "error");
  } finally {
    clearSession();
  }
}

async function connectGame(): Promise<void> {
  if (!session.accessToken) throw new Error("缺少 access token");
  const result = await socket.connect(session.accessToken);
  session.playerId = text(result.payload.playerId);
  if (!session.playerId || session.playerId === "0") throw new Error("认证响应缺少玩家 ID");
  setGameEnabled(true);
}

async function snapshot(): Promise<void> {
  const response = await request("player.snapshot.request.v1", {}, "player.snapshot.response.v1");
  renderSnapshot(response.payload);
  log("玩家快照已更新", response.commandId);
}

async function upgrade(buildingId: string): Promise<void> {
  try {
    const response = await request("city.building.upgrade.request.v1", { buildingId }, "city.building.upgrade.response.v1");
    renderUpgrade(response.payload);
    log(`城内建筑 ${buildingId} 已提交升级`, response.commandId);
    void snapshot();
  } catch (error) {
    setNotice(`升级失败：${messageOf(error)}`, "error");
  }
}

async function mapView(event: SubmitEvent): Promise<void> {
  event.preventDefault();
  try {
    const form = event.currentTarget as HTMLFormElement;
    const response = await request("map.view.request.v1", {
      worldId: numberValue(form, "worldId"), centerX: numberValue(form, "centerX"),
      centerY: numberValue(form, "centerY"), radius: numberValue(form, "radius"),
    }, "map.view.response.v1");
    renderMap(response.payload);
    log("地图视野已更新", response.commandId);
  } catch (error) {
    setNotice(`地图查询失败：${messageOf(error)}`, "error");
  }
}

async function worldBuild(event: SubmitEvent): Promise<void> {
  event.preventDefault();
  try {
    const form = event.currentTarget as HTMLFormElement;
    const response = await request("world.build.start.request.v1", {
      worldId: requiredWorldId(), x: numberValue(form, "x"), y: numberValue(form, "y"), buildingType: formValue(form, "buildingType"),
    }, "world.build.start.response.v1");
    const building = record(response.payload.building);
    renderObject("world-build-result", "世界建筑", building);
    log("世界建筑已创建，开始轮询状态", response.commandId);
    trackBuilding(building);
  } catch (error) {
    setNotice(`世界建筑失败：${messageOf(error)}`, "error");
  }
}

async function march(event: SubmitEvent): Promise<void> {
  event.preventDefault();
  try {
    const form = event.currentTarget as HTMLFormElement;
    const response = await request("world.march.start.request.v1", {
      troopId: numberValue(form, "troopId"), worldId: requiredWorldId(),
      startX: numberValue(form, "startX"), startY: numberValue(form, "startY"),
      targetX: numberValue(form, "targetX"), targetY: numberValue(form, "targetY"),
    }, "world.march.start.response.v1");
    const result = record(response.payload.march);
    renderObject("march-result", "行军", result);
    log("行军已创建，开始轮询状态", response.commandId);
    trackMarch(result);
  } catch (error) {
    if (error instanceof RequestError && error.code === "troop_origin_mismatch") {
      try {
        await snapshot();
        setNotice("行军起点已变化，已刷新为部队当前位置，请重新提交。", "error");
        return;
      } catch {
        // 快照刷新失败时保留原始稳定错误码，避免把二次失败掩盖成错误起点。
      }
    }
    setNotice(`行军失败：${messageOf(error)}`, "error");
  }
}

async function request(messageType: string, body: JsonRecord, responseType: string): Promise<ServerMessage> {
  const response = await socket.request(messageType, body, responseType, session.playerId || "0");
  return response;
}

function trackBuilding(building: JsonRecord): void {
  const buildingId = text(building.buildingId);
  const taskId = text(building.taskId);
  if (buildingId) polling.run(`building-${buildingId}`, async () => {
    const response = await request("world.build.status.request.v1", { buildingId }, "world.build.status.response.v1");
    const current = record(response.payload.building);
    renderObject("world-build-result", "世界建筑", current);
    return isTerminalStatus(text(current.state));
  });
  if (taskId) trackTask(taskId);
}

function trackMarch(marchData: JsonRecord): void {
  const marchId = text(marchData.marchId);
  const taskId = text(marchData.arrivalTaskId);
  if (marchId) polling.run(`march-${marchId}`, async () => {
    const response = await request("world.march.status.request.v1", { marchId }, "world.march.status.response.v1");
    const current = record(response.payload.march);
    renderObject("march-result", "行军", current);
    const finished = isTerminalStatus(text(current.state));
    if (finished) {
      syncMarchOrigin(current);
      void snapshot().catch((error) =>
        log(`行军完成后刷新快照失败：${messageOf(error)}`));
    }
    return finished;
  });
  if (taskId) trackTask(taskId);
}

function trackTask(taskId: string): void {
  polling.run(`task-${taskId}`, async () => {
    const response = await request("world.task.status.request.v1", { taskId }, "world.task.status.response.v1");
    const task = record(response.payload.task);
    log(`任务 ${taskId}：${text(task.status)}`, response.commandId);
    return isTerminalStatus(text(task.status));
  });
}

function handleServerMessage(message: ServerMessage): void {
  if (message.messageType === "ws.delivery.v1") {
    const eventType = text(message.payload.eventType);
    const eventPayload = record(message.payload.eventPayload);
    log(`durable event ${eventType}：${JSON.stringify(eventPayload)}`, message.commandId);
    if (eventType === "task.changed.v1" || eventType.startsWith("march.")) {
      void snapshot().catch((error) => log(`事件后刷新快照失败：${messageOf(error)}`));
    }
    return;
  }
  if (message.messageType === "error.response.v1") {
    const prefix = message.payload.retryable === true
      ? "服务端可重试错误"
      : "服务端错误";
    log(`${prefix}：${text(message.payload.errorCode)}`, message.commandId);
  }
}

function handleSocketState(state: "connecting" | "connected" | "closed", reason?: string): void {
  const stateNode = byId("connection-state");
  const dot = byId("connection-dot");
  stateNode.textContent = state === "connecting" ? "连接中" : state === "connected" ? "已认证" : "未连接";
  dot.className = `dot ${state === "connected" ? "online" : state === "connecting" ? "connecting" : "offline"}`;
  if (state === "closed") {
    polling.stop();
    setGameEnabled(false);
    if (reason) setNotice(`游戏连接已关闭：${reason}`, "error");
  }
}

function renderSnapshot(data: JsonRecord): void {
  session.playerId = text(data.playerId) || session.playerId;
  session.worldId = text(data.worldId);
  const cityX = text(data.cityX);
  const cityY = text(data.cityY);
  const troops = array(data.troops);
  byId("player-summary").textContent = `${text(data.playerName)} · 玩家 ${session.playerId} · 世界 ${session.worldId} · ${text(data.cityName)} (${cityX}, ${cityY})`;
  fill("map-form", "worldId", session.worldId); fill("map-form", "centerX", cityX); fill("map-form", "centerY", cityY);
  renderResources(array(data.resources));
  renderBuildings(array(data.buildings));
  renderTroops(troops);
  const preferredTroop = troops.find((troop) => text(troop.state) === "idle") || troops[0];
  if (preferredTroop) selectTroop(preferredTroop);
  else {
    fill("march-form", "startX", cityX);
    fill("march-form", "startY", cityY);
  }
}

function renderResources(resources: JsonRecord[]): void {
  renderList("resources", resources.map((item) => `${text(item.resourceType)}：${text(item.amount)} / ${text(item.capacity)}（${text(item.ratePerSecond)}/秒）`));
}

function renderBuildings(buildings: JsonRecord[]): void {
  const target = byId("buildings"); target.replaceChildren();
  if (!buildings.length) return void empty(target);
  for (const building of buildings) {
    const row = document.createElement("div"); row.className = "entity-row";
    row.append(`${text(building.buildingType)} #${text(building.slotNo)} · Lv.${text(building.level)} · ${text(building.state)}`);
    const button = document.createElement("button"); button.textContent = "升级"; button.className = "small";
    button.disabled = text(building.state) !== "idle";
    button.addEventListener("click", () => void upgrade(text(building.buildingId)));
    row.append(button); target.append(row);
  }
}

function renderTroops(troops: JsonRecord[]): void {
  const target = byId("troops"); target.replaceChildren();
  if (!troops.length) return void empty(target);
  for (const troop of troops) {
    const row = document.createElement("div"); row.className = "entity-row";
    row.textContent = `部队 #${text(troop.troopNo)} · ${text(troop.unitCount)} 人 · ${text(troop.state)} · (${text(troop.x)}, ${text(troop.y)})`;
    const button = document.createElement("button"); button.textContent = "填入行军"; button.className = "small";
    button.addEventListener("click", () => selectTroop(troop));
    row.append(button); target.append(row);
  }
}

function selectTroop(troop: JsonRecord): void {
  fill("march-form", "troopId", text(troop.troopId));
  fill("march-form", "startX", text(troop.x));
  fill("march-form", "startY", text(troop.y));
}

function syncMarchOrigin(marchData: JsonRecord): void {
  const path = array(marchData.path);
  const destination = path.at(-1);
  if (!destination) return;
  fill("march-form", "startX", text(destination.x));
  fill("march-form", "startY", text(destination.y));
}

function renderUpgrade(data: JsonRecord): void {
  renderResources(array(data.resources));
  const building = record(data.building);
  log(`建筑状态：${text(building.state)}，任务：${text(building.taskId) || "无"}`);
}

function renderMap(data: JsonRecord): void {
  const tiles = array(data.tiles);
  renderList("map-result", tiles.map((tile) => `(${text(tile.x)}, ${text(tile.y)}) ${text(tile.terrainType)} · ${tile.passable === true ? "可通行" : "不可通行"} · 消耗 ${text(tile.moveCost)}`));
}

function renderObject(targetId: string, title: string, value: JsonRecord): void {
  const pairs = Object.entries(value).filter(([, item]) => !Array.isArray(item) && typeof item !== "object");
  renderList(targetId, pairs.map(([key, item]) => `${title} ${key}：${String(item)}`));
}

function setTokens(data: JsonRecord): void {
  const accessToken = text(data.access_token);
  const refreshToken = text(data.refresh_token);
  if (!accessToken || !refreshToken) throw new Error("登录响应缺少会话令牌");
  session.accessToken = accessToken;
  session.refreshToken = refreshToken;
}

function clearSession(): void {
  polling.stop();
  delete session.accessToken; delete session.refreshToken; delete session.playerId; delete session.worldId;
  setGameEnabled(false);
}

function setGameEnabled(enabled: boolean): void {
  byId<HTMLButtonElement>("snapshot-button").disabled = !enabled;
  byId<HTMLButtonElement>("refresh-button").disabled = !session.refreshToken;
  byId<HTMLButtonElement>("logout-button").disabled = !session.refreshToken;
  for (const formId of ["map-form", "world-build-form", "march-form"]) {
    byId<HTMLFormElement>(formId).querySelector<HTMLButtonElement>("button")!.disabled = !enabled;
  }
}

async function http(path: string, method: string, body: JsonRecord): Promise<JsonRecord> {
  const correlationId = createId("corr");
  const response = await fetch(path, {
    method,
    headers: { "content-type": "application/json", "x-correlation-id": correlationId },
    body: JSON.stringify(body),
  });
  const payload = record(await response.json() as unknown);
  if (payload.ok !== true || !response.ok) {
    const error = record(payload.error);
    throw new Error(`${text(error.code) || `HTTP ${response.status}`}${error.retryable === true ? "（可重试）" : ""}`);
  }
  return record(payload.data);
}

class Polling {
  private readonly jobs = new Map<string, number>();

  run(key: string, query: () => Promise<boolean>): void {
    this.stop(key);
    let attempts = 0;
    const next = async (): Promise<void> => {
      if (document.hidden || !session.playerId || ++attempts > 120) return this.stop(key);
      try {
        if (await query()) return this.stop(key);
        this.jobs.set(key, window.setTimeout(() => void next(), 2_000));
      } catch (error) {
        if (isRetryableFailure(error)) {
          log(`轮询 ${key} 暂时失败，2 秒后重试：${messageOf(error)}`);
          this.jobs.set(key, window.setTimeout(() => void next(), 2_000));
          return;
        }
        log(`停止轮询 ${key}：${messageOf(error)}`);
        this.stop(key);
      }
    };
    void next();
  }

  stop(key?: string): void {
    if (key) {
      const timer = this.jobs.get(key); if (timer !== undefined) window.clearTimeout(timer);
      this.jobs.delete(key); return;
    }
    for (const item of this.jobs.keys()) this.stop(item);
  }
}

function requiredWorldId(): string { if (!session.worldId) throw new Error("请先刷新玩家快照获取世界 ID"); return session.worldId; }
function formValue(form: HTMLFormElement, name: string): string { return String(new FormData(form).get(name) || "").trim(); }
function numberValue(form: HTMLFormElement, name: string): number { const value = Number(formValue(form, name)); if (!Number.isSafeInteger(value) || value < 0) throw new Error(`${name} 必须是非负整数`); return value; }
function fill(formId: string, name: string, value?: string): void { const field = byId<HTMLFormElement>(formId).elements.namedItem(name) as HTMLInputElement | null; if (field && value) field.value = value; }
function record(value: unknown): JsonRecord { return value !== null && typeof value === "object" && !Array.isArray(value) ? value as JsonRecord : {}; }
function array(value: unknown): JsonRecord[] { return Array.isArray(value) ? value.map(record) : []; }
function text(value: unknown): string { return value === undefined || value === null ? "" : String(value); }
function messageOf(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function byId<T extends HTMLElement = HTMLElement>(id: string): T { const element = document.getElementById(id); if (!element) throw new Error(`缺少页面元素：${id}`); return element as T; }
function empty(element: HTMLElement): void { element.textContent = "—"; element.classList.add("empty"); }
function renderList(targetId: string, items: string[]): void { const target = byId(targetId); target.replaceChildren(); if (!items.length) return void empty(target); target.classList.remove("empty"); for (const item of items) { const row = document.createElement("div"); row.textContent = item; target.append(row); } }
function log(content: string, commandId?: string): void { const row = document.createElement("li"); row.textContent = `${new Date().toLocaleTimeString()} ${content}${commandId ? ` · ${commandId}` : ""}`; logNode.prepend(row); while (logNode.children.length > 100) logNode.lastElementChild?.remove(); }
function setNotice(content: string, kind: "success" | "error"): void { notice.textContent = content; notice.className = `notice ${kind}`; }
