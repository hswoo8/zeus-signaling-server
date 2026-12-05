export type Mode = "1v1" | "4p_ffa" | "ffa3";
export type Packet = Record<string, unknown> & { type: string };
export type Fields = Record<string, unknown>;
export type Env = {
  ADMIN_TOKEN?: string;
  MATCHMAKER: DurableObjectNamespace;
  ROOMS: DurableObjectNamespace;
  SERVER_POOL_ID: string;
  SERVER_CHANNEL: string;
  SERVER_ALLOWED_CHANNELS: string;
  MULTIPLAYER_MIN_APP_VERSION_CODE: string;
  MULTIPLAYER_MIN_PROTOCOL_VERSION: string;
  MULTIPLAYER_MAX_PROTOCOL_VERSION: string;
  MULTIPLAYER_RULESET_VERSION: string;
  MULTIPLAYER_MIN_BALANCE_VERSION: string;
  MULTIPLAYER_MAX_BALANCE_VERSION: string;
  AI_BACKFILL_TIMEOUT_MS: string;
  RECONNECT_GRACE_MS: string;
  MAX_CONNECTIONS: string;
  MAX_ACTIVE_ROOMS: string;
  MAX_ACTIVE_MATCHES: string;
  CAPACITY_BUSY_RATIO: string;
  CAPACITY_RETRY_AFTER_SEC: string;
  MAINTENANCE_MODE: string;
};
export type Player = {
  playerId: string;
  nickname: string;
  characterId: string;
  isBot: boolean;
};
export type Seat = Player & {
  appVersion?: number;
  joinedOnce?: boolean;
  token: string;
  until: number | null;
};
export type QueueEntry = {
  mode: Mode;
  player: Player;
  due: number;
  order: number;
  group: string;
};
export type Session = {
  id: string;
  country: string;
  meta: Fields;
  code?: string;
  playerId?: string;
  rtt?: number;
  jitter?: number;
  region?: string;
  queue?: QueueEntry;
  presence?: boolean;
  list?: boolean;
  transferred?: boolean;
  bytesIn: number;
  bytesOut: number;
};
export type Room = {
  code: string;
  mode: Mode;
  networkMode: "auto" | "relay" | "p2p";
  country: string;
  seats: Seat[];
  hostId: string;
  quick: boolean;
  matchSeed: number;
  matchId: string;
  round: number;
  started: boolean;
  ended: boolean;
  matchmaking: boolean;
  arenaId: string;
  region: string;
  version: Fields;
  accepted: string[];
  ready?: string[];
  battleStartAtMs?: number;
  check?: { id: string; deadline: number; acks: string[] };
};
export type Counts = {
  connections: number;
  rooms: number;
  waitingRooms: number;
  activeMatches: number;
  matchSlots: number;
  activeRelayMatches: number;
  activeP2pMatches: number;
};
export const slots = (mode: Mode) =>
  mode === "1v1" ? 2 : mode === "ffa3" ? 3 : 4;
export const modeOf = (value: unknown): value is Mode =>
  value === "1v1" || value === "4p_ffa" || value === "ffa3";
export const uid = () => crypto.randomUUID();
export const uuidFormat =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
export const size = (s: string) => new TextEncoder().encode(s).byteLength;
export const integer = (value: unknown): number => {
  if (typeof value === "string" && !/^\d+$/.test(value)) return NaN;
  if (typeof value !== "string" && typeof value !== "number") return NaN;
  const n = Number(value);
  return Number.isSafeInteger(n) && n >= 0 ? n : NaN;
};
export function positive(value: unknown, fallback: number) {
  const n = integer(value);
  return n > 0 ? n : fallback;
}
export const clean = (v: unknown, fallback: string, len = 32) =>
  typeof v === "string" && v.trim()
    ? [...v.trim()].slice(0, len).join("")
    : fallback;
export const wsState = (ws: WebSocket): Session => ws.deserializeAttachment();
export const save = (ws: WebSocket, s: Session) => ws.serializeAttachment(s);
export const mmStub = (env: Env) =>
  env.MATCHMAKER.get(env.MATCHMAKER.idFromName(env.SERVER_POOL_ID));
export const roomStub = (env: Env, code: string) =>
  env.ROOMS.get(env.ROOMS.idFromName(code));
export const json = (body: unknown, status = 200) =>
  Response.json(body, { status, headers: { "Cache-Control": "no-store" } });
export const err = (code: string, message = code): Packet => ({
  type: "error",
  code,
  message,
});
const versionKeys = [
  "clientVersionCode",
  "appVersionCode",
  "protocolVersion",
  "balanceVersion",
  "rulesetVersion",
  "minAppVersionCode",
  "minBalanceVersion",
  "minProtocolVersion",
];
export function metadata(raw: Fields): Fields {
  const f: Fields = {};
  const version = raw.clientVersion ?? raw.versionCode;
  if (version !== undefined) f.clientVersionCode = integer(version);
  for (const key of versionKeys)
    if (raw[key] !== undefined) f[key] = integer(raw[key]);
  for (const key of ["channel", "analyticsChannel"])
    if (raw[key] !== undefined)
      f[key] = typeof raw[key] === "string" ? raw[key].slice(0, 32) : "";
  return f;
}
export const queryFields = (url: URL) =>
  metadata(Object.fromEntries(url.searchParams));
export function bearer(request: Request) {
  return (
    request.headers.get("Authorization")?.replace(/^Bearer /i, "") ??
    request.headers
      .get("Sec-WebSocket-Protocol")
      ?.split(",")
      .map((s) => s.trim())
      .find((s) => s.startsWith("seat."))
      ?.slice(5)
  );
}
export const grace = (env: Env) => positive(env.RECONNECT_GRACE_MS, 15000);
export function send(ws: WebSocket, p: Packet) {
  if (ws.readyState !== WebSocket.OPEN) return;
  const raw = JSON.stringify(p);
  ws.send(raw);
  const s = wsState(ws);
  s.bytesOut += size(raw);
  save(ws, s);
}
export function tuple(env: Env) {
  return {
    requiredVersionCode: positive(env.MULTIPLAYER_MIN_APP_VERSION_CODE, 1),
    requiredProtocolVersion: positive(env.MULTIPLAYER_MIN_PROTOCOL_VERSION, 1),
    maxProtocolVersion: positive(env.MULTIPLAYER_MAX_PROTOCOL_VERSION, 1),
    requiredBalanceVersion: positive(env.MULTIPLAYER_MIN_BALANCE_VERSION, 1),
    maxBalanceVersion: positive(env.MULTIPLAYER_MAX_BALANCE_VERSION, 1),
    requiredRulesetVersion: positive(env.MULTIPLAYER_RULESET_VERSION, 1),
  };
}
export function compatibility(
  env: Env,
  f: Fields,
  quick = false,
): Packet | undefined {
  const t = tuple(env);
  const channel =
    f.analyticsChannel ?? f.channel ?? (quick ? env.SERVER_CHANNEL : "");
  if (
    !env.SERVER_ALLOWED_CHANNELS.split(",")
      .map((s) => s.trim())
      .includes(String(channel))
  )
    return {
      ...err("wrong_environment", "This client belongs to a different pool."),
      ...t,
    };
  const baseline = quick ? 1 : undefined;
  const app = integer(f.clientVersionCode ?? f.appVersionCode ?? baseline);
  const proto = integer(f.protocolVersion);
  const balance = integer(f.balanceVersion ?? baseline);
  const ruleset = integer(f.rulesetVersion ?? baseline);
  if (!(
    app >= t.requiredVersionCode &&
    proto >= t.requiredProtocolVersion &&
    proto <= t.maxProtocolVersion &&
    balance >= t.requiredBalanceVersion &&
    balance <= t.maxBalanceVersion &&
    ruleset === t.requiredRulesetVersion
  ))
    return {
      ...err(
        "update_required",
        "Update the client to enter this multiplayer pool.",
      ),
      ...t,
    };
}
export function peersCompatible(a: Fields, b: Fields) {
  return [
    ["clientVersionCode", "minAppVersionCode"],
    ["protocolVersion", "minProtocolVersion"],
    ["balanceVersion", "minBalanceVersion"],
  ].every(
    ([value, min]) =>
      integer(
        a[value] ??
          (value === "clientVersionCode" ? a.appVersionCode : undefined) ??
          1,
      ) >= integer(b[min] ?? 1) &&
      integer(
        b[value] ??
          (value === "clientVersionCode" ? b.appVersionCode : undefined) ??
          1,
      ) >= integer(a[min] ?? 1),
  );
}
export function capacity(
  env: Env,
  counts: Counts,
  f?: Fields,
  existing = false,
) {
  const limits = {
    connections: positive(env.MAX_CONNECTIONS, 100),
    rooms: positive(env.MAX_ACTIVE_ROOMS, 40),
    activeMatches: positive(env.MAX_ACTIVE_MATCHES, 40),
    busyRatio: Math.min(
      1,
      Math.max(0.01, Number(env.CAPACITY_BUSY_RATIO) || 0.9),
    ),
  };
  function reason(used: number, max: number) {
    if (used >= max) return "full";
    return used >= Math.ceil(max * limits.busyRatio) ? "busy" : "";
  }
  const conn = existing ? "" : reason(counts.connections, limits.connections);
  const create = reason(counts.rooms, limits.rooms);
  const join = reason(counts.matchSlots, limits.activeMatches);
  const issue = f && compatibility(env, f);
  const paused = env.MAINTENANCE_MODE === "true";
  const canConnect = !issue && !paused && !conn;
  const canCreateRoom = !issue && !paused && !create;
  const canJoinRoom = !issue && !paused && !join;
  const unavailable = [conn, create, join];
  const status = issue
    ? issue.code === "wrong_environment"
      ? "wrong_environment"
      : "update_required"
    : paused
      ? "maintenance"
      : unavailable.includes("full")
        ? "full"
        : unavailable.includes("busy")
          ? "busy"
          : "available";
  const code = String(
    issue?.code ??
      (paused
        ? "server_maintenance"
        : status === "available"
          ? "ok"
          : "server_busy"),
  );
  return {
    ok: true,
    service: "beerock-signaling-server",
    status,
    code,
    message: String(
      issue?.message ??
        (paused
          ? "대전 서버 점검 중"
          : status === "available"
            ? "대전 서버 이용 가능"
            : "대전 서버 혼잡"),
    ),
    canConnect,
    canCreateRoom,
    canJoinRoom,
    canAcceptMatchmaking: canConnect && (canCreateRoom || canJoinRoom),
    retryAfterSec:
      issue || status === "available"
        ? 0
        : positive(env.CAPACITY_RETRY_AFTER_SEC, 10),
    counts,
    limits,
    ...tuple(env),
    maxVersionCode: null,
    channel: env.SERVER_CHANNEL,
    poolId: env.SERVER_POOL_ID,
  };
}
export const publicPlayer = ({
  playerId,
  nickname,
  characterId,
  isBot,
}: Player): Player => ({ playerId, nickname, characterId, isBot });
export function roster(mode: Mode, humans: Player[], seed: number): Player[] {
  const players = humans.map(publicPlayer);
  const names = [
    "Iris",
    "Atlas",
    "Echo",
    "Niko",
    "Dana",
    "Sol",
    "Mira",
    "Theo",
  ];
  const characters = ["ZEUS", "MAGE"];
  let state = seed >>> 0;
  const next = () =>
    (state = (Math.imul(state, 1664525) + 1013904223) >>> 0) / 4294967296;
  while (players.length < slots(mode)) {
    const name = names.splice(Math.floor(next() * names.length), 1)[0];
    players.push({
      playerId: "bot-" + players.length,
      nickname: "Bot " + name,
      characterId: characters[Math.floor(next() * characters.length)],
      isBot: true,
    });
  }
  return players;
}
