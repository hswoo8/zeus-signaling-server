import { integer, json, positive, tuple } from "./protocol";
import type { Env, Fields } from "./protocol";

const names = ["blue", "green", "canary"] as const;
type Slot = {
  name: (typeof names)[number];
  poolId: string;
  channels: string[];
  protocolVersion?: number;
  rulesetVersion?: number;
  minBalanceVersion?: number;
  maxBalanceVersion?: number;
  minVersion: number;
  maxVersion: number | null;
  active: boolean;
  weight: number;
  wsBaseUrl: string | null;
  httpBaseUrl: string | null;
};
type Policy = {
  latestVersion: number;
  minVersion: number;
  enabled: boolean;
  availableAtIso: string | null;
  graceHours: number;
  storeUrl: string | null;
};
function configDefaults(env: Env) {
  return {
    maxQueueSize: positive(env.MAX_CONNECTIONS, 100),
    aiBackfillMs: positive(env.AI_BACKFILL_TIMEOUT_MS, 5000),
    maxConnections: positive(env.MAX_CONNECTIONS, 100),
    maxActiveRooms: positive(env.MAX_ACTIVE_ROOMS, 40),
    maxActiveMatches: positive(env.MAX_ACTIVE_MATCHES, 40),
    maintenance: env.MAINTENANCE_MODE === "true",
  };
}
type Config = ReturnType<typeof configDefaults>;
const object = (v: unknown): v is Fields =>
  !!v && typeof v === "object" && !Array.isArray(v);
// Public route and authenticated settings documents are small; bound both fixed and streamed bodies.
export async function readFields(request: Request): Promise<Fields | Response> {
  const limit = 16384;
  const tooLarge = () => json({ code: "body_too_large" }, 413);
  if (Number(request.headers.get("Content-Length")) > limit) return tooLarge();
  const reader = request.body?.getReader();
  if (!reader) return json({ code: "invalid_json" }, 400);
  let bytes = 0,
    raw = "";
  const decoder = new TextDecoder();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > limit) {
        await reader.cancel();
        return tooLarge();
      }
      raw += decoder.decode(value, { stream: true });
    }
    const body: unknown = JSON.parse(raw + decoder.decode());
    if (object(body)) return body;
  } catch {
    /* Malformed JSON or disconnected request. */
  }
  return json({ code: "invalid_json" }, 400);
}
const whole = (v: unknown, min = 1, max = 2147483647): v is number =>
  typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max;
function only(v: Fields, example: object) {
  return Object.keys(v).every((k) => Object.hasOwn(example, k));
}
function safeUrl(value: unknown, protocol: string, base = true) {
  if (typeof value !== "string" || value.length > 2048) return false;
  try {
    const url = new URL(value);
    return (
      url.protocol === protocol &&
      !!url.hostname &&
      !url.username &&
      !url.password &&
      !url.hash &&
      (!base || !url.search)
    );
  } catch {
    return false;
  }
}
export function clientVersion(fields: Fields, fallback?: number) {
  return integer(
    fields.clientVersion ??
      fields.clientVersionCode ??
      fields.appVersionCode ??
      fields.versionCode ??
      fallback,
  );
}
export function policyFor(
  p: Policy,
  version: number,
  scope = "app",
  now = Date.now(),
) {
  const start =
    p.enabled && p.availableAtIso ? Date.parse(p.availableAtIso) : null;
  const cutoff = start === null ? null : start + p.graceHours * 3600000;
  let status: "ok" | "soft_update" | "multiplayer_grace" | "hard_update" = "ok";
  if (version < p.latestVersion) status = "soft_update";
  if (
    version < p.minVersion &&
    start !== null &&
    cutoff !== null &&
    now >= start
  )
    status = now < cutoff ? "multiplayer_grace" : "hard_update";
  const policy =
    status === "hard_update" && scope === "multiplayer"
      ? "force"
      : status === "ok"
        ? "none"
        : "soft";
  return {
    status,
    code: "ok",
    policy,
    scope,
    soloAllowed: true,
    multiplayerAllowed: status !== "hard_update",
    legacyQueueOnly: status === "multiplayer_grace",
    currentVersionCode: version,
    latestVersionCode: p.latestVersion,
    targetVersionCode: p.minVersion,
    minSupportedVersionCode:
      scope === "multiplayer" && cutoff !== null && now >= cutoff
        ? p.minVersion
        : 1,
    availableAtIso: p.availableAtIso,
    graceHours: p.graceHours,
    graceUntilIso: cutoff === null ? null : new Date(cutoff).toISOString(),
    storeUrl: p.storeUrl,
  };
}

export class PoolSettings {
  config: Config;
  policy: Policy;
  routes: Slot[];
  readonly channels: string[];
  constructor(
    private storage: DurableObjectStorage,
    private env: Env,
  ) {
    this.channels = env.SERVER_ALLOWED_CHANNELS.split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const sql = storage.sql;
    sql.exec(
      "CREATE TABLE IF NOT EXISTS server_config (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL)",
    );
    sql.exec(
      "CREATE TABLE IF NOT EXISTS app_policy (id INTEGER PRIMARY KEY CHECK(id=1), data TEXT NOT NULL)",
    );
    sql.exec(
      "CREATE TABLE IF NOT EXISTS route_slots (name TEXT PRIMARY KEY, data TEXT NOT NULL)",
    );
    const config = sql
      .exec("SELECT data FROM server_config WHERE id=1")
      .toArray()[0];
    const policy = sql
      .exec("SELECT data FROM app_policy WHERE id=1")
      .toArray()[0];
    this.config = config
      ? JSON.parse(String(config.data))
      : configDefaults(env);
    this.policy = policy
      ? JSON.parse(String(policy.data))
      : {
          latestVersion: 1,
          minVersion: 1,
          enabled: false,
          availableAtIso: null,
          graceHours: 48,
          storeUrl: null,
        };
    const rows = sql
      .exec("SELECT data FROM route_slots ORDER BY rowid")
      .toArray();
    this.routes = rows.length
      ? rows.map((r) => JSON.parse(String(r.data)))
      : names.map((name) => ({
          name,
          poolId: name === "blue" ? env.SERVER_POOL_ID : name,
          channels: this.channels,
          minVersion: tuple(env).requiredVersionCode,
          maxVersion: null,
          wsBaseUrl: null,
          httpBaseUrl: null,
          active: name === "blue",
          weight: name === "blue" ? 100 : 0,
        }));
    this.applyConfig();
  }
  private applyConfig() {
    const c = this.config;
    Object.assign(this.env, {
      AI_BACKFILL_TIMEOUT_MS: String(c.aiBackfillMs),
      MAX_CONNECTIONS: String(c.maxConnections),
      MAX_ACTIVE_ROOMS: String(c.maxActiveRooms),
      MAX_ACTIVE_MATCHES: String(c.maxActiveMatches),
      MAINTENANCE_MODE: String(c.maintenance),
    });
  }
  private validSlot(s: unknown): s is Slot {
    if (
      !object(s) ||
      !only(s, {
        ...this.routes[0],
        protocolVersion: 1,
        rulesetVersion: 1,
        minBalanceVersion: 1,
        maxBalanceVersion: 1,
      })
    )
      return false;
    const t = tuple(this.env);
    const minBalance = s.minBalanceVersion ?? t.requiredBalanceVersion;
    const maxBalance = s.maxBalanceVersion ?? t.maxBalanceVersion;
    if (
      !whole(minBalance) ||
      !whole(maxBalance, minBalance) ||
      (s.protocolVersion !== undefined && !whole(s.protocolVersion)) ||
      (s.rulesetVersion !== undefined && !whole(s.rulesetVersion)) ||
      s.minBalanceVersion === null ||
      s.maxBalanceVersion === null
    )
      return false;
    return (
      names.some((n) => n === s.name) &&
      typeof s.poolId === "string" &&
      /^[a-zA-Z0-9_-]{1,48}$/.test(s.poolId) &&
      Array.isArray(s.channels) &&
      s.channels.length > 0 &&
      s.channels.every((c) => this.channels.includes(c)) &&
      whole(s.minVersion) &&
      (s.maxVersion === null || whole(s.maxVersion, s.minVersion)) &&
      typeof s.active === "boolean" &&
      whole(s.weight, 0, 10000) &&
      ((s.wsBaseUrl === null && s.httpBaseUrl === null) ||
        (safeUrl(s.wsBaseUrl, "wss:") && safeUrl(s.httpBaseUrl, "https:")))
    );
  }
  async admin(request: Request, resource: string) {
    const sql = this.storage.sql;
    if (request.method === "PUT") {
      const patch = await readFields(request);
      if (patch instanceof Response) return patch;
      const invalid = () => json({ code: "invalid_" + resource }, 400);
      if (resource === "routes") {
        const slots = patch.slots;
        if (
          !only(patch, { slots: 1 }) ||
          !Array.isArray(slots) ||
          slots.length !== 3 ||
          !slots.every((s) => this.validSlot(s)) ||
          new Set(slots.map((s) => s.name)).size !== 3
        )
          return invalid();
        this.storage.transactionSync(() => {
          for (const s of slots)
            sql.exec(
              "INSERT OR REPLACE INTO route_slots VALUES (?,?)",
              s.name,
              JSON.stringify(s),
            );
        });
        this.routes = slots;
      } else if (resource === "policy") {
        const p = { ...this.policy, ...patch };
        if (
          !only(patch, this.policy) ||
          !whole(p.minVersion) ||
          !whole(p.latestVersion, p.minVersion) ||
          !whole(p.graceHours, 24, 48) ||
          typeof p.enabled !== "boolean" ||
          (p.storeUrl !== null && !safeUrl(p.storeUrl, "https:", false)) ||
          (p.enabled && p.availableAtIso === null) ||
          (p.availableAtIso !== null &&
            (typeof p.availableAtIso !== "string" ||
              !/^\d{4}-\d\d-\d\dT.*(?:Z|[+-]\d\d:\d\d)$/.test(
                p.availableAtIso,
              ) ||
              !Number.isFinite(Date.parse(p.availableAtIso)) ||
              Date.parse(p.availableAtIso) > Date.now()))
        )
          return invalid();
        sql.exec(
          "INSERT OR REPLACE INTO app_policy VALUES (1,?)",
          JSON.stringify(p),
        );
        this.policy = p;
      } else {
        const c = { ...this.config, ...patch };
        if (
          !only(patch, this.config) ||
          typeof c.maintenance !== "boolean" ||
          !whole(c.aiBackfillMs, 1, 3600000) ||
          !whole(c.maxQueueSize) ||
          !whole(c.maxConnections) ||
          !whole(c.maxActiveRooms) ||
          !whole(c.maxActiveMatches)
        )
          return invalid();
        sql.exec(
          "INSERT OR REPLACE INTO server_config VALUES (1,?)",
          JSON.stringify(c),
        );
        this.config = c;
        this.applyConfig();
      }
    }
    return json(
      resource === "routes"
        ? { slots: this.routes }
        : resource === "policy"
          ? this.policy
          : this.config,
    );
  }
  async discovery(request: Request, url: URL) {
    let f: Fields = Object.fromEntries(url.searchParams);
    const legacy = request.method === "POST";
    if (legacy) {
      const body = await readFields(request);
      if (body instanceof Response) return body;
      f = body;
    }
    const channel = String(
      f.channel ?? (legacy ? "" : this.env.SERVER_CHANNEL),
    );
    if (!this.channels.includes(channel))
      return json(
        { status: "wrong_environment", code: "wrong_environment" },
        409,
      );
    const version = clientVersion(f);
    if (!(version > 0)) return json({ code: "invalid_version" }, 400);
    if (f.platform !== undefined && f.platform !== "android")
      return json({ code: "invalid_platform" }, 400);
    if (f.scope !== undefined && f.scope !== "app" && f.scope !== "multiplayer")
      return json({ code: "invalid_scope" }, 400);
    if (url.pathname === "/app-policy")
      return json({
        ...policyFor(this.policy, version, String(f.scope ?? "app")),
        channel: this.env.SERVER_CHANNEL,
      });
    const policy = policyFor(this.policy, version, "multiplayer");
    if (!policy.multiplayerAllowed)
      return json(
        {
          status: "update_required",
          code: legacy ? "update_required" : "UPDATE_REQUIRED",
          message:
            "멀티플레이를 계속하려면 업데이트해주세요. 싱글플레이는 계속 이용할 수 있습니다.",
          scope: "multiplayer",
          requiredVersionCode: this.policy.minVersion,
          targetVersionCode: this.policy.minVersion,
          storeUrl: policy.storeUrl,
          availableAt: policy.availableAtIso,
          enforceAt: policy.graceUntilIso,
          policy,
        },
        legacy ? 200 : 426,
      );
    if (this.config.maintenance)
      return json({
        status: "maintenance",
        code: "server_maintenance",
        retryAfterSec: 10,
        policy,
      });
    const t = tuple(this.env);
    const optionalVersion = (value: unknown) =>
      value === undefined && !legacy ? undefined : integer(value);
    const proto = optionalVersion(f.protocolVersion);
    const rules = optionalVersion(f.rulesetVersion);
    const balance = optionalVersion(f.balanceVersion);
    if (![proto, rules, balance].every((n) => n === undefined || n > 0))
      return json({ code: "missing_version_fields" }, 400);
    const candidates = this.routes.filter(
      (s) =>
        s.active &&
        s.weight > 0 &&
        s.channels.includes(channel) &&
        version >= s.minVersion &&
        (s.maxVersion === null || version <= s.maxVersion) &&
        (proto === undefined ||
          (proto >= (s.protocolVersion ?? t.requiredProtocolVersion) &&
            proto <= (s.protocolVersion ?? t.maxProtocolVersion))) &&
        (rules === undefined ||
          rules === (s.rulesetVersion ?? t.requiredRulesetVersion)) &&
        (balance === undefined ||
          (balance >= (s.minBalanceVersion ?? t.requiredBalanceVersion) &&
            balance <= (s.maxBalanceVersion ?? t.maxBalanceVersion))),
    );
    if (!candidates.length)
      return json(
        {
          status: "update_required",
          code: "no_compatible_pool",
          message: "현재 앱과 호환되는 대전 서버가 없습니다.",
          storeUrl: policy.storeUrl,
          policy,
        },
        legacy ? 200 : 409,
      );
    // Stable proportions within overlapping slots. Clients may send an anonymous installation key.
    const key = String(
      f.clientId ??
        request.headers.get("CF-Connecting-IP") ??
        crypto.randomUUID(),
    );
    let hash = 2166136261;
    for (const char of key)
      hash = Math.imul(hash ^ char.charCodeAt(0), 16777619);
    let bucket = (hash >>> 0) % candidates.reduce((n, s) => n + s.weight, 0);
    let slot = candidates[0];
    for (const candidate of candidates) {
      if (bucket < candidate.weight) {
        slot = candidate;
        break;
      }
      bucket -= candidate.weight;
    }
    const http = slot.httpBaseUrl ?? url.origin;
    const ws = slot.wsBaseUrl ?? url.origin.replace(/^http/, "ws") + "/ws";
    return json({
      status: "available",
      code: "ok",
      slot: slot.name,
      poolId: slot.poolId,
      channel: this.env.SERVER_CHANNEL,
      wsBaseUrl: ws,
      httpBaseUrl: http,
      webSocketUrl: ws,
      statsApiUrl: http,
      protocolVersion:
        proto ?? slot.protocolVersion ?? t.requiredProtocolVersion,
      rulesetVersion: rules ?? slot.rulesetVersion ?? t.requiredRulesetVersion,
      minBalanceVersion: slot.minBalanceVersion ?? t.requiredBalanceVersion,
      maxBalanceVersion: slot.maxBalanceVersion ?? t.maxBalanceVersion,
      cacheTtlSec: 5,
      expiresAtMs: Date.now() + 5000,
      policy,
    });
  }
}
