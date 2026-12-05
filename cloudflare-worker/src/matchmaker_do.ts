import { PoolSettings, clientVersion, policyFor, readFields } from "./settings";
import { RoomDO } from "./room_do";
import {
  bearer,
  metadata,
  capacity,
  clean,
  compatibility,
  err,
  grace,
  json,
  modeOf,
  peersCompatible,
  positive,
  uuidFormat,
  publicPlayer,
  queryFields,
  roomStub,
  roster,
  save,
  send,
  slots,
  uid,
  wsState,
} from "./protocol";
import type { Counts, Env, Fields, Packet, Player, Room } from "./protocol";

type Assignment = {
  room: Room;
  recipients: { socketId: string; playerId: string }[];
  retryAt: number;
  expires: number;
};
type Lease = { humans: number; pending?: Assignment };
const seed = () => crypto.getRandomValues(new Uint32Array(1))[0];

export class MatchmakerDO extends RoomDO {
  private settings: PoolSettings;
  private leases: Map<string, Lease>;
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, { ...env });
    this.settings = new PoolSettings(ctx.storage, this.env);
    this.leases = new Map(
      [...ctx.storage.kv.list<Lease>({ prefix: "lease:" })].map(([k, v]) => [
        k.slice(6),
        v,
      ]),
    );
  }
  protected override counts(): Counts {
    const c = super.counts();
    for (const lease of this.leases.values()) {
      // Lobby sockets still waiting for a retried allocation already count as connections.
      if (!lease.pending) c.connections += lease.humans;
      c.rooms++;
      c.activeMatches++;
      c.matchSlots++;
      c.activeRelayMatches++;
    }
    return c;
  }
  private lease(id: string, value?: Lease) {
    if (value) {
      this.leases.set(id, value);
      this.ctx.storage.kv.put("lease:" + id, value);
    } else {
      this.leases.delete(id);
      this.ctx.storage.kv.delete("lease:" + id);
    }
  }
  private cohort(version: number) {
    return policyFor(this.settings.policy, version).legacyQueueOnly
      ? version
      : 0;
  }
  protected override compatibleRoom(room: Room, meta: Fields) {
    return (
      super.compatibleRoom(room, meta) &&
      this.cohort(clientVersion(room.version, 1)) ===
        this.cohort(clientVersion(meta, 1))
    );
  }
  protected override roundIssue(versions: number[]) {
    const issue = this.roundDecision(versions);
    return Promise.resolve(issue);
  }
  private roundDecision(versions: number[]) {
    if (this.settings.config.maintenance) return "server_maintenance";
    if (
      versions.some(
        (v) => !policyFor(this.settings.policy, v).multiplayerAllowed,
      ) ||
      new Set(versions.map((v) => this.cohort(v))).size > 1
    )
      return "UPDATE_REQUIRED";
    return null;
  }
  override async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/admin/"))
      return this.settings.admin(request, url.pathname.slice(7));
    if (url.pathname === "/app-policy" || url.pathname === "/route")
      return this.settings.discovery(request, url);
    if (url.pathname === "/round-admission" && request.method === "POST")
      return json({
        issue: this.roundDecision(await request.json<number[]>()),
      });
    if (url.pathname === "/occupancy" && request.method === "POST") {
      const { code, humans, totals } = await request.json<{
        code: string;
        humans: number;
        totals?: { bytesIn: number; bytesOut: number; matches: number };
      }>();
      if (this.leases.has(code)) {
        this.lease(code, humans ? { humans } : undefined);
        if (!humans && totals) {
          this.totals.bytesIn += totals.bytesIn;
          this.totals.bytesOut += totals.bytesOut;
          this.totals.matches += Math.max(0, totals.matches - 1);
          this.ctx.storage.kv.put("totals", this.totals);
        }
      }
      return json({ ok: true });
    }
    let f = queryFields(url);
    if (
      url.pathname === "/match" &&
      request.method === "POST" &&
      request.body !== null
    ) {
      const body = await readFields(request);
      if (body instanceof Response) return body;
      f = { ...f, ...metadata(body) };
    }
    const version = clientVersion(f, 1);
    if (!(version > 0)) return json({ code: "invalid_version" }, 400);
    const policy = policyFor(this.settings.policy, version, "multiplayer");
    const blocked = () => json({ ...policy, code: "UPDATE_REQUIRED" }, 426);
    const hasTuple = [
      "balanceVersion",
      "protocolVersion",
      "rulesetVersion",
    ].some((k) => k in f);
    const channel = f.analyticsChannel ?? f.channel;
    const wrongChannel =
      channel !== undefined &&
      !this.settings.channels.includes(String(channel));
    const isCapacity = url.pathname === "/capacity";
    const cap = capacity(
      this.env,
      this.counts(),
      hasTuple || wrongChannel || (isCapacity && Object.keys(f).length)
        ? f
        : undefined,
    );
    const queueDepth = this.sockets.filter((ws) => wsState(ws).queue).length;
    if (isCapacity) {
      if (
        !policy.multiplayerAllowed &&
        (hasTuple ||
          f.clientVersionCode !== undefined ||
          f.appVersionCode !== undefined)
      )
        return json({
          ...cap,
          status: "update_required",
          code: "UPDATE_REQUIRED",
          canConnect: false,
          canCreateRoom: false,
          canJoinRoom: false,
          canAcceptMatchmaking: false,
          policy,
        });
      return json({
        ...cap,
        canAcceptMatchmaking:
          cap.canAcceptMatchmaking &&
          queueDepth < this.settings.config.maxQueueSize,
        queueDepth,
        maxQueueSize: this.settings.config.maxQueueSize,
        counters: this.stats(),
      });
    }
    if (wrongChannel) return json(cap, 403);
    const upgrade =
      request.method === "GET" &&
      request.headers.get("Upgrade")?.toLowerCase() === "websocket";
    const id = url.searchParams.get("room");
    if (upgrade && id && uuidFormat.test(id) && bearer(request)) {
      // A reserved seat can finish an active round. The room validates its token and recorded version.
      const headers = new Headers(request.headers);
      headers.set(
        "X-Room-Policy",
        encodeURIComponent(JSON.stringify(this.settings.policy)),
      );
      url.pathname = "/ws";
      return roomStub(this.env, id).fetch(url.toString(), { headers });
    }
    if (upgrade && url.searchParams.has("resumeRoom")) {
      const room = this.rooms.get(url.searchParams.get("resumeRoom")!);
      const seat = room?.seats.find(
        (p) => !p.isBot && p.token === bearer(request),
      );
      if (
        !room ||
        !seat ||
        seat.until === null ||
        seat.until <= Date.now() ||
        room.country !== request.headers.get("X-Pool-Country")
      )
        return policy.multiplayerAllowed
          ? json({ code: "invalid_or_occupied_seat" }, 403)
          : blocked();
      const seatVersion = seat.appVersion ?? clientVersion(room.version, 1);
      const held = policyFor(this.settings.policy, seatVersion, "multiplayer");
      if (!held.multiplayerAllowed && (!room.started || room.ended))
        return json({ ...held, code: "UPDATE_REQUIRED" }, 426);
      const { ws, response } = this.upgrade(request, {
        meta: { ...room.version, clientVersionCode: seatVersion },
      });
      this.attach(ws, room, seat, "room_joined");
      this.broadcast(
        room.code,
        { type: "peer_reconnected", senderId: seat.playerId },
        ws,
      );
      await this.schedule();
      return response;
    }
    if (!policy.multiplayerAllowed) return blocked();
    if (!upgrade && url.pathname === "/ws")
      return new Response("WebSocket upgrade required", {
        status: 426,
        headers: { Upgrade: "websocket" },
      });
    if (!cap.canConnect)
      return json(
        cap,
        cap.code === "update_required" || cap.code === "wrong_environment"
          ? 403
          : 503,
      );
    if (!upgrade && url.pathname === "/match") {
      if (
        !cap.canAcceptMatchmaking ||
        queueDepth >= this.settings.config.maxQueueSize
      )
        return json({ code: "server_busy", policy }, 503);
      return json({
        mode: "ffa3",
        slots: 3,
        wsPath: "/match",
        aiBackfillMs: this.settings.config.aiBackfillMs,
        policy,
      });
    }
    if (id) {
      if (uuidFormat.test(id))
        return json({ code: "invalid_or_occupied_seat" }, 403);
      const room = this.rooms.get(id);
      if (!room || room.country !== request.headers.get("X-Pool-Country"))
        return json({ code: "room_not_found" }, 404);
      const meta = {
        protocolVersion: 1,
        balanceVersion: 1,
        rulesetVersion: 1,
        channel: this.env.SERVER_CHANNEL,
        ...f,
        clientVersionCode: version,
      };
      if (compatibility(this.env, meta) || !this.compatibleRoom(room, meta))
        return json({ code: "update_required" }, 403);
      if (room.started || room.seats.length >= slots(room.mode))
        return json({ code: "room_full" }, 409);
      if (!cap.canJoinRoom) return json(cap, 503);
      const { ws, response } = this.upgrade(request, { meta });
      this.acceptManual(
        ws,
        {
          type: "join_room",
          code: id,
          guestNickname: url.searchParams.get("nickname"),
        },
        meta,
      );
      return response;
    }
    return this.upgrade(request).response;
  }
  protected override deadlines() {
    const due = super.deadlines();
    for (const ws of this.sockets) {
      const queue = wsState(ws).queue;
      if (queue) due.push(queue.due);
    }
    for (const l of this.leases.values())
      if (l.pending) due.push(l.pending.retryAt);
    return due;
  }
  private ready(
    ws: WebSocket,
    mode: string,
    players: Player[],
    matchSeed: number,
    matchId: string,
    extra: Fields = {},
  ) {
    const s = wsState(ws);
    const playerId = s.id;
    delete s.queue;
    s.transferred = true;
    save(ws, s);
    send(ws, {
      type: "match_ready",
      mode,
      matchId,
      matchSeed,
      roundId: 1,
      playerId,
      hostId: players[0].playerId,
      players: players.map(publicPlayer),
      transport:
        players.filter((p) => !p.isBot).length === 1 ? "local_ai" : "relay",
      ...extra,
    });
    ws.close(1000, "match assigned");
  }
  private async deliver(id: string, lease: Lease) {
    const a = lease.pending!;
    if (Date.now() >= a.expires) {
      for (const ws of this.sockets)
        if (a.recipients.some((r) => r.socketId === wsState(ws).id))
          send(ws, err("match_allocation_expired"));
      this.lease(id);
      return;
    }
    try {
      const res = await roomStub(this.env, id).fetch("https://internal/init", {
        method: "POST",
        body: JSON.stringify(a.room),
      });
      if (!res.ok) throw Error("Room initialization failed");
    } catch {
      a.retryAt = Date.now() + 500;
      this.lease(id, lease);
      return;
    }
    const sockets = new Map(this.sockets.map((ws) => [wsState(ws).id, ws]));
    for (const r of a.recipients) {
      const ws = sockets.get(r.socketId);
      if (!ws || wsState(ws).transferred) continue;
      const seat = a.room.seats.find((p) => p.playerId === r.playerId)!;
      this.ready(
        ws,
        a.room.mode,
        a.room.seats,
        a.room.matchSeed,
        a.room.matchId,
        {
          roomId: id,
          relayPath: "/ws?room=" + id,
          seatToken: seat.token,
        },
      );
    }
    this.lease(id, { humans: lease.humans });
    this.countedMatch();
  }
  private async dispatch(group: WebSocket[]) {
    const entries = group.map((ws) => wsState(ws));
    const q = entries[0].queue!;
    const matchSeed = seed();
    const matchId = "PVP-" + uid();
    const players = roster(
      q.mode,
      entries.map((s) => s.queue!.player),
      matchSeed,
    );
    if (group.length === 1) {
      this.countedMatch();
      return this.ready(group[0], q.mode, players, matchSeed, matchId);
    }
    const cap = capacity(this.env, this.counts(), undefined, true);
    if (!cap.canCreateRoom || !cap.canJoinRoom) {
      for (const ws of group) {
        const s = wsState(ws);
        delete s.queue;
        save(ws, s);
        send(ws, {
          ...err(cap.code, cap.message),
          retryAfterSec: cap.retryAfterSec,
        });
      }
      return;
    }
    const id = uid();
    const expires = Date.now() + grace(this.env);
    const room: Room = {
      code: id,
      mode: q.mode,
      country: entries[0].country,
      networkMode: "relay",
      seats: players.map((p, i) => ({
        appVersion: p.isBot ? undefined : clientVersion(entries[i].meta, 1),
        ...p,
        token: p.isBot ? "" : uid(),
        until: p.isBot ? null : expires,
      })),
      hostId: players[0].playerId,
      quick: true,
      matchSeed,
      matchId,
      round: 1,
      started: true,
      ended: false,
      matchmaking: false,
      arenaId: "CLASSIC_OLYMPUS",
      region: "global",
      version: entries[0].meta,
      accepted: [],
    };
    const lease: Lease = {
      humans: entries.length,
      pending: {
        room,
        expires,
        retryAt: Date.now() + 500,
        recipients: entries.map((s) => ({ socketId: s.id, playerId: s.id })),
      },
    };
    this.lease(id, lease);
    for (const ws of group) {
      const s = wsState(ws);
      delete s.queue;
      save(ws, s);
    }
    await this.schedule();
    await this.deliver(id, lease);
  }
  private async pump() {
    for (const [id, lease] of this.leases)
      if (lease.pending && lease.pending.retryAt <= Date.now())
        await this.deliver(id, lease);
    const pending = this.sockets
      .filter((ws) => {
        const s = wsState(ws);
        if (!s.queue) return false;
        const issue = this.roundDecision([clientVersion(s.meta, 1)]);
        if (issue) {
          delete s.queue;
          save(ws, s);
          send(ws, err(issue));
          return false;
        }
        // Pre-C2 queue attachments may still contain an explicit public mode and the old group key.
        if (s.queue.mode !== "ffa3") {
          s.queue.mode = "ffa3";
          s.queue.group = this.groupKey(s.country, s.meta);
          save(ws, s);
        }
        return true;
      })
      .sort((a, b) => wsState(a).queue!.order - wsState(b).queue!.order);
    while (pending.length) {
      const first = pending.shift()!;
      const q = wsState(first).queue!;
      const group = [first];
      for (let i = 0; i < pending.length && group.length < slots(q.mode);) {
        const s = wsState(pending[i]);
        if (
          s.queue!.group === q.group &&
          this.cohort(clientVersion(s.meta, 1)) ===
            this.cohort(clientVersion(wsState(first).meta, 1)) &&
          group.every((w) => peersCompatible(wsState(w).meta, s.meta))
        )
          group.push(...pending.splice(i, 1));
        else i++;
      }
      if (group.length === slots(q.mode) || Date.now() >= q.due)
        await this.dispatch(group);
    }
    await this.schedule();
  }
  private groupKey(country: string, meta: Fields) {
    return [
      country,
      "ffa3",
      meta.protocolVersion,
      meta.rulesetVersion,
      meta.balanceVersion,
    ].join("/");
  }
  protected override async packet(ws: WebSocket, p: Packet) {
    if (p.type !== "quick_match_join" && p.type !== "quick_match_cancel") {
      if (
        ["create_room", "join_room", "reconnect_room"].includes(p.type) &&
        [...this.leases.values()].some((l) =>
          l.pending?.recipients.some((r) => r.socketId === wsState(ws).id),
        )
      )
        return send(ws, err("already_in_room"));
      if (p.type === "create_room" || p.type === "join_room") {
        const v = clientVersion(metadata({ ...wsState(ws).meta, ...p }), 1);
        if (!policyFor(this.settings.policy, v).multiplayerAllowed)
          return send(ws, err("UPDATE_REQUIRED"));
      }
      return super.packet(ws, p);
    }
    await this.ctx.blockConcurrencyWhile(async () => {
      const s = wsState(ws);
      if (
        s.code ||
        s.transferred ||
        [...this.leases.values()].some((l) =>
          l.pending?.recipients.some((r) => r.socketId === s.id),
        )
      )
        return send(ws, err("already_in_room"));
      if (p.type === "quick_match_cancel") {
        delete s.queue;
        save(ws, s);
        send(ws, { type: "quick_match_cancelled" });
        return this.schedule();
      }
      if (
        (p.mode !== undefined && !modeOf(p.mode)) ||
        typeof p.characterId !== "string" ||
        !p.characterId.trim() ||
        typeof p.nickname !== "string" ||
        !p.nickname.trim()
      )
        return send(ws, err("invalid_quick_match"));
      if (s.queue)
        return send(ws, {
          type: "quick_match_queued",
          mode: s.queue.mode,
          deadlineAtMs: s.queue.due,
        });
      const meta = metadata({ ...s.meta, ...p });
      if (
        !policyFor(this.settings.policy, clientVersion(meta, 1))
          .multiplayerAllowed
      )
        return send(ws, err("UPDATE_REQUIRED"));
      const issue = compatibility(this.env, meta, true);
      if (issue) return send(ws, issue);
      if (this.env.MAINTENANCE_MODE === "true")
        return send(ws, err("server_maintenance"));
      await this.pump();
      if (
        this.sockets.filter((w) => wsState(w).queue).length >=
        this.settings.config.maxQueueSize
      )
        return send(ws, err("queue_full"));
      const due = Date.now() + positive(this.env.AI_BACKFILL_TIMEOUT_MS, 5000);
      const order = (this.ctx.storage.kv.get<number>("queue-order") ?? 0) + 1;
      this.ctx.storage.kv.put("queue-order", order);
      s.meta = {
        clientVersionCode: meta.clientVersionCode ?? meta.appVersionCode ?? 1,
        protocolVersion: meta.protocolVersion,
        balanceVersion: meta.balanceVersion ?? 1,
        rulesetVersion: meta.rulesetVersion ?? 1,
        minAppVersionCode: meta.minAppVersionCode ?? 1,
        minBalanceVersion: meta.minBalanceVersion ?? 1,
        minProtocolVersion: meta.minProtocolVersion ?? 1,
        channel:
          meta.analyticsChannel ?? meta.channel ?? this.env.SERVER_CHANNEL,
      };
      s.queue = {
        mode: "ffa3",
        due,
        order,
        group: this.groupKey(s.country, s.meta),
        player: {
          playerId: s.id,
          nickname: clean(p.nickname, "Player", 20),
          characterId: clean(p.characterId, "ZEUS"),
          isBot: false,
        },
      };
      save(ws, s);
      send(ws, { type: "quick_match_queued", mode: "ffa3", deadlineAtMs: due });
      await this.pump();
    });
  }
  override async alarm() {
    await this.ctx.blockConcurrencyWhile(async () => {
      this.expire();
      await this.pump();
    });
  }
}
