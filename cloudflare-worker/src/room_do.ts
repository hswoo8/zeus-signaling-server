import { clientVersion, policyFor } from "./settings";
import {
  bearer,
  metadata,
  capacity,
  clean,
  compatibility,
  err,
  grace,
  json,
  mmStub,
  modeOf,
  peersCompatible,
  publicPlayer,
  queryFields,
  save,
  send,
  size,
  slots,
  uid,
  wsState,
} from "./protocol";
import type {
  Counts,
  Env,
  Fields,
  Packet,
  Room,
  Seat,
  Session,
} from "./protocol";

type Occupancy = {
  code: string;
  humans: number;
  retryAt?: number;
  delayMs?: number;
};
type Totals = { bytesIn: number; bytesOut: number; matches: number };
const gameplay = new Set([
  "game_state",
  "game_state_hp",
  "game_skill",
  "game_damage",
  "game_emote",
  "game_hit_claim",
  "game_damage_confirm",
  "game_latency_probe",
  "game_latency_ack",
]);
const controls = new Set([
  "offer",
  "answer",
  "ice_candidate",
  "selection_update",
  "game_ready",
  "game_start_failed",
  "game_transport_ready",
  "game_countdown_sync",
  "game_pause",
  "game_resume",
  "rematch",
  "rematch_request",
  "rematch_cancel",
  "rematch_decline",
  "rematch_reselect",
  "rematch_ready",
  "rematch_accept",
]);
const checked = new Set([
  "create_room",
  "join_room",
  "selection_update",
  "game_start",
  "game_ready",
  "get_room_list",
  "lobby_presence",
  "ping_check",
  "rematch_ready",
]);
const finite = (v: unknown) => typeof v === "number" && Number.isFinite(v);

function validBattle(p: Packet) {
  switch (p.type) {
    case "game_state":
      return finite(p.x) && finite(p.y) && Number.isInteger(p.hp);
    case "game_state_hp":
      return Number.isInteger(p.hp);
    case "game_damage":
      return finite(p.amount);
    case "game_skill":
    case "game_emote":
      return typeof p.id === "string" && p.id.length > 0;
    default:
      return true;
  }
}

export class RoomDO {
  protected rooms = new Map<string, Room>();
  protected totals: Totals;
  constructor(
    protected ctx: DurableObjectState,
    protected env: Env,
  ) {
    for (const [, room] of ctx.storage.kv.list<Room>({ prefix: "room:" }))
      this.rooms.set(room.code, room);
    this.totals = ctx.storage.kv.get<Totals>("totals") ?? {
      bytesIn: 0,
      bytesOut: 0,
      matches: 0,
    };
  }
  protected get sockets() {
    return this.ctx
      .getWebSockets()
      .filter((ws) => ws.readyState === WebSocket.OPEN);
  }
  protected counts(): Counts {
    const rooms = [...this.rooms.values()];
    const active = rooms.filter((r) => r.started && !r.ended);
    return {
      connections:
        this.sockets.filter((ws) => !wsState(ws).transferred).length +
        rooms.reduce(
          (n, r) =>
            n + r.seats.filter((p) => !p.isBot && p.until !== null).length,
          0,
        ),
      rooms: rooms.length,
      waitingRooms: rooms.length - active.length,
      activeMatches: active.length,
      matchSlots: rooms.filter(
        (r) => r.seats.filter((s) => !s.isBot).length >= 2,
      ).length,
      activeRelayMatches: active.filter((r) => r.networkMode === "relay")
        .length,
      activeP2pMatches: active.filter((r) => r.networkMode !== "relay").length,
    };
  }
  protected storeRoom(room: Room) {
    this.rooms.set(room.code, room);
    this.ctx.storage.kv.put("room:" + room.code, room);
  }
  protected countedMatch() {
    this.totals.matches++;
    this.ctx.storage.kv.put("totals", this.totals);
  }
  protected stats() {
    const sum = { ...this.totals };
    for (const ws of this.sockets) {
      const s = wsState(ws);
      sum.bytesIn += s.bytesIn;
      sum.bytesOut += s.bytesOut;
    }
    return sum;
  }
  protected participants(code: string) {
    return this.sockets.filter((ws) => wsState(ws).code === code);
  }
  protected broadcast(code: string, packet: Packet, except?: WebSocket) {
    for (const peer of this.participants(code))
      if (peer !== except) send(peer, packet);
  }
  protected upgrade(request: Request, attach: Partial<Session> = {}) {
    const [client, ws] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(ws);
    save(ws, {
      id: uid(),
      country: request.headers.get("X-Pool-Country") ?? "XX",
      meta: queryFields(new URL(request.url)),
      bytesIn: 0,
      bytesOut: 0,
      ...attach,
    });
    const protocols = request.headers
      .get("Sec-WebSocket-Protocol")
      ?.split(",")
      .map((s) => s.trim());
    const headers = protocols?.includes("beerrock.v1")
      ? { "Sec-WebSocket-Protocol": "beerrock.v1" }
      : undefined;
    return {
      ws,
      response: new Response(null, { status: 101, webSocket: client, headers }),
    };
  }
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname === "/init" && request.method === "POST") {
      const room: Room = await request.json();
      if (!this.rooms.has(room.code)) {
        this.storeRoom(room);
        this.countedMatch();
        await this.schedule();
      }
      return json({ ok: true });
    }
    const room = this.rooms.get(url.searchParams.get("room") ?? "");
    if (!room || url.pathname !== "/ws")
      return json({ code: "room_not_found" }, 404);
    const token = bearer(request);
    const seat = room.seats.find((p) => !p.isBot && p.token === token);
    const rawPolicy = request.headers.get("X-Room-Policy");
    const seatVersion = seat?.appVersion ?? clientVersion(room.version, 1);
    if (rawPolicy) {
      const p = JSON.parse(decodeURIComponent(rawPolicy));
      const explicitVersion = clientVersion(queryFields(url), seatVersion);
      const policy = policyFor(
        p,
        Math.min(explicitVersion, seatVersion),
        "multiplayer",
      );
      if (
        !policy.multiplayerAllowed &&
        !(seat?.joinedOnce && room.started && !room.ended)
      )
        return json({ ...policy, code: "UPDATE_REQUIRED" }, 426);
    }
    if (!seat || seat.until === null || seat.until <= Date.now())
      return json({ code: "invalid_or_occupied_seat" }, 403);
    if (room.country !== request.headers.get("X-Pool-Country"))
      return json({ code: "wrong_country" }, 403);
    seat.until = null;
    seat.joinedOnce = true;
    this.storeRoom(room);
    const { ws, response } = this.upgrade(request, {
      code: room.code,
      playerId: seat.playerId,
      meta: { ...room.version, clientVersionCode: seatVersion },
    });
    this.joined(ws, room, seat, "room_joined");
    this.broadcast(
      room.code,
      {
        type: "guest_joined",
        playerId: seat.playerId,
        networkMode: room.networkMode,
      },
      ws,
    );
    await this.schedule();
    return response;
  }
  protected joined(ws: WebSocket, room: Room, seat: Seat, type: string) {
    send(ws, {
      type,
      code: room.code,
      networkMode: room.networkMode,
      playerId: seat.playerId,
      hostId: room.hostId,
      resumeToken: seat.token,
      arenaId: room.arenaId,
      matchMode: "friendly",
      matchId: room.matchId || undefined,
      roundId: room.round || undefined,
    });
  }
  protected attach(ws: WebSocket, room: Room, seat: Seat, type: string) {
    const s = wsState(ws);
    s.code = room.code;
    s.playerId = seat.playerId;
    delete s.queue;
    save(ws, s);
    seat.until = null;
    this.storeRoom(room);
    this.joined(ws, room, seat, type);
  }
  protected newSeat(p: Fields, host: boolean): Seat {
    return {
      playerId: uid(),
      nickname: clean(host ? p.hostNickname : p.guestNickname, "Player"),
      characterId: clean(host ? p.hostCharacterId : p.guestCharacterId, "ZEUS"),
      isBot: false,
      token: uid(),
      until: null,
    };
  }
  protected compatibleRoom(room: Room, meta: Fields) {
    return peersCompatible(room.version, meta);
  }
  protected async roundIssue(versions: number[]): Promise<string | null> {
    const response = await mmStub(this.env).fetch(
      "https://internal/round-admission",
      {
        method: "POST",
        body: JSON.stringify(versions),
      },
    );
    if (!response.ok) return "server_busy";
    return (await response.json<{ issue: string | null }>()).issue;
  }
  protected list(ws: WebSocket) {
    const s = wsState(ws);
    const rooms = [...this.rooms.values()].filter(
      (r) =>
        !r.quick &&
        r.country === s.country &&
        r.code !== s.code &&
        !r.started &&
        r.seats.length < slots(r.mode) &&
        this.compatibleRoom(r, s.meta),
    );
    const hosts = new Map(
      this.sockets.map((sock) => {
        const a = wsState(sock);
        return [a.playerId, a] as const;
      }),
    );
    rooms.sort(
      (a, b) => Number(b.region === s.region) - Number(a.region === s.region),
    );
    send(ws, {
      type: "room_list",
      rooms: rooms.map((r) => {
        const host = hosts.get(r.hostId);
        const pingMs =
          host?.rtt !== undefined && s.rtt !== undefined
            ? Math.round(host.rtt + s.rtt)
            : -1;
        const jitterMs =
          host?.jitter === undefined || s.jitter === undefined
            ? undefined
            : Math.round(host.jitter + s.jitter);
        const quality =
          pingMs < 0
            ? "unknown"
            : pingMs <= 120 && (jitterMs ?? 0) <= 35
              ? "good"
              : pingMs <= 180 && (jitterMs ?? 0) <= 60
                ? "casual"
                : "poor";
        return {
          code: r.code,
          hostNickname: r.seats[0].nickname,
          hostCharacterId: r.seats[0].characterId,
          hostRating: 1000,
          pingMs,
          jitterMs,
          quality,
          region: r.region,
          arenaId: r.arenaId,
          networkMode: r.networkMode,
          matchmaking: r.matchmaking,
        };
      }),
    });
  }
  protected lobbyChanged() {
    const sockets = this.sockets;
    for (const ws of sockets) {
      const s = wsState(ws);
      if (s.list) this.list(ws);
      if (!s.presence) continue;
      const rooms = [...this.rooms.values()].filter(
        (r) =>
          !r.quick &&
          r.country === s.country &&
          !r.started &&
          r.seats.length < slots(r.mode),
      );
      send(ws, {
        type: "population_updated",
        poolId: this.env.SERVER_POOL_ID,
        lobbyUsers: sockets.filter(
          (w) => wsState(w).country === s.country && wsState(w).presence,
        ).length,
        friendlySearching: rooms.filter((r) => r.matchmaking).length,
        rankedSearching: 0,
        availableFriendlyRooms: rooms.length,
      });
    }
  }
  protected acceptManual(ws: WebSocket, p: Packet, meta: Fields) {
    const s = wsState(ws);
    if (s.code || s.queue) return send(ws, err("already_in_room"));
    const cap = capacity(this.env, this.counts(), undefined, true);
    if (p.matchMode === "ranked") return send(ws, err("ranked_unavailable"));
    const mode = p.mode === undefined ? "1v1" : p.mode;
    if (!modeOf(mode)) return send(ws, err("invalid_mode"));
    const net =
      p.networkMode === "relay" || p.networkMode === "p2p"
        ? p.networkMode
        : "auto";
    let room =
      p.type === "join_room" ? this.rooms.get(String(p.code)) : undefined;
    if (p.type === "create_room" && p.matchmaking === true)
      room = [...this.rooms.values()].find(
        (r) =>
          !r.quick &&
          r.matchmaking &&
          !r.started &&
          r.networkMode === net &&
          r.mode === mode &&
          r.country === s.country &&
          r.seats.length < slots(mode) &&
          this.compatibleRoom(r, meta),
      );
    if (room || p.type === "join_room") {
      if (!room || room.quick || room.country !== s.country)
        return send(ws, err("room_not_found"));
      if (room.started || room.seats.length >= slots(room.mode))
        return send(ws, err("room_full"));
      if (!this.compatibleRoom(room, meta))
        return send(ws, err("update_required"));
      if (
        (!cap.canJoinRoom && room.seats.length < 2) ||
        this.env.MAINTENANCE_MODE === "true"
      )
        return send(ws, {
          ...err(cap.code, cap.message),
          retryAfterSec: cap.retryAfterSec,
        });
      const seat = this.newSeat(p, false);
      seat.appVersion = clientVersion(meta, 1);
      room.seats.push(seat);
      this.attach(ws, room, seat, "room_joined");
      this.broadcast(
        room.code,
        {
          type: "guest_joined",
          playerId: seat.playerId,
          networkMode: room.networkMode,
        },
        ws,
      );
    } else {
      if (!cap.canCreateRoom)
        return send(ws, {
          ...err(cap.code, cap.message),
          retryAfterSec: cap.retryAfterSec,
        });
      const start = crypto.getRandomValues(new Uint32Array(1))[0] % 9000;
      let n = 0;
      while (n < 9000 && this.rooms.has(String(1000 + ((start + n) % 9000))))
        n++;
      if (n === 9000) return send(ws, err("server_busy"));
      const seat = this.newSeat(p, true);
      seat.appVersion = clientVersion(meta, 1);
      room = {
        code: String(1000 + ((start + n) % 9000)),
        mode,
        networkMode: net,
        country: s.country,
        seats: [seat],
        hostId: seat.playerId,
        quick: false,
        matchSeed: 0,
        matchId: "",
        round: 0,
        started: false,
        ended: false,
        matchmaking: p.matchmaking === true,
        arenaId: clean(p.arenaId, "CLASSIC_OLYMPUS"),
        region: clean(p.region, "global"),
        version: meta,
        accepted: [],
      };
      this.attach(ws, room, seat, "room_created");
    }
    this.lobbyChanged();
  }
  protected removeSeat(room: Room, id: string) {
    room.seats = room.seats.filter((s) => s.playerId !== id);
    const humans = room.seats.filter((s) => !s.isBot);
    if (!humans.length) {
      this.rooms.delete(room.code);
      this.ctx.storage.kv.delete("room:" + room.code);
    } else {
      if (id === room.hostId) {
        room.hostId = humans[0].playerId;
        this.broadcast(room.code, {
          type: "host_migrated",
          code: room.code,
          hostId: room.hostId,
          networkMode: room.networkMode,
        });
      }
      if (!room.quick && humans.length === 1) {
        room.started = false;
        room.ended = false;
        room.matchId = "";
        room.accepted = [];
      }
      this.storeRoom(room);
      this.broadcast(room.code, {
        type: "peer_disconnected",
        senderId: id,
        hostId: room.hostId,
      });
    }
    if (room.quick)
      this.ctx.storage.kv.put("sync", {
        code: room.code,
        humans: humans.length,
      });
  }
  protected deadlines(): number[] {
    const due: number[] = [];
    for (const room of this.rooms.values()) {
      if (room.check) due.push(room.check.deadline);
      for (const seat of room.seats)
        if (!seat.isBot && seat.until !== null) due.push(seat.until);
    }
    const sync = this.ctx.storage.kv.get<Occupancy>("sync");
    if (sync) due.push(sync.retryAt ?? Date.now());
    return due;
  }
  protected async schedule() {
    const due = this.deadlines();
    const current = await this.ctx.storage.getAlarm();
    if (due.length) {
      const target = Math.min(...due);
      if (current !== target) await this.ctx.storage.setAlarm(target);
    } else if (current !== null) await this.ctx.storage.deleteAlarm();
  }
  private decideP2p(room: Room) {
    const check = room.check!;
    const loser =
      check.acks.length === 1
        ? room.seats.find((p) => !check.acks.includes(p.playerId))
        : undefined;
    for (const ws of this.participants(room.code)) {
      const s = wsState(ws);
      const lost = s.playerId === loser?.playerId;
      send(ws, {
        type: "match_result",
        matchId: room.matchId,
        roundId: room.round,
        serverConfirmed: true,
        outcome: loser ? (lost ? "loss" : "win") : "draw",
        finishReason: loser
          ? lost
            ? "local_disconnect"
            : "remote_disconnect"
          : "network_unresolved",
      });
      send(ws, {
        type: "p2p_failure_decided",
        checkId: check.id,
        matchId: room.matchId,
        outcome: loser ? "loss" : "draw",
        loserRole: loser
          ? loser.playerId === room.hostId
            ? "host"
            : "guest"
          : null,
      });
      const updated = wsState(ws);
      delete updated.code;
      delete updated.playerId;
      save(ws, updated);
    }
    this.rooms.delete(room.code);
    this.ctx.storage.kv.delete("room:" + room.code);
    this.lobbyChanged();
  }
  protected expire() {
    for (const r of this.rooms.values())
      if (r.check && r.check.deadline <= Date.now()) this.decideP2p(r);
    let changed = false;
    for (const room of this.rooms.values()) {
      for (const seat of [...room.seats]) {
        if (!seat.isBot && seat.until !== null && seat.until <= Date.now()) {
          this.removeSeat(room, seat.playerId);
          changed = true;
        }
      }
    }
    if (changed) this.lobbyChanged();
  }
  async alarm() {
    await this.ctx.blockConcurrencyWhile(async () => {
      this.expire();
      const sync = this.ctx.storage.kv.get<Occupancy>("sync");
      if (sync && (sync.retryAt ?? 0) <= Date.now()) {
        try {
          const response = await mmStub(this.env).fetch(
            "https://internal/occupancy",
            {
              method: "POST",
              body: JSON.stringify({
                ...sync,
                totals: !sync.humans ? this.stats() : undefined,
              }),
            },
          );
          if (!response.ok)
            throw Error("Room occupancy acknowledgement failed");
        } catch {
          // Retain the latest snapshot and retry without resetting connected peers.
          const delayMs = Math.min(60000, (sync.delayMs ?? 500) * 2);
          this.ctx.storage.kv.put("sync", {
            ...sync,
            delayMs,
            retryAt: Date.now() + delayMs,
          });
          await this.schedule();
          return;
        }
        this.ctx.storage.kv.delete("sync");
        if (!this.rooms.size) {
          console.log(
            "quick_room_closed",
            JSON.stringify({ code: sync.code, ...this.stats() }),
          );
          await this.ctx.storage.deleteAll();
        }
      }
      await this.schedule();
    });
  }
  async webSocketMessage(ws: WebSocket, raw: string | ArrayBuffer) {
    if (typeof raw !== "string") {
      ws.close(1003, "text JSON only");
      return;
    }
    const bytes = size(raw);
    if (bytes > 2048) {
      ws.close(1009, "2 KiB maximum");
      return;
    }
    const s = wsState(ws);
    if (s.transferred || ws.readyState !== WebSocket.OPEN) return;
    s.bytesIn += bytes;
    save(ws, s);
    let p: Packet;
    try {
      p = JSON.parse(raw);
    } catch {
      return;
    }
    if (!p || typeof p.type !== "string") return;
    const room = s.code ? this.rooms.get(s.code) : undefined;
    const newRound =
      room &&
      (!room.started || room.ended) &&
      (p.type === "game_start" ||
        [
          "rematch_ready",
          "rematch_accept",
          "rematch_request",
          "rematch_reselect",
        ].includes(p.type));
    if (newRound) {
      return this.ctx.blockConcurrencyWhile(async () => {
        const versions = room.seats
          .filter((seat) => !seat.isBot)
          .map((seat) => seat.appVersion ?? clientVersion(room.version, 1));
        const issue = await this.roundIssue(versions);
        if (issue) return send(ws, err(issue));
        await this.packet(ws, p);
      });
    }
    await this.packet(ws, p);
  }
  protected async packet(ws: WebSocket, p: Packet) {
    const s = wsState(ws);
    const room = s.code ? this.rooms.get(s.code) : undefined;
    const meta = metadata({ ...s.meta, ...p });
    if (checked.has(p.type)) {
      const issue = compatibility(this.env, meta, room?.quick);
      if (issue) return send(ws, issue);
      if (room && !peersCompatible(room.version, meta))
        return send(ws, err("update_required"));
      s.meta = meta;
      if (typeof p.region === "string") s.region = clean(p.region, "global");
      save(ws, s);
    }
    switch (p.type) {
      case "ping":
        return send(ws, { ...p, type: "pong" });
      case "ping_check": {
        if (typeof p.rttMs === "number" && p.rttMs >= 0 && p.rttMs <= 60000) {
          if (s.rtt !== undefined)
            s.jitter =
              (s.jitter ?? 0) * 0.75 + Math.abs(p.rttMs - s.rtt) * 0.25;
          s.rtt = s.rtt === undefined ? p.rttMs : s.rtt * 0.75 + p.rttMs * 0.25;
          save(ws, s);
        }
        return send(ws, {
          type: "ping_check_ack",
          clientTime: p.clientTime,
          serverTime: Date.now(),
        });
      }
      case "get_room_list":
        s.list = true;
        save(ws, s);
        return this.list(ws);
      case "lobby_presence":
        s.presence = p.active === true;
        save(ws, s);
        return this.lobbyChanged();
      case "create_room":
      case "join_room":
        return this.acceptManual(ws, p, s.meta);
      case "reconnect_room": {
        const r = this.rooms.get(String(p.code));
        const seat = r?.seats.find(
          (v) => !v.isBot && v.token === p.resumeToken,
        );
        if (
          s.code ||
          s.queue ||
          !r ||
          r.quick ||
          r.country !== s.country ||
          !seat ||
          seat.until === null ||
          seat.until <= Date.now()
        )
          return send(ws, err("invalid_or_occupied_seat"));
        const version = seat.appVersion ?? clientVersion(r.version, 1);
        if (!r.started || r.ended) {
          const issue = await this.roundIssue([version]);
          if (issue) return send(ws, err(issue));
        }
        s.meta = { ...r.version, clientVersionCode: version };
        save(ws, s);
        this.attach(ws, r, seat, "room_joined");
        this.broadcast(
          r.code,
          { type: "peer_reconnected", senderId: seat.playerId },
          ws,
        );
        await this.schedule();
        return;
      }
      case "leave_room":
        if (room && s.playerId) {
          this.removeSeat(room, s.playerId);
          delete s.code;
          delete s.playerId;
          save(ws, s);
          send(ws, { type: "room_left", code: room.code });
          if (room.quick) {
            this.retire(ws);
            ws.close(1000, "room left");
          } else this.lobbyChanged();
          await this.schedule();
        }
        return;
    }
    if (!room || !s.playerId) return;
    const payload: Packet = { ...p, senderId: s.playerId };
    if (p.type === "game_start") {
      if (
        s.playerId !== room.hostId ||
        room.seats.filter((v) => !v.isBot && v.until === null).length < 2
      )
        return;
      if (this.env.MAINTENANCE_MODE === "true" && (!room.started || room.ended))
        return send(ws, err("server_maintenance"));
      const transport = room.networkMode === "relay" ? "relay" : "p2p";
      if (p.activeTransport !== undefined && p.activeTransport !== transport)
        return send(ws, err("transport_mismatch"));
      if (
        room.ended &&
        room.seats.some(
          (seat) => !seat.isBot && !room.accepted.includes(seat.playerId),
        )
      )
        return send(ws, err("rematch_not_ready"));
      if (!room.started || room.ended) {
        room.ready = [];
        delete room.battleStartAtMs;
        delete room.check;
        room.matchId = "PVP-" + uid();
        room.round++;
        room.started = true;
        room.ended = false;
        room.accepted = [];
        this.storeRoom(room);
        this.countedMatch();
      }
      send(ws, {
        type: "match_assigned",
        matchId: room.matchId,
        matchSequence: room.round,
      });
      return this.broadcast(
        room.code,
        {
          ...payload,
          activeTransport: transport,
          matchId: room.matchId,
          matchSequence: room.round,
        },
        ws,
      );
    }
    if (p.roundId !== undefined && room.round && p.roundId !== room.round)
      return;
    if (
      room.round > 1 &&
      p.roundId === undefined &&
      (gameplay.has(p.type) || p.type === "game_over")
    )
      return;
    if (p.type === "p2p_failure_report" || p.type === "p2p_failure_ack") {
      if (
        !room.started ||
        room.ended ||
        room.mode !== "1v1" ||
        room.networkMode === "relay"
      )
        return send(ws, err("p2p_failure_check_unavailable"));
      if (p.type === "p2p_failure_report") {
        room.check ??= { id: uid(), deadline: Date.now() + 3000, acks: [] };
        this.storeRoom(room);
        this.broadcast(room.code, {
          type: "p2p_failure_check",
          matchId: room.matchId,
          roundId: room.round,
          checkId: room.check.id,
          serverTimeMs: Date.now(),
          deadlineAtMs: room.check.deadline,
        });
      } else if (
        room.check &&
        room.check.id === p.checkId &&
        Date.now() < room.check.deadline
      ) {
        if (!room.check.acks.includes(s.playerId))
          room.check.acks.push(s.playerId);
        if (room.check.acks.length === 2) this.decideP2p(room);
        else this.storeRoom(room);
      }
      await this.schedule();
      return;
    }
    if (gameplay.has(p.type)) {
      if (p.actorId !== undefined && p.actorId !== s.playerId) {
        const bot = room.seats.find(
          (seat) => seat.isBot && seat.playerId === p.actorId,
        );
        if (!bot || s.playerId !== room.hostId) return;
      }
      if (room.networkMode !== "relay" || room.ended || !validBattle(p)) return;
      return this.broadcast(room.code, payload, ws);
    }
    if (p.type === "game_over") {
      if (!room.started || room.ended) return;
      this.broadcast(room.code, { ...payload, matchId: room.matchId }, ws);
      if (room.mode === "1v1") {
        const reported = ["win", "loss", "draw"].includes(String(p.outcome))
          ? p.outcome
          : p.hp === 0 || p.reason === "local_forfeit"
            ? "loss"
            : "win";
        for (const peer of this.participants(room.code)) {
          const local = peer === ws;
          const outcome =
            local || reported === "draw"
              ? reported
              : reported === "win"
                ? "loss"
                : "win";
          const reason = String(p.reason ?? "normal");
          const finishReason = local
            ? reason
            : reason.replace(/^(local|remote)_/, (_, r) =>
                r === "local" ? "remote_" : "local_",
              );
          send(peer, {
            type: "match_result",
            matchId: room.matchId,
            roundId: room.round,
            outcome,
            finishReason,
            localHp: local ? p.hp : p.remoteHp,
            remoteHp: local ? p.remoteHp : p.hp,
            serverConfirmed: true,
          });
        }
      }
      if (
        room.mode === "1v1" ||
        (s.playerId === room.hostId && p.final === true)
      ) {
        room.ended = true;
        delete room.check;
        this.storeRoom(room);
      }
      return;
    }
    if (!controls.has(p.type)) return;
    if (p.type === "game_countdown_sync") payload.matchId = room.matchId;
    if (p.type === "rematch_cancel" || p.type === "rematch_decline") {
      room.accepted = [];
      this.storeRoom(room);
    }
    if (
      [
        "rematch_accept",
        "rematch_request",
        "rematch_reselect",
        "rematch_ready",
      ].includes(p.type) &&
      room.ended
    ) {
      if (!room.accepted.includes(s.playerId)) room.accepted.push(s.playerId);
      this.storeRoom(room);
    }
    this.broadcast(room.code, payload, ws);
    if (p.type === "game_ready" && room.started && s.playerId !== room.hostId) {
      room.ready ??= [];
      if (!room.ready.includes(s.playerId)) room.ready.push(s.playerId);
      if (
        room.seats.every(
          (seat) =>
            seat.isBot ||
            seat.playerId === room.hostId ||
            room.ready!.includes(seat.playerId),
        )
      ) {
        const now = Date.now();
        room.battleStartAtMs ??= now + 4500;
        this.broadcast(room.code, {
          type: "game_countdown_sync",
          matchId: room.matchId,
          matchSequence: room.round,
          arenaId: room.arenaId,
          serverTimeMs: now,
          battleStartAtMs: room.battleStartAtMs,
          countdownDelayMs: Math.max(0, room.battleStartAtMs - now),
        });
      }
      this.storeRoom(room);
    }
  }
  private retire(ws: WebSocket) {
    const s = wsState(ws);
    this.totals.bytesIn += s.bytesIn;
    this.totals.bytesOut += s.bytesOut;
    this.ctx.storage.kv.put("totals", this.totals);
    save(ws, {
      ...s,
      id: "",
      bytesIn: 0,
      bytesOut: 0,
      queue: undefined,
      presence: false,
      list: false,
    });
  }
  protected async disconnect(ws: WebSocket) {
    const s = wsState(ws);
    if (!s || s.id === "") return;
    const room = s.code ? this.rooms.get(s.code) : undefined;
    const seat = room?.seats.find((v) => v.playerId === s.playerId);
    if (room && seat && seat.until === null) {
      seat.until = Date.now() + grace(this.env);
      this.storeRoom(room);
      this.broadcast(
        room.code,
        {
          type: "peer_reconnecting",
          senderId: seat.playerId,
          deadlineAtMs: seat.until,
        },
        ws,
      );
    }
    this.retire(ws);
    this.lobbyChanged();
    await this.schedule();
  }
  async webSocketClose(ws: WebSocket) {
    ws.close();
    await this.disconnect(ws);
  }
  async webSocketError(ws: WebSocket) {
    ws.close(1011, "socket error");
    await this.disconnect(ws);
  }
}
