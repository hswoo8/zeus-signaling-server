import assert from "node:assert/strict";
import test from "node:test";
import { meta, join, setup, enter, eventually, match } from "./harness.mjs";

test("HTTP and WebSocket version gates, private endpoints, and maintenance", async (t) => {
  const { server, connect } = await setup(t);
  const health = await (await server.fetch("/health")).json();
  assert.equal(health.runtime, "cloudflare-workers");
  assert.equal(health.protocolVersion, 1);
  assert.equal((await server.fetch("/ws")).status, 426);
  assert.equal((await server.fetch("/init", { method: "POST" })).status, 405);
  assert.equal((await server.fetch("/occupancy")).status, 404);
  const q = new URLSearchParams({
    ...meta,
    channel: "dev",
    protocolVersion: "2",
  });
  const blocked = await (await server.fetch("/capacity?" + q)).json();
  assert.equal(blocked.status, "update_required");
  assert.equal(blocked.canJoinRoom, false);
  const socket = await connect();
  socket.send({ ...join("1v1", "old"), protocolVersion: 2 });
  assert.equal((await socket.take("error")).code, "update_required");
  socket.send({ ...meta, type: "create_room", analyticsChannel: "production" });
  assert.equal((await socket.take("error")).code, "wrong_environment");
  const maintenance = await setup(t, { MAINTENANCE_MODE: "true" });
  assert.equal((await maintenance.snapshot()).status, "maintenance");
  await assert.rejects(maintenance.connect());
});
test("default five-second solo deadline survives matchmaker hibernation; no RoomDO allocation", async (t) => {
  const { connect, handle, snapshot } = await setup(t);
  const c = await connect();
  const start = Date.now();
  c.send(join(undefined, "Only human"));
  const queued = await c.take("quick_match_queued");
  assert.ok(Math.abs(queued.deadlineAtMs - start - 5000) < 500);
  await handle.evictDurableObject("MATCHMAKER", {
    name: "cf-beta-v1",
    webSockets: "hibernate",
  });
  const a = await c.take("match_ready", 7200);
  const arrived = Date.now();
  assert.ok(arrived >= queued.deadlineAtMs);
  assert.equal(a.transport, "local_ai");
  assert.equal(a.mode, "ffa3");
  assert.equal(a.players.length, 3);
  assert.equal(a.players.filter((p) => p.isBot).length, 2);
  assert.equal(a.roomId, undefined);
  assert.deepEqual(await handle.listDurableObjectIds("ROOMS"), []);
  assert.equal((await snapshot()).counters.matches, 1);
  t.diagnostic(
    "Observed queue-to-ready time on local workerd: " +
      (arrived - start) +
      " ms",
  );
});
test("full FFA matches before timeout, survives room hibernation and sends only to other humans", async (t) => {
  const { connect, handle, snapshot } = await setup(t, {
    AI_BACKFILL_TIMEOUT_MS: "3000",
  });
  const start = Date.now();
  const ready = await match(connect, "ffa3", 3);
  assert.ok(Date.now() - start < 3000);
  assert.equal(new Set(ready.map((a) => a.matchId)).size, 1);
  assert.equal(new Set(ready.map((a) => a.seatToken)).size, 3);
  assert.ok(
    ready.every(
      (a) =>
        a.transport === "relay" &&
        a.players.every((p) => !p.isBot && !("token" in p)),
    ),
  );
  const clients = await Promise.all(ready.map((a) => enter(connect, a)));
  for (const c of clients) await c.take("room_joined");
  await assert.rejects(enter(connect, ready[0]));
  await assert.rejects(
    enter(connect, { ...ready[0], seatToken: crypto.randomUUID() }),
  );
  await handle.evictDurableObject("ROOMS", {
    name: ready[0].roomId,
    webSockets: "hibernate",
  });
  clients[0].send({
    type: "game_skill",
    id: "lightning_bolt",
    roundId: 1,
    senderId: "spoof",
  });
  for (const c of clients.slice(1))
    assert.equal((await c.take("game_skill")).senderId, ready[0].playerId);
  assert.ok(!clients[0].packets.some((p) => p.type === "game_skill"));
  for (const c of clients) c.send({ type: "leave_room" });
  await eventually(async () => (await snapshot()).counts.rooms === 0);
});
test("partial FFA fills bots, reserves human seats, resumes on token, and reclaims expired seats", async (t) => {
  const { connect, snapshot } = await setup(t, {
    AI_BACKFILL_TIMEOUT_MS: "250",
    RECONNECT_GRACE_MS: "850",
  });
  const ready = await match(connect, "4p_ffa", 2);
  assert.equal(ready[0].players.filter((p) => p.isBot).length, 1);
  assert.equal(ready[0].matchSeed, ready[1].matchSeed);
  const [a, b] = await Promise.all(ready.map((x) => enter(connect, x)));
  a.ws.close();
  await b.take("peer_reconnecting");
  const resumed = await enter(connect, ready[0]);
  assert.equal((await resumed.take("room_joined")).playerId, ready[0].playerId);
  resumed.send({ type: "game_emote", id: "nice", roundId: 1 });
  assert.equal((await b.take("game_emote")).id, "nice");
  const bot = ready[0].players.find((p) => p.isBot);
  const hostIndex = ready.findIndex((x) => x.playerId === x.hostId);
  const [host, guest] = hostIndex === 0 ? [resumed, b] : [b, resumed];
  guest.send({
    type: "game_state",
    actorId: bot.playerId,
    roundId: 1,
    x: 0,
    y: 0,
    hp: 22,
  });
  guest.send({ type: "game_state", roundId: 1, x: 0, y: 0, hp: 88 });
  assert.equal((await host.take("game_state")).hp, 88);
  host.send({
    type: "game_state",
    actorId: bot.playerId,
    roundId: 1,
    x: 0,
    y: 0,
    hp: 42,
  });
  assert.equal((await guest.take("game_state")).actorId, bot.playerId);
  resumed.ws.close();
  await b.take("peer_disconnected");
  await assert.rejects(enter(connect, ready[0]));
  b.ws.close();
  await eventually(async () => (await snapshot()).counts.rooms === 0);
});
test("queue cancel, duplicate join, disconnect and legacy public aliases share one FFA queue", async (t) => {
  const { connect } = await setup(t, { AI_BACKFILL_TIMEOUT_MS: "320" });
  const c = await connect(),
    other = await connect(),
    gone = await connect();
  c.send(join("1v1", "A"));
  const q = await c.take("quick_match_queued");
  c.send(join("1v1", "A"));
  assert.equal(
    (await c.take("quick_match_queued")).deadlineAtMs,
    q.deadlineAtMs,
  );
  c.send({ type: "quick_match_cancel" });
  await c.take("quick_match_cancelled");
  gone.send(join("1v1", "Gone"));
  await gone.take("quick_match_queued");
  gone.ws.close();
  await gone.closed;
  c.send(join("1v1", "A"));
  other.send(join("4p_ffa", "B"));
  const [a, b] = await Promise.all([
    c.take("match_ready"),
    other.take("match_ready"),
  ]);
  assert.equal(a.transport, "relay");
  assert.equal(a.players.length, 3);
  assert.equal(b.transport, "relay");
  assert.equal(b.matchId, a.matchId);
  assert.equal(a.mode, "ffa3");
  assert.equal(a.players.filter((p) => p.isBot).length, 1);
});
test("legacy same-socket room code, discovery, battle, result, rematch and reconnect", async (t) => {
  const { connect, snapshot } = await setup(t);
  const h = await connect("/"),
    g = await connect(),
    extra = await connect();
  h.send({
    ...meta,
    type: "create_room",
    networkMode: "relay",
    hostNickname: "Host",
  });
  const created = await h.take("room_created");
  assert.match(created.code, /^[0-9]{4}$/);
  g.send({ ...meta, type: "get_room_list" });
  assert.equal((await g.take("room_list")).rooms[0].code, created.code);
  g.send({ ...meta, type: "join_room", code: created.code });
  const joined = await g.take("room_joined");
  await h.take("guest_joined");
  extra.send({ ...meta, type: "join_room", code: created.code });
  assert.equal((await extra.take("error")).code, "room_full");
  h.send({ ...meta, type: "game_start", activeTransport: "relay" });
  const first = await h.take("match_assigned");
  assert.equal((await g.take("game_start")).matchId, first.matchId);
  for (const p of [
    { type: "game_state", x: 1, y: 2, hp: 100 },
    { type: "game_skill", id: "teleport" },
    { type: "game_damage", amount: 3 },
    { type: "game_emote", id: "gg" },
  ]) {
    h.send({ ...p, roundId: 1 });
    assert.equal((await g.take(p.type)).senderId, created.playerId);
  }
  h.send({ type: "ping", nonce: 5 });
  assert.equal((await h.take("pong")).nonce, 5);
  g.send({
    type: "game_over",
    outcome: "loss",
    hp: 0,
    remoteHp: 90,
    roundId: 1,
    reason: "local_forfeit",
  });
  assert.equal((await h.take("match_result")).outcome, "win");
  assert.equal((await g.take("match_result")).outcome, "loss");
  for (const c of [h, g]) c.send({ type: "rematch_accept" });
  await h.take("rematch_accept");
  await g.take("rematch_accept");
  h.send({ ...meta, type: "game_start", activeTransport: "relay" });
  const rematch = await h.take("match_assigned");
  assert.notEqual(rematch.matchId, first.matchId);
  h.send({ type: "game_damage", roundId: 1, amount: 99 });
  h.send({ type: "game_damage", amount: 98 });
  h.send({ type: "game_damage", roundId: 2, amount: 7 });
  assert.equal((await g.take("game_damage")).amount, 7);
  g.ws.close();
  await h.take("peer_reconnecting");
  extra.send({
    type: "reconnect_room",
    code: created.code,
    resumeToken: joined.resumeToken,
  });
  assert.equal((await extra.take("room_joined")).playerId, joined.playerId);
  h.send({ type: "leave_room" });
  await extra.take("peer_disconnected");
  extra.send({ type: "leave_room" });
  await extra.take("room_left");
  const cap = await snapshot();
  assert.equal(cap.counts.rooms, 0);
  assert.ok(cap.counters.bytesIn > 0);
});
test("capacity admission, 2 KiB UTF-8 boundary, malformed packets and explicit P2P", async (t) => {
  const { connect, snapshot } = await setup(t, {
    MAX_CONNECTIONS: "4",
    CAPACITY_BUSY_RATIO: "0.75",
  });
  const h = await connect(),
    g = await connect(),
    spare = await connect();
  assert.equal((await snapshot()).status, "busy");
  await assert.rejects(connect());
  h.send({ ...meta, type: "create_room", networkMode: "auto" });
  const { code } = await h.take("room_created");
  g.send({ ...meta, type: "join_room", code });
  await g.take("room_joined");
  h.send({ ...meta, type: "game_start", activeTransport: "relay" });
  assert.equal((await h.take("error")).code, "transport_mismatch");
  h.send({ ...meta, type: "game_start", activeTransport: "p2p" });
  await g.take("game_start");
  h.ws.send("{broken");
  h.send({ type: "unknown" });
  h.send({ type: "game_damage", amount: 2 });
  h.send({ type: "offer", sdp: "offer" });
  await g.take("offer");
  assert.ok(!g.packets.some((p) => p.type === "game_damage"));
  const prefix = JSON.stringify({ type: "ping", x: "" });
  spare.ws.send(
    JSON.stringify({ type: "ping", x: "a".repeat(2048 - prefix.length) }),
  );
  await spare.take("pong");
  spare.ws.send(JSON.stringify({ type: "ping", x: "가".repeat(677) }));
  assert.equal((await spare.closed).code, 1009);
});

test("two humans get one FFA bot, three humans fill the match and unclaimed rooms expire", async (t) => {
  const { connect, snapshot } = await setup(t, {
    AI_BACKFILL_TIMEOUT_MS: "500",
    RECONNECT_GRACE_MS: "800",
  });
  const duo = await match(connect, "1v1", 2);
  assert.deepEqual(
    duo.map((x) => x.transport),
    ["relay", "relay"],
  );
  assert.equal(duo[0].players.filter((x) => x.isBot).length, 1);
  const three = await match(connect, "4p_ffa", 3);
  assert.equal(three[0].players.filter((x) => x.isBot).length, 0);
  assert.equal(new Set(three.map((x) => x.roomId)).size, 1);
  await eventually(async () => (await snapshot()).counts.rooms === 0);
  await assert.rejects(enter(connect, three[0]));
});
test("legacy P2P countdown and unresolved failure decision are delivered to both peers", async (t) => {
  const { connect, snapshot } = await setup(t);
  const h = await connect(),
    g = await connect();
  h.send({ ...meta, type: "create_room" });
  const { code } = await h.take("room_created");
  g.send({ ...meta, type: "join_room", code });
  await g.take("room_joined");
  h.send({ ...meta, type: "game_start", activeTransport: "p2p" });
  const start = await g.take("game_start");
  g.send({ ...meta, type: "game_ready" });
  for (const c of [h, g])
    assert.equal((await c.take("game_countdown_sync")).matchId, start.matchId);
  h.send({ type: "p2p_failure_report", roundId: 1 });
  for (const c of [h, g]) {
    const { checkId } = await c.take("p2p_failure_check");
    c.send({ type: "p2p_failure_ack", checkId, roundId: 1 });
  }
  for (const c of [h, g]) {
    assert.equal((await c.take("p2p_failure_decided")).outcome, "draw");
    assert.equal(
      (await c.take("match_result")).finishReason,
      "network_unresolved",
    );
  }
  assert.equal((await snapshot()).counts.rooms, 0);
});
test("a held manual seat can resume while new connections hit the hard limit", async (t) => {
  const { connect, snapshot } = await setup(t, {
    MAX_CONNECTIONS: "2",
    CAPACITY_BUSY_RATIO: "1",
  });
  const h = await connect(),
    g = await connect();
  h.send({ ...meta, type: "create_room" });
  const { code } = await h.take("room_created");
  g.send({ ...meta, type: "join_room", code });
  const seat = await g.take("room_joined");
  assert.equal((await snapshot()).status, "full");
  g.ws.close();
  await h.take("peer_reconnecting");
  assert.equal((await snapshot()).status, "full");
  await assert.rejects(connect());
  const resumed = await connect("/ws?resumeRoom=" + code, [
    "beerrock.v1",
    "seat." + seat.resumeToken,
  ]);
  assert.equal((await resumed.take("room_joined")).playerId, seat.playerId);
});
