import assert from "node:assert/strict";
import test from "node:test";
import { mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join as pathJoin } from "node:path";
import { unstable_dev } from "wrangler";
import { join, setup, meta, enter } from "./harness.mjs";

const token = crypto.randomUUID();
const vars = { ADMIN_TOKEN: token };
function admin(server, resource, body, auth = "Bearer " + token) {
  return server.fetch("/admin/" + resource, {
    method: body === undefined ? "GET" : "PUT",
    headers: { Authorization: auth, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}
const ago = (hours) => new Date(Date.now() - hours * 3600000).toISOString();
const rollout = () => ({
  latestVersion: 10,
  minVersion: 8,
  enabled: true,
  graceHours: 24,
  availableAtIso: ago(1),
});
const cold = (handle) =>
  handle.evictDurableObject("MATCHMAKER", {
    name: "cf-beta-v1",
    webSockets: "hibernate",
  });

test("admin resources fail closed with unset, wrong or non-Bearer credentials; invalid updates preserve state", async (t) => {
  const unset = await setup(t);
  const { server } = await setup(t, vars);
  for (const resource of ["config", "routes", "policy"]) {
    for (const payload of [undefined, {}]) {
      assert.equal((await admin(unset.server, resource, payload)).status, 401);
      for (const auth of ["", token, "Bearer wrong", "Basic " + token])
        assert.equal(
          (await admin(server, resource, payload, auth)).status,
          401,
        );
    }
    const before = await (await admin(server, resource)).json();
    assert.equal((await admin(server, resource, { unknown: 5 })).status, 400);
    assert.deepEqual(await (await admin(server, resource)).json(), before);
  }
  for (const patch of [
    { maxQueueSize: 0 },
    { aiBackfillMs: -1 },
    { maintenance: "false" },
  ])
    assert.equal((await admin(server, "config", patch)).status, 400);
});

test("queue size, backfill, capacity and maintenance survive DO eviction and affect live admissions", async (t) => {
  const { server, connect, handle, snapshot } = await setup(t, vars);
  const config = {
    maxQueueSize: 1,
    aiBackfillMs: 600,
    maxConnections: 7,
    maxActiveRooms: 3,
    maxActiveMatches: 2,
  };
  assert.equal((await admin(server, "config", config)).status, 200);
  await cold(handle);
  assert.deepEqual(await (await admin(server, "config")).json(), {
    ...config,
    maintenance: false,
  });
  assert.deepEqual((await snapshot()).limits, {
    connections: 7,
    rooms: 3,
    activeMatches: 2,
    busyRatio: 0.9,
  });
  const a = await connect("/match"),
    b = await connect();
  const start = Date.now();
  a.send(join(undefined, "A"));
  const queued = await a.take("quick_match_queued");
  assert.ok(Math.abs(queued.deadlineAtMs - start - 600) < 250);
  b.send(join(undefined, "B"));
  assert.equal((await b.take("error")).code, "queue_full");
  assert.equal((await snapshot()).canAcceptMatchmaking, false);
  assert.equal((await a.take("match_ready")).transport, "local_ai");
  assert.equal(
    (await admin(server, "config", { maintenance: true })).status,
    200,
  );
  assert.equal((await snapshot()).status, "maintenance");
  b.send(join(undefined, "B"));
  assert.equal((await b.take("error")).code, "server_maintenance");
  assert.equal((await server.fetch("/match")).status, 503);
  await assert.rejects(connect());
});

test("blue, green and canary filter by channel, inclusive version range, active flag and positive weights", async (t) => {
  const { server, handle } = await setup(t, vars);
  const route = async (v, channel = "beta", id = "install") =>
    (
      await server.fetch(
        "/route?clientVersion=" + v + "&channel=" + channel + "&clientId=" + id,
      )
    ).json();
  assert.equal((await route(1)).slot, "blue");
  const { slots } = await (await admin(server, "routes")).json();
  const [blue, green, canary] = slots;
  Object.assign(blue, { maxVersion: 5 });
  Object.assign(green, { minVersion: 6, active: true, weight: 100 });
  Object.assign(canary, {
    minVersion: 6,
    channels: ["dev"],
    active: true,
    weight: 100,
  });
  assert.equal((await admin(server, "routes", { slots })).status, 200);
  await cold(handle);
  assert.deepEqual((await (await admin(server, "routes")).json()).slots, slots);
  assert.equal((await route(5)).slot, "blue");
  assert.equal((await route(6)).slot, "green");
  assert.equal((await route(6, "production")).code, "wrong_environment");
  const choices = new Set();
  for (let i = 0; i < 12; i++) {
    const id = "install-" + i;
    const slot = (await route(6, "dev", id)).slot;
    assert.equal((await route(6, "dev", id)).slot, slot);
    choices.add(slot);
  }
  assert.deepEqual(choices, new Set(["green", "canary"]));
  canary.weight = 0;
  green.active = false;
  assert.equal((await admin(server, "routes", { slots })).status, 200);
  assert.equal((await route(6, "dev")).code, "no_compatible_pool");
  assert.equal(
    (await admin(server, "routes", { slots: [blue, green, green] })).status,
    400,
  );
  assert.equal(
    (
      await admin(server, "routes", {
        slots: [blue, { ...green, minVersion: -3 }, canary],
      })
    ).status,
    400,
  );
  assert.deepEqual((await (await admin(server, "routes")).json()).slots, slots);
});

test("Oracle endpoint pair switches atomically for new GET and Railway POST routes while an assigned CF room stays usable", async (t) => {
  const { server, connect } = await setup(t, vars);
  const host = await connect();
  host.send({ ...meta, type: "create_room", networkMode: "relay" });
  const created = await host.take("room_created");
  const guest = await connect("/ws?room=" + created.code);
  await guest.take("room_joined");
  const old = await (await server.fetch("/route?clientVersion=3")).json();
  const routes = await (await admin(server, "routes")).json();
  const blue = routes.slots[0];
  Object.assign(blue, {
    wsBaseUrl: "wss://game.oracle.example/ws",
    httpBaseUrl: "https://game.oracle.example",
  });
  assert.equal((await admin(server, "routes", routes)).status, 200);
  const current = await (await server.fetch("/route?clientVersion=3")).json();
  assert.notEqual(current.httpBaseUrl, old.httpBaseUrl);
  assert.deepEqual(
    [current.wsBaseUrl, current.httpBaseUrl],
    [blue.wsBaseUrl, blue.httpBaseUrl],
  );
  const post = (body) =>
    server.fetch("/route", { method: "POST", body: JSON.stringify(body) });
  const legacy = await (
    await post({ ...meta, channel: "dev", appVersionCode: 3 })
  ).json();
  assert.deepEqual(
    [
      legacy.status,
      legacy.webSocketUrl,
      legacy.statsApiUrl,
      legacy.protocolVersion,
    ],
    ["available", blue.wsBaseUrl, blue.httpBaseUrl, 1],
  );
  assert.equal(
    (await (await post({ ...meta, channel: "dev", rulesetVersion: 12 })).json())
      .code,
    "no_compatible_pool",
  );
  assert.equal((await post({ appVersionCode: 3, channel: "dev" })).status, 400);
  blue.httpBaseUrl = "http://invalid.example";
  assert.equal((await admin(server, "routes", routes)).status, 400);
  assert.equal(
    (await (await server.fetch("/route?clientVersion=3")).json()).httpBaseUrl,
    current.httpBaseUrl,
  );
  host.send({ ...meta, type: "game_start", activeTransport: "relay" });
  await guest.take("game_start");
  host.send({ type: "game_emote", id: "gg", roundId: 1 });
  assert.equal((await guest.take("game_emote")).senderId, created.playerId);
});

test("v129 has four states, 24–48h validated grace, app-safe legacy action and hard admission gates", async (t) => {
  const { server, handle } = await setup(t, vars);
  const get = async (v, scope = "app") =>
    (
      await server.fetch(
        "/app-policy?platform=android&versionCode=" + v + "&scope=" + scope,
      )
    ).json();
  const policy = rollout();
  for (const patch of [
    { ...policy, graceHours: 23 },
    { ...policy, graceHours: 49 },
    { ...policy, availableAtIso: null },
    { ...policy, availableAtIso: ago(-1) },
  ])
    assert.equal((await admin(server, "policy", patch)).status, 400);
  assert.equal((await get(1)).status, "ok");
  assert.equal(
    (await admin(server, "policy", { ...policy, graceHours: 48 })).status,
    200,
  );
  await cold(handle);
  assert.equal((await get(10)).status, "ok");
  assert.equal((await get(8)).status, "soft_update");
  const grace = await get(7);
  assert.deepEqual(
    [grace.status, grace.multiplayerAllowed, grace.legacyQueueOnly],
    ["multiplayer_grace", true, true],
  );
  assert.equal(
    Date.parse(grace.graceUntilIso) - Date.parse(grace.availableAtIso),
    48 * 3600000,
  );
  assert.equal(
    (await (await server.fetch("/route?clientVersion=7")).json()).policy.status,
    "multiplayer_grace",
  );
  assert.equal(
    (await admin(server, "policy", { ...policy, availableAtIso: ago(25) }))
      .status,
    200,
  );
  const rejected = await server.fetch("/route", {
    method: "POST",
    body: JSON.stringify({
      appVersionCode: 7,
      channel: "beta",
      protocolVersion: 1,
      rulesetVersion: 1,
      balanceVersion: 1,
    }),
  });
  assert.equal(rejected.status, 200);
  const legacy = await rejected.json();
  assert.deepEqual(
    [legacy.status, legacy.code, legacy.requiredVersionCode],
    ["update_required", "update_required", 8],
  );
  const old = await get(7);
  assert.deepEqual(
    [old.status, old.policy, old.soloAllowed, old.multiplayerAllowed],
    ["hard_update", "soft", true, false],
  );
  assert.equal((await get(7, "multiplayer")).policy, "force");
  for (const path of [
    "/ws?clientVersion=7",
    "/match?clientVersion=7",
    "/?appVersionCode=7",
    "/ws?room=1234&clientVersion=7",
    "/ws",
  ]) {
    const result = await server.fetch(path);
    assert.equal(result.status, 426);
    assert.equal((await result.json()).code, "UPDATE_REQUIRED");
  }
  assert.equal((await server.fetch("/match?clientVersion=8")).status, 200);
  for (const path of [
    "/app-policy?clientVersion=x",
    "/route?clientVersion=0",
    "/app-policy?clientVersion=8&platform=x",
  ])
    assert.equal((await server.fetch(path)).status, 400);
});

test("grace cohorts isolate old versions in ffa3, and cutoff rechecks queued sockets before allocation", async (t) => {
  const { server, connect, handle } = await setup(t, {
    ...vars,
    AI_BACKFILL_TIMEOUT_MS: "500",
  });
  await admin(server, "policy", rollout());
  const [a, b, c] = await Promise.all(
    [7, 7, 8].map((v) => connect("/ws?clientVersion=" + v)),
  );
  for (const sock of [a, b, c]) sock.send(join(undefined, "P"));
  const results = await Promise.all(
    [a, b, c].map((s) => s.take("match_ready")),
  );
  assert.equal(results[0].roomId, results[1].roomId);
  assert.equal(results[0].players.filter((p) => p.isBot).length, 1);
  assert.equal(results[2].transport, "local_ai");
  const pending = await connect("/ws?clientVersion=7");
  pending.send(join("ffa3", "waiting"));
  await pending.take("quick_match_queued");
  const active = await Promise.all(
    results.slice(0, 2).map((a) => enter(connect, a)),
  );
  for (const s of active) await s.take("room_joined");
  await admin(server, "policy", { availableAtIso: ago(25) });
  assert.equal((await pending.take("error")).code, "UPDATE_REQUIRED");
  assert.equal((await handle.listDurableObjectIds("ROOMS")).length, 1);
  const i = results[0].hostId === results[0].playerId ? 0 : 1;
  active[i].send({ type: "game_emote", id: "gg", roundId: 1 });
  assert.equal((await active[1 - i].take("game_emote")).id, "gg");
  active[i].send({ type: "game_over", final: true, roundId: 1 });
  await active[1 - i].take("game_over");
  active[i].send({ type: "rematch_request" });
  assert.equal((await active[i].take("error")).code, "UPDATE_REQUIRED");
});

test("a natural cutoff prevents a held lobby and real upgrades from starting a new round; private relay still uses two seats", async (t) => {
  const { server, connect } = await setup(t, vars);
  const h = await connect("/ws?clientVersion=7");
  h.send({
    ...meta,
    clientVersionCode: 7,
    type: "create_room",
    networkMode: "relay",
  });
  const created = await h.take("room_created");
  const g = await connect("/ws?room=" + created.code + "&clientVersion=7");
  const joined = await g.take("room_joined");
  assert.notEqual(joined.playerId, created.playerId);
  await assert.rejects(
    connect("/ws?room=" + created.code + "&clientVersion=7"),
  );
  const cutoff = Date.now() + 1200;
  const availableAtIso = new Date(cutoff - 24 * 3600000).toISOString();
  assert.equal(
    (await admin(server, "policy", { ...rollout(), availableAtIso })).status,
    200,
  );
  const grace = await (
    await server.fetch("/app-policy?clientVersion=7")
  ).json();
  assert.equal(grace.status, "multiplayer_grace");
  assert.equal(Date.parse(grace.graceUntilIso), cutoff);
  await new Promise((resolve) =>
    setTimeout(resolve, Math.max(0, cutoff - Date.now()) + 10),
  );
  const post = await server.fetch("/match", {
    method: "POST",
    body: JSON.stringify({ clientVersion: 7 }),
  });
  assert.equal(post.status, 426);
  assert.equal((await post.json()).code, "UPDATE_REQUIRED");
  for (const path of ["/ws", "/match", "/ws?room=" + created.code]) {
    const sep = path.includes("?") ? "&" : "?";
    const address = path + sep + "clientVersion=7";
    await assert.rejects(connect(address));
    const denied = await server.fetch(address, {
      headers: { Upgrade: "websocket" },
    });
    assert.equal(denied.status, 426);
    assert.equal((await denied.json()).code, "UPDATE_REQUIRED");
  }
  h.send({
    ...meta,
    clientVersionCode: 7,
    type: "game_start",
    activeTransport: "relay",
  });
  assert.equal((await h.take("error")).code, "UPDATE_REQUIRED");
  assert.equal(
    (await (await server.fetch("/capacity")).json()).counts.activeMatches,
    0,
  );
});

test("separate local workerd runtimes restore config, three slots and policy from the same SQLite directory", async () => {
  const directory = await mkdtemp(pathJoin(tmpdir(), "minizeus-c2-"));
  const envFile = pathJoin(directory, ".env.test");
  const persistTo = pathJoin(directory, "state");
  const start = () =>
    unstable_dev("src/index.ts", {
      config: "wrangler.toml",
      local: true,
      persist: true,
      persistTo,
      envFiles: [envFile],
      logLevel: "error",
      experimental: {
        disableExperimentalWarning: true,
        disableDevRegistry: true,
        watch: false,
      },
    });
  let server;
  try {
    await writeFile(envFile, "ADMIN_TOKEN=" + token, { mode: 0o600 });
    server = await start();
    const routes = await (await admin(server, "routes")).json();
    routes.slots[0].poolId = "persisted-blue";
    assert.equal((await admin(server, "routes", routes)).status, 200);
    const policy = rollout();
    assert.equal((await admin(server, "policy", policy)).status, 200);
    const updates = await Promise.all([
      admin(server, "config", { maxQueueSize: 14 }),
      admin(server, "config", { maxActiveRooms: 7 }),
    ]);
    assert.ok(updates.every((r) => r.ok));
    await server.stop();
    server = undefined;
    assert.ok(
      (await readdir(persistTo, { recursive: true })).some((file) =>
        file.endsWith(".sqlite"),
      ),
    );
    server = await start();
    assert.deepEqual(await (await admin(server, "routes")).json(), routes);
    const config = await (await admin(server, "config")).json();
    assert.deepEqual([config.maxQueueSize, config.maxActiveRooms], [14, 7]);
    const restored = await (await admin(server, "policy")).json();
    assert.equal(restored.availableAtIso, policy.availableAtIso);
    assert.equal(
      (await (await server.fetch("/route?clientVersion=7")).json()).poolId,
      "persisted-blue",
    );
    assert.equal(
      (await (await server.fetch("/app-policy?clientVersion=7")).json()).status,
      "multiplayer_grace",
    );
  } finally {
    if (server) await server.stop();
    await rm(directory, { recursive: true, force: true });
  }
});

test("Railway POST can move a new protocol and ruleset to Green while the older tuple stays on Blue", async (t) => {
  const { server } = await setup(t, vars);
  const routes = await (await admin(server, "routes")).json();
  Object.assign(routes.slots[1], {
    active: true,
    weight: 100,
    minVersion: 8,
    protocolVersion: 2,
    rulesetVersion: 3,
    minBalanceVersion: 4,
    maxBalanceVersion: 5,
    wsBaseUrl: "wss://green.example/ws",
    httpBaseUrl: "https://green.example",
  });
  assert.equal((await admin(server, "routes", routes)).status, 200);
  const route = async (protocolVersion, rulesetVersion, balanceVersion) =>
    (
      await server.fetch("/route", {
        method: "POST",
        body: JSON.stringify({
          appVersionCode: 8,
          channel: "beta",
          protocolVersion,
          rulesetVersion,
          balanceVersion,
        }),
      })
    ).json();
  assert.equal((await route(1, 1, 1)).slot, "blue");
  const green = await route(2, 3, 5);
  assert.deepEqual(
    [
      green.slot,
      green.protocolVersion,
      green.rulesetVersion,
      green.minBalanceVersion,
      green.maxBalanceVersion,
    ],
    ["green", 2, 3, 4, 5],
  );
  assert.equal((await route(2, 3, 6)).code, "no_compatible_pool");
});
