import assert from "node:assert/strict";
import test from "node:test";
import {
  capacity,
  compatibility,
  peersCompatible,
  roster,
} from "../src/protocol.ts";

const env = {
  SERVER_CHANNEL: "beta",
  SERVER_ALLOWED_CHANNELS: "dev,beta",
  MAX_CONNECTIONS: "10",
  MAX_ACTIVE_ROOMS: "10",
  MAX_ACTIVE_MATCHES: "10",
  CAPACITY_BUSY_RATIO: "0.8",
};
const counts = {
  connections: 0,
  rooms: 0,
  waitingRooms: 0,
  activeMatches: 0,
  matchSlots: 0,
  activeRelayMatches: 0,
  activeP2pMatches: 0,
};
const meta = {
  clientVersionCode: 3,
  protocolVersion: 1,
  rulesetVersion: 1,
  balanceVersion: 1,
  channel: "dev",
};

test("capacity exposes Android status, code, admission flags and version fields", () => {
  for (const [connections, status, code, allowed] of [
    [0, "available", "ok", true],
    [8, "busy", "server_busy", false],
    [10, "full", "server_busy", false],
  ]) {
    const c = capacity(env, { ...counts, connections }, meta);
    assert.deepEqual(
      [c.ok, c.status, c.code, c.canConnect, c.canAcceptMatchmaking],
      [true, status, code, allowed, allowed],
    );
  }
  const c = capacity(env, { ...counts, rooms: 10 }, meta);
  assert.equal(c.canCreateRoom, false);
  assert.equal(c.canJoinRoom, true);
  const paused = capacity({ ...env, MAINTENANCE_MODE: "true" }, counts, meta);
  assert.deepEqual(
    [paused.status, paused.code, paused.canConnect],
    ["maintenance", "server_maintenance", false],
  );
});
test("minimum, maximum, missing, malformed, ruleset and environment gate", () => {
  assert.equal(compatibility(env, meta), undefined);
  for (const bad of [
    { balanceVersion: 2 },
    { rulesetVersion: 5 },
    { protocolVersion: 0 },
    { protocolVersion: "1x" },
    { clientVersionCode: null },
  ]) {
    const c = capacity(env, counts, { ...meta, ...bad });
    assert.deepEqual(
      [c.status, c.code, c.requiredVersionCode, c.canConnect],
      ["update_required", "update_required", 1, false],
    );
  }
  assert.equal(
    compatibility(env, { ...meta, channel: "production" }).code,
    "wrong_environment",
  );
  assert.equal(compatibility(env, { protocolVersion: 1 }, true), undefined);
  assert.equal(
    compatibility(
      { ...env, MULTIPLAYER_MIN_APP_VERSION_CODE: "4" },
      { protocolVersion: 1 },
      true,
    ).code,
    "update_required",
  );
  assert.equal(peersCompatible(meta, { ...meta, minAppVersionCode: 5 }), false);
});
test("same seed gives the same distinct labelled bots and preserves human identity", () => {
  const human = {
    playerId: "h",
    nickname: "N",
    characterId: "ZEUS",
    isBot: false,
  };
  const first = roster("4p_ffa", [human], 98625);
  assert.deepEqual(first, roster("4p_ffa", [human], 98625));
  assert.equal(first.length, 4);
  assert.deepEqual(first[0], human);
  assert.equal(new Set(first.map((p) => p.nickname)).size, 4);
  assert.equal(new Set(first.map((p) => p.playerId)).size, 4);
  assert.ok(first.slice(1).every((p) => p.isBot && /^Bot /.test(p.nickname)));
  assert.equal(roster("1v1", [human], 4).length, 2);
});
