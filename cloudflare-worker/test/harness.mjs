import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { createTestHarness } from "wrangler";

export const meta = {
  clientVersionCode: 3,
  protocolVersion: 1,
  balanceVersion: 1,
  rulesetVersion: 1,
  analyticsChannel: "dev",
};
export const join = (mode, nickname) => ({
  type: "quick_match_join",
  mode,
  characterId: "ZEUS",
  nickname,
  protocolVersion: 1,
});

export async function setup(t, vars = {}) {
  const server = createTestHarness({
    workers: [{ configPath: "wrangler.toml", vars }],
  });
  const { url } = await server.listen();
  const clients = [];
  t.after(async () => {
    for (const c of clients)
      if (c.ws.readyState === WebSocket.OPEN) c.ws.close();
    await server.close();
  });
  async function connect(path = "/ws", protocols = []) {
    const u = new URL(path, url);
    u.protocol = "ws:";
    const ws = new WebSocket(u, protocols);
    const packets = [];
    ws.addEventListener("message", (event) =>
      packets.push(JSON.parse(event.data)),
    );
    const closed = new Promise((resolve) =>
      ws.addEventListener("close", resolve, { once: true }),
    );
    const c = {
      ws,
      packets,
      closed,
      send: (p) => ws.send(JSON.stringify(p)),
      async take(type, timeout = 3500) {
        const end = Date.now() + timeout;
        while (Date.now() < end) {
          const i = packets.findIndex((p) => p.type === type);
          if (i >= 0) return packets.splice(i, 1)[0];
          await delay(8);
        }
        assert.fail(
          "Missing " +
            type +
            "; received " +
            JSON.stringify(packets.map((p) => [p.type, p.code])),
        );
      },
    };
    clients.push(c);
    await new Promise((resolve, reject) => {
      ws.addEventListener("open", resolve, { once: true });
      ws.addEventListener(
        "error",
        () => reject(Error("Upgrade failed for " + path)),
        { once: true },
      );
    });
    return c;
  }
  return {
    server,
    connect,
    handle: server.getWorker(),
    snapshot: async () => (await server.fetch("/capacity")).json(),
  };
}
export async function match(connect, mode, n) {
  const members = await Promise.all(Array.from({ length: n }, () => connect()));
  for (const [i, c] of members.entries()) c.send(join(mode, "Human " + i));
  return Promise.all(members.map((c) => c.take("match_ready")));
}
export const enter = (connect, a) =>
  connect(a.relayPath, ["beerrock.v1", "seat." + a.seatToken]);
export async function eventually(check) {
  for (let i = 0; i < 75; i++) {
    if (await check()) return;
    await delay(30);
  }
  assert.fail("Condition did not become true");
}
