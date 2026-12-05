import { json, mmStub, tuple, uuidFormat } from "./protocol";
import type { Env } from "./protocol";
export { MatchmakerDO } from "./matchmaker_do";
export { RoomDO } from "./room_do";

const methodError = (allow: string) =>
  new Response(null, { status: 405, headers: { Allow: allow } });
function authorized(request: Request, token?: string) {
  if (!token) return false;
  const match = /^Bearer ([^\s]+)$/i.exec(
    request.headers.get("Authorization") ?? "",
  );
  if (!match) return false;
  const encoder = new TextEncoder();
  const expected = encoder.encode(token);
  const actual = encoder.encode(match[1]);
  return (
    expected.length === actual.length &&
    crypto.subtle.timingSafeEqual(expected, actual)
  );
}
export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    if (["/admin/config", "/admin/routes", "/admin/policy"].includes(path)) {
      if (!authorized(request, env.ADMIN_TOKEN))
        return json({ code: "unauthorized" }, 401);
      if (!["GET", "PUT"].includes(request.method))
        return methodError("GET, PUT");
      return mmStub(env).fetch(request);
    }
    if ((path === "/route" || path === "/match") && request.method === "POST")
      return mmStub(env).fetch(request);
    if (request.method !== "GET")
      return methodError(
        path === "/route" || path === "/match" ? "GET, POST" : "GET",
      );
    if (path === "/health")
      return json({
        ok: true,
        runtime: "cloudflare-workers",
        protocolVersion: tuple(env).requiredProtocolVersion,
        poolId: env.SERVER_POOL_ID,
        channel: env.SERVER_CHANNEL,
      });
    if (["/app-policy", "/route", "/capacity"].includes(path))
      return mmStub(env).fetch(request);
    if (!["/ws", "/", "/match"].includes(path))
      return json({ code: "not_found" }, 404);
    if (path === "/") url.pathname = "/ws";
    const id = url.searchParams.get("room");
    if (id !== null && !/^\d{4}$/.test(id) && !uuidFormat.test(id))
      return json({ code: "invalid_room_id" }, 400);
    const headers = new Headers(request.headers);
    headers.set(
      "X-Pool-Country",
      typeof request.cf?.country === "string" ? request.cf.country : "XX",
    );
    return mmStub(env).fetch(url.toString(), { headers });
  },
} satisfies ExportedHandler<Env>;
