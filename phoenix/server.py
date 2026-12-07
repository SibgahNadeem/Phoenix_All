"""HTTP server for a real Phoenix node (client API, peer API, health, metrics, admin)."""
from __future__ import annotations

import base64
import hmac
import json
import time

from aiohttp import web

from .node import Node
from .transport import RpcError, sign


def encode_ctx(ctx: dict) -> str:
    return base64.urlsafe_b64encode(json.dumps(ctx, sort_keys=True, separators=(",", ":")).encode()).decode()


def decode_ctx(c):
    if not c:
        return {}
    if isinstance(c, dict):
        return c
    return json.loads(base64.urlsafe_b64decode(c.encode()))


def _qbool(v):
    if v is None:
        return None
    return v.lower() in ("1", "true", "yes", "on")


def _qint(v):
    return int(v) if v not in (None, "") else None


def create_app(node: Node) -> web.Application:
    app = web.Application(client_max_size=64 * 1024 * 1024)
    routes = web.RouteTableDef()

    def jresp(obj, status=200):
        return web.Response(text=json.dumps(obj, separators=(",", ":")), status=status, content_type="application/json")

    def status_code(res):
        return {"ok": 200, "not_found": 404, "unavailable": 503}.get(res.get("status"), 200)

    # ------------------------------------------------------------ client API
    @routes.get("/kv/{key}")
    async def kv_get(req):
        res = await node.handle_rpc("client_get", {"key": req.match_info["key"], "R": _qint(req.query.get("R")),
                                                   "sloppy": _qbool(req.query.get("sloppy"))})
        if "context" in res:
            res["context"] = encode_ctx(res["context"])
        return jresp(res, status_code(res))

    @routes.put("/kv/{key}")
    async def kv_put(req):
        body = await req.json()
        res = await node.handle_rpc("client_put", {"key": req.match_info["key"], "value": body.get("value"),
                                                   "context": decode_ctx(body.get("context")),
                                                   "W": body.get("W") or _qint(req.query.get("W")),
                                                   "sloppy": body.get("sloppy", _qbool(req.query.get("sloppy")))})
        if "context" in res:
            res["context"] = encode_ctx(res["context"])
        return jresp(res, status_code(res))

    @routes.delete("/kv/{key}")
    async def kv_delete(req):
        try:
            body = await req.json()
        except Exception:
            body = {}
        ctx = body.get("context") or req.query.get("context")
        res = await node.handle_rpc("client_delete", {"key": req.match_info["key"], "context": decode_ctx(ctx),
                                                      "W": body.get("W") or _qint(req.query.get("W")),
                                                      "sloppy": body.get("sloppy", _qbool(req.query.get("sloppy")))})
        if "context" in res:
            res["context"] = encode_ctx(res["context"])
        return jresp(res, status_code(res))

    @routes.post("/crdt/{key}")
    async def crdt_op(req):
        b = await req.json()
        res = await node.handle_rpc("crdt_update", {"key": req.match_info["key"], "type": b["type"], "op": b["op"],
                                                    "arg": b.get("arg"), "R": b.get("R"), "W": b.get("W"),
                                                    "sloppy": b.get("sloppy")})
        if "context" in res:
            res["context"] = encode_ctx(res["context"])
        return jresp(res, status_code(res))

    @routes.post("/client/{method}")
    async def client_raw(req):
        """Raw client RPC with dict contexts (used by workload generator/checker)."""
        m = req.match_info["method"]
        if m not in ("client_get", "client_put", "client_delete", "crdt_update"):
            raise web.HTTPNotFound()
        return jresp(await node.handle_rpc(m, await req.json()))

    # ------------------------------------------------------------ peer API
    @routes.post("/peer/{method}")
    async def peer(req):
        body = await req.read()
        if node.cfg.secret:
            ts = req.headers.get("X-Phoenix-Ts", "0")
            sig = req.headers.get("X-Phoenix-Sig", "")
            if abs(time.time() - int(ts)) > 120 or not hmac.compare_digest(
                    sig, sign(node.cfg.secret, req.match_info["method"], body, ts)):
                return jresp({"error": "bad signature"}, 401)
        src = req.headers.get("X-Phoenix-From")
        f = node.net.faults
        if src and src in f.drop or (src and f"zone:{node.membership.zone(src)}" in f.drop):
            # inbound side of an injected partition: behave like a dropped packet
            await __import__("asyncio").sleep(node.cfg.T_rpc * 2)
            return jresp({"error": "dropped"}, 503)
        try:
            res = await node.handle_rpc(req.match_info["method"], json.loads(body))
        except RpcError as e:
            return jresp({"error": str(e)}, 503)
        return jresp(res)

    # ------------------------------------------------------------ observability
    @routes.get("/health")
    async def health(req):
        return jresp(node.health_report())

    @routes.get("/metrics")
    async def metrics(req):
        h = node.health_report()
        lines = []

        def g(name, val, labels=None, help_=None):
            if val is None:
                return
            if help_:
                lines.append(f"# HELP {name} {help_}")
            lab = "" if not labels else "{" + ",".join(f'{k}="{v}"' for k, v in labels.items()) + "}"
            lines.append(f"{name}{lab} {val}")
        lab = {"node": node.id, "zone": node.zone}
        g("keys_fully_replicated", h.get("keys_fully_replicated", 0), lab, "Keys (led by this node) whose N replicas hold the same version set")
        g("keys_under_replicated", h.get("keys_under_replicated", 0), lab, "Keys with fewer than N live replicas")
        g("keys_diverged", h.get("keys_diverged", 0), lab, "Keys whose live replicas disagree")
        g("keys_local", h["keys_local"], lab)
        g("orphan_keys", h.get("orphan_keys") or 0, lab)
        lines.append("# HELP hints_pending Queued hints per target node")
        for t, n in sorted(h["hints_pending"].items()):
            g("hints_pending", n, {**lab, "target": t})
        lines.append("# HELP repair_bytes_total Bytes moved per repair mechanism")
        for m, b in h["repair_bytes_total"].items():
            g("repair_bytes_total", b, {**lab, "mechanism": m})
        lines.append("# HELP membership_view This node's view of every peer (1 = in that state)")
        for n, v in h["membership_view"].items():
            for st in ("ALIVE", "SUSPECT", "DEAD"):
                g("membership_view", 1 if v["state"] == st else 0, {**lab, "peer": n, "state": st})
        for c, v in h["counters"].items():
            g(f"phoenix_{c}_total", v, lab)
        for k, v in h["latency_ms"].items():
            g(f"phoenix_latency_{k}_ms", v, lab)
        return web.Response(text="\n".join(lines) + "\n", content_type="text/plain")

    @routes.get("/ring")
    async def ring(req):
        r = node.ring
        return jresp({"tokens": [[f"{t:016x}", o] for t, o in zip(r.tokens, r.owners)],
                      "nodes": r.nodes, "view": node.membership.view(),
                      "ranges": len(r.ranges())})

    @routes.get("/debug/placement")
    async def placement(req):
        key = req.query.get("key")
        if not key:
            return jresp({"error": "key required"}, 400)
        info = node.ring.placement_info(key)
        info["holders_local"] = key in node.store.data
        return jresp(info)

    @routes.get("/debug/dump")
    async def dump(req):
        return jresp(await node.handle_rpc("dump", {}))

    @routes.get("/debug/events")
    async def events(req):
        return jresp({"events": node.events, "membership": node.membership.events[-100:]})

    # ------------------------------------------------------------ admin
    @routes.get("/admin/faults")
    async def faults_get(req):
        return jresp(node.net.faults.as_dict())

    @routes.post("/admin/faults")
    async def faults_set(req):
        node.net.faults.set(await req.json())
        node.log_event("faults", json.dumps(node.net.faults.as_dict()))
        return jresp(node.net.faults.as_dict())

    @routes.delete("/admin/faults")
    async def faults_clear(req):
        node.net.faults.clear()
        node.log_event("faults", "cleared")
        return jresp(node.net.faults.as_dict())

    @routes.post("/admin/config")
    async def config_set(req):
        b = await req.json()
        allowed = {"hinted_handoff", "read_repair", "anti_entropy", "throttle", "rate_hints", "rate_readrepair",
                   "rate_antientropy", "rate_rereplication", "repair_priority", "T_ae", "sloppy", "R", "W"}
        for k, v in b.items():
            if k in allowed:
                setattr(node.cfg, k, type(getattr(node.cfg, k))(v))
        node.apply_throttle()
        return jresp(node.cfg.as_dict())

    @routes.post("/admin/health")
    async def recompute(req):
        return jresp(await node.compute_health())

    app.add_routes(routes)
    return app
