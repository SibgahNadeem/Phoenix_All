"""Python client for Phoenix's HTTP API, plus the demo applications
(shopping cart with union merge, user profile with field-wise merge)."""
from __future__ import annotations

import asyncio
import json

import aiohttp


class PhoenixClient:
    def __init__(self, nodes, timeout=5.0, session=None):
        """nodes: list of "host:port" coordinators (any node can coordinate)."""
        self.nodes = list(nodes)
        self.timeout = timeout
        self._session = session
        self._own = session is None
        self.blocked = set()       # addresses the client cannot reach (simulated client-side partition)

    async def __aenter__(self):
        if self._session is None:
            self._session = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=512))
        return self

    async def __aexit__(self, *a):
        if self._own and self._session:
            await self._session.close()

    async def raw(self, node, method, payload):
        """POST /client/<method> on one node.  Raises ConnectionError / TimeoutError."""
        if node in self.blocked:
            await asyncio.sleep(self.timeout)
            raise TimeoutError(f"{node} unreachable (partition)")
        try:
            async with self._session.post(f"http://{node}/client/{method}", json=payload,
                                          timeout=aiohttp.ClientTimeout(total=self.timeout)) as r:
                if r.status != 200:
                    raise ConnectionError(f"HTTP {r.status}")
                return await r.json()
        except asyncio.TimeoutError:
            raise TimeoutError(f"{node} {method} timeout")
        except aiohttp.ClientError as e:
            raise ConnectionError(repr(e))

    async def caller(self, client_id, node, method, payload):
        return await self.raw(node, method, payload)

    async def get(self, key, node=None, **kw):
        return await self.raw(node or self.nodes[0], "client_get", {"key": key, **kw})

    async def put(self, key, value, context=None, node=None, **kw):
        return await self.raw(node or self.nodes[0], "client_put", {"key": key, "value": value, "context": context or {}, **kw})

    async def delete(self, key, context=None, node=None, **kw):
        return await self.raw(node or self.nodes[0], "client_delete", {"key": key, "context": context or {}, **kw})

    async def crdt(self, key, ctype, op, arg=None, node=None, **kw):
        return await self.raw(node or self.nodes[0], "crdt_update", {"key": key, "type": ctype, "op": op, "arg": arg, **kw})

    async def json(self, node, path):
        async with self._session.get(f"http://{node}{path}", timeout=aiohttp.ClientTimeout(total=self.timeout * 2)) as r:
            return await r.json()

    async def post_json(self, node, path, body):
        async with self._session.post(f"http://{node}{path}", json=body, timeout=aiohttp.ClientTimeout(total=self.timeout)) as r:
            return await r.json()


# ---------------------------------------------------------------- demo apps
def merge_cart(siblings):
    items = set()
    for s in siblings:
        for it in (s.get("value") or {}).get("items", []):
            items.add(json.dumps(it, sort_keys=True))
    return {"items": [json.loads(i) for i in sorted(items)]}


def merge_profile(siblings):
    """Field-wise, application-defined merge:
    * list fields  -> union (e.g. interests, addresses)
    * numeric      -> max  (e.g. login_count, a monotonic counter)
    * other scalars-> if siblings disagree, keep the lexicographically largest
                      value and record all candidates under ``_conflicts`` so the
                      user can resolve them in the UI."""
    out, conflicts = {}, {}
    for s in siblings:
        for f, v in (s.get("value") or {}).items():
            if f == "_conflicts":
                continue
            if f not in out:
                out[f] = v
                continue
            cur = out[f]
            if isinstance(cur, list) and isinstance(v, list):
                seen = {json.dumps(x, sort_keys=True) for x in cur}
                out[f] = cur + [x for x in v if json.dumps(x, sort_keys=True) not in seen]
            elif isinstance(cur, (int, float)) and isinstance(v, (int, float)) and not isinstance(cur, bool):
                out[f] = max(cur, v)
            elif cur != v:
                cands = conflicts.setdefault(f, [cur])
                if v not in cands:
                    cands.append(v)
                out[f] = max(cands, key=lambda x: json.dumps(x, sort_keys=True))
    if conflicts:
        out["_conflicts"] = conflicts
    for f, v in out.items():
        if isinstance(v, list):
            out[f] = sorted(v, key=lambda x: json.dumps(x, sort_keys=True))
    return out


class Cart:
    """Shopping-cart demo client: siblings are merged by union (Dynamo's cart)."""

    def __init__(self, client: PhoenixClient, cart_id: str, node=None):
        self.c, self.key, self.node = client, f"cart:{cart_id}", node

    async def read(self):
        r = await self.c.get(self.key, node=self.node)
        sibs = r.get("siblings", [])
        return merge_cart(sibs), r.get("context", {}), len(sibs)

    async def add(self, item):
        cart, ctx, _ = await self.read()
        if item not in cart["items"]:
            cart["items"].append(item)
        return await self.c.put(self.key, cart, ctx, node=self.node)

    async def resolve(self):
        """Merge siblings (if any) and write the merged cart back with the
        returned context, which supersedes all siblings."""
        cart, ctx, n = await self.read()
        if n > 1:
            await self.c.put(self.key, cart, ctx, node=self.node)
        return cart, n


class Profile:
    def __init__(self, client: PhoenixClient, user: str, node=None):
        self.c, self.key, self.node = client, f"profile:{user}", node

    async def update(self, **fields):
        r = await self.c.get(self.key, node=self.node)
        prof = merge_profile(r.get("siblings", []))
        prof.update(fields)
        return await self.c.put(self.key, prof, r.get("context", {}), node=self.node)

    async def read(self):
        r = await self.c.get(self.key, node=self.node)
        return merge_profile(r.get("siblings", [])), len(r.get("siblings", []))
