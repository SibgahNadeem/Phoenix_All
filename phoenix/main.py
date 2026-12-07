"""Entry point of a Phoenix storage node.

    python -m phoenix.main --id=n1 --zone=A --listen=0.0.0.0:7001 --advertise=192.168.1.10:7001 --data=/data

Parameters (N, R, W, V, PHOENIX_T_DEAD, ...) come from environment variables,
see phoenix/config.py and deploy/.env.example."""
from __future__ import annotations

import argparse
import asyncio
import os
import signal

from aiohttp import web

from .config import Config
from .node import Node
from .runtime import RealRuntime
from .server import create_app
from .storage import SqliteDisk
from .transport import HttpTransport


def parse(argv=None):
    ap = argparse.ArgumentParser(description="Phoenix storage node")
    ap.add_argument("--id", required=True)
    ap.add_argument("--zone", required=True)
    ap.add_argument("--listen", default="0.0.0.0:7001")
    ap.add_argument("--advertise", required=True, help="host:port reachable from the OTHER computer (never a container IP)")
    ap.add_argument("--data", default="/data")
    ap.add_argument("--seeds", default=os.environ.get("SEEDS", ""), help="comma-separated host:port list")
    ap.add_argument("--sync", default=os.environ.get("PHOENIX_SQLITE_SYNC", "FULL"), help="SQLite synchronous mode (FULL = fsync before ack)")
    return ap.parse_args(argv)


async def amain(a):
    cfg = Config.from_env()
    disk = SqliteDisk(os.path.join(a.data, f"phoenix-{a.id}.db"), synchronous=a.sync)
    tr = HttpTransport(secret=cfg.secret)
    await tr.start()
    seeds = [s.strip() for s in a.seeds.split(",") if s.strip()]
    node = Node(a.id, a.zone, a.advertise, cfg, disk, tr, RealRuntime(), seeds=seeds,
                seed=int.from_bytes(os.urandom(4), "big"))
    tr.zone_of = lambda nid: node.membership.zone(nid) if hasattr(node, "membership") else None
    await node.start()
    app = create_app(node)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    host, port = a.listen.rsplit(":", 1)
    site = web.TCPSite(runner, host, int(port), backlog=1024)
    await site.start()
    print(f"phoenix node {a.id} zone={a.zone} listening on {a.listen}, advertising {a.advertise}, seeds={seeds}", flush=True)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    await stop.wait()
    await node.stop()
    await runner.cleanup()
    await tr.close()
    disk.close()


def main(argv=None):
    asyncio.run(amain(parse(argv)))


if __name__ == "__main__":
    main()
