"""Launch and manage a local distributed cache cluster (coordinator + shards x nodes) as subprocesses."""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATE_DIR = ROOT / ".cluster"
STATE_FILE = STATE_DIR / "state.json"
HOST = "127.0.0.1"


def load_state() -> dict:
    if not STATE_FILE.exists():
        sys.exit("no cluster state found; run `start` first")
    return json.loads(STATE_FILE.read_text())


def save_state(state: dict) -> None:
    STATE_FILE.write_text(json.dumps(state, indent=2))


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def spawn(name: str, args: list[str]) -> int:
    log = open(STATE_DIR / "logs" / f"{name}.log", "ab")
    proc = subprocess.Popen([sys.executable, *args], cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
    return proc.pid


def node_args(node: dict, max_memory: str) -> list[str]:
    args = ["-m", "cache.node", "--id", node["id"], "--shard", str(node["shard"]), "--host", HOST,
            "--port", str(node["port"]), "--admin-port", str(node["admin_port"]), "--max-memory", max_memory]
    if node["initial_role"] == "replica":
        args += ["--role", "replica", "--primary", node["initial_primary"]]
    return args


def http_json(url: str, timeout: float = 0.5):
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read())


def wait_http(url: str, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            http_json(url)
            return
        except OSError:
            time.sleep(0.1)
    sys.exit(f"timed out waiting for {url}")


def cmd_start(args) -> None:
    if STATE_FILE.exists() and any(alive(p) for p in load_state()["pids"].values()):
        sys.exit("cluster already running; run `stop` first")
    (STATE_DIR / "logs").mkdir(parents=True, exist_ok=True)
    nodes, topology = [], {"shards": []}
    port = args.base_port
    for s in range(args.shards):
        members = []
        for r in range(args.replicas + 1):
            node = {"id": f"s{s}n{r}", "shard": s, "port": port, "admin_port": port + 1000,
                    "initial_role": "primary" if r == 0 else "replica",
                    "initial_primary": None if r == 0 else f"{HOST}:{members[0]['port']}"}
            members.append(node)
            port += 1
        nodes += members
        topology["shards"].append({"id": s, "nodes": [
            {"id": n["id"], "host": HOST, "port": n["port"], "admin_port": n["admin_port"]} for n in members]})
    (STATE_DIR / "topology.json").write_text(json.dumps(topology, indent=2))
    pids = {}
    for node in nodes:
        pids[node["id"]] = spawn(node["id"], node_args(node, args.max_memory))
    for node in nodes:
        wait_http(f"http://{HOST}:{node['admin_port']}/health")
    pids["coordinator"] = spawn("coordinator", ["-m", "cache.coordinator", "--topology", str(STATE_DIR / "topology.json"),
                                                "--port", str(args.coordinator_port), "--heartbeat", str(args.heartbeat)])
    save_state({"nodes": nodes, "pids": pids, "coordinator_port": args.coordinator_port, "max_memory": args.max_memory})
    wait_http(f"http://{HOST}:{args.coordinator_port}/cluster")
    print(f"cluster up: {args.shards} shards x {args.replicas + 1} nodes, coordinator http://{HOST}:{args.coordinator_port}")
    cmd_status(args)


def cmd_status(_args) -> None:
    state = load_state()
    try:
        cmap = http_json(f"http://{HOST}:{state['coordinator_port']}/cluster")
        print(f"epoch {cmap['epoch']}")
        for s in cmap["shards"]:
            print(f"  shard {s['id']}: {s['status']:4} primary={s['primary']} replicas={s['replicas']}")
    except OSError:
        print("coordinator unreachable")
    for node in state["nodes"]:
        pid = state["pids"].get(node["id"])
        try:
            h = http_json(f"http://{HOST}:{node['admin_port']}/health")
            info = f"{h['role']:7} offset={h['offset']} epoch={h['epoch']} primary={h['primary']}"
        except OSError:
            info = "unreachable"
        print(f"  {node['id']} :{node['port']} pid={pid} {'up' if pid and alive(pid) else 'DOWN':4} {info}")


def cmd_kill(args) -> None:
    state = load_state()
    pid = state["pids"].get(args.node)
    if not pid or not alive(pid):
        sys.exit(f"{args.node} is not running")
    os.kill(pid, signal.SIGKILL)
    print(f"killed {args.node} (pid {pid})")


def cmd_restart(args) -> None:
    state = load_state()
    node = next((n for n in state["nodes"] if n["id"] == args.node), None)
    if node is None:
        sys.exit(f"unknown node {args.node}")
    if alive(state["pids"].get(args.node, 0)):
        sys.exit(f"{args.node} is still running")
    state["pids"][args.node] = spawn(node["id"], node_args(node, state["max_memory"]))
    save_state(state)
    wait_http(f"http://{HOST}:{node['admin_port']}/health")
    print(f"restarted {args.node}; the coordinator will re-point it to the current primary")


def cmd_stop(_args) -> None:
    state = load_state()
    for name, pid in state["pids"].items():
        if alive(pid):
            os.kill(pid, signal.SIGTERM)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and any(alive(p) for p in state["pids"].values()):
        time.sleep(0.1)
    for pid in state["pids"].values():
        if alive(pid):
            os.kill(pid, signal.SIGKILL)
    STATE_FILE.unlink()
    print("cluster stopped")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    start = sub.add_parser("start")
    start.add_argument("--shards", type=int, default=3)
    start.add_argument("--replicas", type=int, default=1)
    start.add_argument("--base-port", type=int, default=7000)
    start.add_argument("--coordinator-port", type=int, default=9000)
    start.add_argument("--max-memory", default="100MB")
    start.add_argument("--heartbeat", type=float, default=1.0)
    sub.add_parser("status")
    sub.add_parser("stop")
    for name in ("kill", "restart"):
        sub.add_parser(name).add_argument("node", help="node id, e.g. s0n0")
    args = p.parse_args()
    {"start": cmd_start, "status": cmd_status, "stop": cmd_stop, "kill": cmd_kill, "restart": cmd_restart}[args.command](args)


if __name__ == "__main__":
    main()
