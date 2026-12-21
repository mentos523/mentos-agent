#!/usr/bin/env python3
"""Register / start / stop / inspect mentos sandbox watchers.

Usage (inside the sandbox):
  python3 /opt/mentos-watcher/watcherctl.py register <name> --command "python3 run.py"
  python3 /opt/mentos-watcher/watcherctl.py start|stop|unregister <name>
  python3 /opt/mentos-watcher/watcherctl.py status [name]
  python3 /opt/mentos-watcher/watcherctl.py logs <name> [-n 50]
  python3 /opt/mentos-watcher/watcherctl.py list

A watcher is /workspace/watchers/<name>/ containing your script(s) plus
watcher.json. The supervisor (container PID 1) picks changes up within
~3 seconds, restarts crashes with backoff, and writes logs/watcher.log,
heartbeat.json and /workspace/watchers/status.json.
"""
import argparse, json, os, re, sys
from pathlib import Path

BASE = Path(os.environ.get("WATCHERS_BASE", "/workspace/watchers"))
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")


def wdir(name):
    if not NAME_RE.match(name):
        sys.exit(f"bad watcher name: {name!r} (letters/digits/._- only)")
    return BASE / name


def load_cfg(name):
    f = wdir(name) / "watcher.json"
    if not f.exists():
        sys.exit(f"watcher {name!r} not registered (no {f})")
    return json.loads(f.read_text())


def save_cfg(name, cfg):
    d = wdir(name)
    d.mkdir(parents=True, exist_ok=True)
    (d / "logs").mkdir(exist_ok=True)
    tmp = d / "watcher.json.tmp"
    tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2) + "\n")
    tmp.replace(d / "watcher.json")


def cmd_register(args):
    cfg = {"command": args.command, "enabled": not args.disabled,
           "restart": args.restart}
    save_cfg(args.name, cfg)
    print(f"registered {args.name}: {cfg}  dir={wdir(args.name)}")
    print("supervisor picks it up within ~3s; check: watcherctl.py status " + args.name)


def cmd_toggle(args, enabled):
    cfg = load_cfg(args.name)
    cfg["enabled"] = enabled
    save_cfg(args.name, cfg)
    print(f"{args.name} {'enabled (starting)' if enabled else 'disabled (stopping)'}")


def cmd_unregister(args):
    f = wdir(args.name) / "watcher.json"
    if f.exists():
        f.unlink()
    print(f"unregistered {args.name} (files/logs kept in {wdir(args.name)})")


def read_status():
    f = BASE / "status.json"
    if not f.exists():
        return {}
    try:
        return json.loads(f.read_text())
    except ValueError:
        return {}


def cmd_status(args):
    st = read_status()
    watchers = st.get("watchers", {})
    names = [args.name] if args.name else sorted(
        set(watchers) | {d.name for d in BASE.iterdir()
                         if d.is_dir() and (d / "watcher.json").exists()}
        if BASE.exists() else set(watchers))
    if not names:
        print("no watchers registered")
        return
    print(f"supervisor pid={st.get('supervisor_pid')} updated_at={st.get('updated_at')}")
    for name in names:
        e = watchers.get(name, {})
        print(f"{name}: state={e.get('state', 'unknown')} pid={e.get('pid')} "
              f"restarts={e.get('restarts')} started_at={e.get('started_at')} "
              f"last_exit={e.get('last_exit_code')}@{e.get('last_exit_at')} "
              f"error={e.get('error')} cmd={e.get('command')!r}")


def cmd_logs(args):
    f = wdir(args.name) / "logs" / "watcher.log"
    if not f.exists():
        sys.exit(f"no log yet: {f}")
    lines = f.read_text(errors="replace").splitlines()
    print("\n".join(lines[-args.n:]))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("register"); r.add_argument("name")
    r.add_argument("--command", required=True)
    r.add_argument("--restart", choices=["always", "never"], default="always")
    r.add_argument("--disabled", action="store_true")
    for c in ("start", "stop", "unregister"):
        s = sub.add_parser(c); s.add_argument("name")
    s = sub.add_parser("status"); s.add_argument("name", nargs="?")
    sub.add_parser("list")
    lg = sub.add_parser("logs"); lg.add_argument("name")
    lg.add_argument("-n", type=int, default=50)
    args = p.parse_args()
    if args.cmd == "register":
        cmd_register(args)
    elif args.cmd == "start":
        cmd_toggle(args, True)
    elif args.cmd == "stop":
        cmd_toggle(args, False)
    elif args.cmd == "unregister":
        cmd_unregister(args)
    elif args.cmd in ("status", "list"):
        cmd_status(args if args.cmd == "status" else argparse.Namespace(name=None))
    elif args.cmd == "logs":
        cmd_logs(args)


if __name__ == "__main__":
    main()
