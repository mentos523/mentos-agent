#!/usr/bin/env python3
"""mentos sandbox watcher supervisor (container PID 1).

Scans /workspace/watchers/<name>/watcher.json every few seconds and keeps
enabled watchers running in the foreground: crash restart with backoff,
per-watcher log file, heartbeat + status ledger on disk.

watcher.json: {"command": "python3 run.py", "enabled": true,
               "restart": "always"|"never", "env": {"K": "V"}}
Watchers must stay in the foreground (no daemonizing / double-fork).
"""
import json, os, shlex, signal, subprocess, sys, time
from pathlib import Path

BASE = Path(os.environ.get("WATCHERS_BASE", "/workspace/watchers"))
SCAN_SEC = 3
LOG_MAX = 5 * 1024 * 1024
STOP = False


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())


def atomic_write(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2))
    tmp.replace(path)


class Watcher:
    def __init__(self, name, directory):
        self.name = name
        self.dir = directory
        self.proc = None
        self.started_at = None
        self.restarts = 0
        self.backoff = 2
        self.next_start = 0
        self.last_exit_code = None
        self.last_exit_at = None
        self.error = None
        self.log_fh = None

    def log_path(self):
        return self.dir / "logs" / "watcher.log"

    def slog(self, msg):
        try:
            p = self.log_path()
            p.parent.mkdir(parents=True, exist_ok=True)
            if p.exists() and p.stat().st_size > LOG_MAX:
                p.replace(p.with_suffix(".log.1"))
            with p.open("a") as f:
                f.write(f"[{now()}] [supervisor] {msg}\n")
        except OSError as e:
            print(f"watcher {self.name} log error: {e}", file=sys.stderr)

    def start(self, cfg):
        cmd = cfg.get("command")
        if not cmd:
            self.error = "watcher.json missing 'command'"
            return
        env = dict(os.environ)
        env.update({str(k): str(v) for k, v in (cfg.get("env") or {}).items()})
        env["WATCHER_NAME"] = self.name
        p = self.log_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        if p.exists() and p.stat().st_size > LOG_MAX:
            p.replace(p.with_suffix(".log.1"))
        self.log_fh = p.open("ab")
        # exec directly (no shell wrapper) so pid == watcher process and
        # kill/restart semantics are exact; complex startup goes in a
        # run.sh script the command points at.
        argv = shlex.split(cmd) if isinstance(cmd, str) else list(cmd)
        try:
            self.proc = subprocess.Popen(
                argv, cwd=str(self.dir), env=env,
                stdout=self.log_fh, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True)
        except OSError as e:
            self.error = f"spawn failed: {e}"
            self.next_start = time.time() + self.backoff
            self.backoff = min(self.backoff * 2, 60)
            return
        self.error = None
        self.started_at = now()
        self.slog(f"started pid={self.proc.pid} cmd={cmd!r}")

    def stop(self, reason):
        if self.proc and self.proc.poll() is None:
            self.slog(f"stopping pid={self.proc.pid} ({reason})")
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(self.proc.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
                self.proc.wait(timeout=5)
        self.proc = None
        if self.log_fh:
            self.log_fh.close()
            self.log_fh = None


def load_configs():
    configs = {}
    if not BASE.exists():
        return configs
    for d in sorted(BASE.iterdir()):
        cfg_file = d / "watcher.json"
        if not d.is_dir() or d.name.startswith(".") or not cfg_file.exists():
            continue
        try:
            cfg = json.loads(cfg_file.read_text())
            if not isinstance(cfg, dict):
                raise ValueError("watcher.json is not an object")
        except (OSError, ValueError) as e:
            cfg = {"enabled": False, "_error": f"bad watcher.json: {e}"}
        configs[d.name] = (d, cfg)
    return configs


def main():
    global STOP
    BASE.mkdir(parents=True, exist_ok=True)

    def on_signal(signum, frame):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    watchers = {}
    print(f"[{now()}] watcher supervisor up pid={os.getpid()} base={BASE}", flush=True)
    while not STOP:
        configs = load_configs()
        # stop removed watchers
        for name in list(watchers):
            if name not in configs:
                watchers[name].stop("unregistered")
                del watchers[name]
        status = {}
        for name, (directory, cfg) in configs.items():
            w = watchers.setdefault(name, Watcher(name, directory))
            w.dir = directory
            enabled = bool(cfg.get("enabled", True)) and "_error" not in cfg
            if cfg.get("_error"):
                w.error = cfg["_error"]
            # reap / restart
            if w.proc is not None and w.proc.poll() is not None:
                rc = w.proc.returncode
                w.last_exit_code = rc
                w.last_exit_at = now()
                uptime_ok = False
                w.slog(f"exited rc={rc}")
                w.proc = None
                if w.log_fh:
                    w.log_fh.close(); w.log_fh = None
                if enabled and cfg.get("restart", "always") == "always":
                    w.restarts += 1
                    w.next_start = time.time() + w.backoff
                    w.backoff = min(w.backoff * 2, 60)
            if enabled and w.proc is None and time.time() >= w.next_start:
                w.start(cfg)
                if w.proc is not None:
                    # reset backoff after a start that survives a scan cycle
                    w.backoff = 2
            if not enabled and w.proc is not None:
                w.stop("disabled")
            state = ("running" if w.proc and w.proc.poll() is None
                     else "error" if w.error
                     else "disabled" if not enabled
                     else "waiting-restart")
            entry = {
                "state": state, "enabled": enabled,
                "pid": w.proc.pid if w.proc and w.proc.poll() is None else None,
                "started_at": w.started_at, "restarts": w.restarts,
                "last_exit_code": w.last_exit_code,
                "last_exit_at": w.last_exit_at, "error": w.error,
                "command": cfg.get("command"),
                "log": str(w.log_path()),
            }
            status[name] = entry
            try:
                atomic_write(directory / "heartbeat.json",
                             {"name": name, "updated_at": now(), **entry})
            except OSError:
                pass
        try:
            atomic_write(BASE / "status.json", {
                "updated_at": now(), "supervisor_pid": os.getpid(),
                "watchers": status})
            atomic_write(BASE / "supervisor-heartbeat.json", {
                "pid": os.getpid(), "updated_at": now(),
                "watchers": sorted(status)})
        except OSError as e:
            print(f"status write error: {e}", file=sys.stderr)
        for _ in range(SCAN_SEC * 2):
            if STOP:
                break
            time.sleep(0.5)
    for w in watchers.values():
        w.stop("supervisor shutdown")
    print(f"[{now()}] watcher supervisor down", flush=True)


if __name__ == "__main__":
    main()
