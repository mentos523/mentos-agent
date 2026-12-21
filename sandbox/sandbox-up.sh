#!/usr/bin/env bash
# mentos sandbox bring-up (idempotent). Run on your host as your user.
# Container: mentos-sandbox | network: mentos-sandbox-net 172.30.0.0/24
# Boundary (2026-12-18 watchdog foundation): workspace RW volume,
# mentos-home RO, credentials RO (/credentials), watcher tools RO
# (/opt/mentos-watcher); internet egress OK; private LAN + host ports
# blocked EXCEPT allowlist below; memory 2G / cpu 2 / pids 512,
# cap-drop ALL + apt/sudo 所需 caps（no-new-privileges 会让 sudo 失效、
# apt 自装不了，2026-12-18 用户令修）。Container PID 1 = watcher supervisor
# (keeps /workspace/watchers/* running, crash-restart, logs, heartbeat).
#
# Allowlist (sandbox -> target service only, everything else private denied):
#   172.30.0.1:5230/tcp  example note service on host (customize allowlist
#                          for your own services; token via /credentials)
#   172.30.0.1:8080/tcp  local model llama-server on host gateway
#   DNS via docker embedded resolver 127.0.0.11 (verified)
set -euo pipefail
D="sudo -n docker"
NET=mentos-sandbox-net
SUBNET=172.30.0.0/24
WS="$HOME/mentos-sandbox/workspace"
CRED="$HOME/mentos-sandbox/credentials"
WATCHER_TOOLS="$HOME/mentos/sandbox"
mkdir -p "$WS/watchers" "$HOME/mentos-sandbox/home-local" "$CRED" "$HOME/mentos-sandbox/usr-local" "$WS/.apt-cache"
chmod 700 "$CRED"
# watcher guide where mentos will look for it (refresh each bring-up)
if [ -f "$WATCHER_TOOLS/WATCHERS.md" ]; then
  cp "$WATCHER_TOOLS/WATCHERS.md" "$WS/watchers/README.md"
fi
# credentials guide (values themselves are provisioned separately, never
# by this script)
if [ -f "$WATCHER_TOOLS/credentials-README.md" ]; then
  cp "$WATCHER_TOOLS/credentials-README.md" "$CRED/README.md"
  chmod 644 "$CRED/README.md"
fi

# --- network ---
if ! $D network inspect "$NET" >/dev/null 2>&1; then
  $D network create --driver bridge --subnet "$SUBNET" --gateway 172.30.0.1 "$NET" >/dev/null
  echo "network $NET created"
fi

# --- egress firewall: internet yes, private LAN / host no, allowlist yes ---
add_rule() { # chain args...
  local chain=$1; shift
  if ! sudo -n iptables -C "$chain" "$@" 2>/dev/null; then
    sudo -n iptables -I "$chain" 1 "$@"
    echo "iptables $chain $*"
  fi
}
# allow rules must sit ABOVE the private-drop rules: delete any existing
# copy, then insert at top. Drops are added first so a fresh boot (no
# rules yet) also ends with allows on top. Re-runs are idempotent.
force_top_rule() { # chain args...
  local chain=$1; shift
  while sudo -n iptables -C "$chain" "$@" 2>/dev/null; do
    sudo -n iptables -D "$chain" "$@"
  done
  sudo -n iptables -I "$chain" 1 "$@"
  echo "iptables(top) $chain $*"
}
for dst in 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 100.64.0.0/10 169.254.0.0/16; do
  add_rule DOCKER-USER -s "$SUBNET" -d "$dst" -j DROP
done
# host itself: INPUT from sandbox subnet drop (except local-model allow below).
add_rule INPUT -s "$SUBNET" -j DROP
# allowlist on top
force_top_rule DOCKER-USER -s "$SUBNET" -d 172.30.0.1/32 -p tcp --dport 5230 -j ACCEPT
force_top_rule INPUT -s "$SUBNET" -d 172.30.0.1/32 -p tcp --dport 8080 -j ACCEPT

# --- image ---
if ! $D image inspect mentos-sandbox:1 >/dev/null 2>&1; then
  $D build -t mentos-sandbox:1 "$HOME/mentos/sandbox"
fi

# --- container (recreate on mount/cmd drift; workspace+home-local persist,
#     apt-installed layer does not) ---
want_cmd='[python3 /opt/mentos-watcher/watcher_supervisor.py]'
need_create=1
if $D container inspect mentos-sandbox >/dev/null 2>&1; then
  mounts=$($D container inspect -f '{{range .Mounts}}{{.Destination}} {{end}}' mentos-sandbox)
  cmd=$($D container inspect -f '{{.Config.Cmd}}' mentos-sandbox)
  if [[ "$mounts" == *"/credentials"* && "$mounts" == *"/opt/mentos-watcher"* \
        && "$mounts" == *"/usr/local"* && "$cmd" == "$want_cmd" ]]; then
    need_create=0
    state=$($D container inspect -f '{{.State.Status}}' mentos-sandbox)
    [ "$state" = "running" ] || $D start mentos-sandbox >/dev/null
    echo "container mentos-sandbox $state (definition current)"
  else
    echo "container mentos-sandbox definition drift (mounts: $mounts cmd: $cmd), recreating"
    $D rm -f mentos-sandbox >/dev/null
  fi
fi
if [ "$need_create" = 1 ]; then
  $D run -d --name mentos-sandbox --hostname mentos-sandbox \
    --network "$NET" --restart unless-stopped \
    --memory=2g --memory-swap=2g --cpus=2 --pids-limit=512 \
    --cap-drop ALL --cap-add CHOWN --cap-add DAC_OVERRIDE --cap-add FOWNER --cap-add SETUID --cap-add SETGID --cap-add AUDIT_WRITE \
    -v "$WS:/workspace" \
    -v "$HOME/mentos-sandbox/home-local:/home/mentos/.local" \
    -v "$HOME/mentos-sandbox/usr-local:/usr/local" \
    -v "$HOME/mentos-home:/mentos-home:ro" \
    -v "$CRED:/credentials:ro" \
    -v "$WATCHER_TOOLS:/opt/mentos-watcher:ro" \
    mentos-sandbox:1 python3 /opt/mentos-watcher/watcher_supervisor.py >/dev/null
  echo "container mentos-sandbox created"
fi
# apt 安装持久化：重建后按记录重装（pip/npm 在 ~/.local 卷天然持久）
if [ -s "$WS/.mentos-apt-packages.txt" ]; then
  pkgs=$(tr '\n' ' ' < "$WS/.mentos-apt-packages.txt")
  $D exec mentos-sandbox bash -lc "sudo apt-get update -qq && sudo apt-get install -y --no-install-recommends $pkgs" || echo "apt reinstall partial failure: $pkgs"
fi
sleep 2
$D exec mentos-sandbox bash -lc 'echo sandbox-ok; id; python3 --version; ls /credentials /opt/mentos-watcher >/dev/null && echo mounts-ok'
