#!/usr/bin/env bash
set -euo pipefail

if [[ $# -eq 0 ]]; then
  echo "usage: with_test_sshd.sh COMMAND [ARG ...]" >&2
  exit 2
fi

real_ssh=$(command -v ssh) || {
  echo "ssh client not found" >&2
  exit 2
}
sshd=$(command -v sshd || true)
if [[ -z "$sshd" && -x /usr/sbin/sshd ]]; then
  sshd=/usr/sbin/sshd
fi
if [[ -z "$sshd" ]]; then
  echo "sshd server not found; release integration tests require OpenSSH" >&2
  exit 2
fi
ssh_keygen=$(command -v ssh-keygen) || {
  echo "ssh-keygen not found" >&2
  exit 2
}

work=$(mktemp -d "${TMPDIR:-/tmp}/agentfs-test-sshd.XXXXXX")
server_pid=
cleanup() {
  if [[ -n "$server_pid" ]]; then
    kill -TERM "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf -- "$work"
}
trap cleanup EXIT INT TERM

"$ssh_keygen" -q -t ed25519 -N "" -f "$work/host_key"
"$ssh_keygen" -q -t ed25519 -N "" -f "$work/client_key"
cp -- "$work/client_key.pub" "$work/authorized_keys"

port=$(python3 - <<'PY'
import socket

with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
)

cat >"$work/sshd_config" <<EOF
AddressFamily inet
ListenAddress 127.0.0.1
Port $port
HostKey $work/host_key
PidFile $work/sshd.pid
AuthorizedKeysFile $work/authorized_keys
PasswordAuthentication no
PubkeyAuthentication yes
AuthenticationMethods publickey
UsePAM no
StrictModes no
AllowUsers $(id -un)
MaxStartups 1000:30:1000
MaxSessions 1000
LoginGraceTime 30
LogLevel ERROR
EOF

"$sshd" -D -e -f "$work/sshd_config" >"$work/sshd.log" 2>&1 &
server_pid=$!

mkdir -p -- "$work/bin"
cat >"$work/bin/ssh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
port=${AGENTFS_TEST_SSH_PORT:?}
key=${AGENTFS_TEST_SSH_KEY:?}
real_ssh=${AGENTFS_REAL_SSH:?}
has_port=false
original=("$@")
index=0
while ((index < ${#original[@]})); do
  arg=${original[$index]}
  case "$arg" in
    -p)
      has_port=true
      index=$((index + 2))
      ;;
    -p[0-9]*)
      has_port=true
      index=$((index + 1))
      ;;
    -b|-c|-D|-E|-e|-F|-I|-i|-J|-L|-l|-m|-O|-o|-Q|-R|-S|-W|-w)
      index=$((index + 2))
      ;;
    -*)
      index=$((index + 1))
      ;;
    *)
      break
      ;;
  esac
done
args=(-F /dev/null -i "$key" -o IdentitiesOnly=yes -o BatchMode=yes
      -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null)
if [[ "$has_port" == false ]]; then
  args+=(-p "$port")
fi
if [[ -n "${AGENTFS_TEST_SSH_PROXY_COMMAND:-}" ]]; then
  args+=(-o "ProxyCommand=${AGENTFS_TEST_SSH_PROXY_COMMAND} %h %p")
else
  # Reuse one connection per host:port:user when no fault-relay proxy is
  # armed — per-op session setup on this harness costs ~3-4s, which is what
  # lets erasure coordination phases outrun their lease TTL under suite
  # load (the severed-upload resume flake class). Relay drills keep
  # per-op connections because the proxy delay/cut model needs them.
  args+=(-o ControlMaster=auto -o ControlPersist=60
         -o "ControlPath=${AGENTFS_TEST_SSH_WORK:?}/ctl-%h-%p-%r")
fi
exec "$real_ssh" "${args[@]}" "${original[@]}"
EOF
chmod 700 "$work/bin/ssh"

export AGENTFS_TEST_SSH_PORT="$port"
export AGENTFS_TEST_SSH_KEY="$work/client_key"
export AGENTFS_TEST_SSH_WORK="$work"
export AGENTFS_REAL_SSH="$real_ssh"
export AGENTFS_SSH_BINARY="$work/bin/ssh"
export PATH="$work/bin:$PATH"

ready=false
for _ in $(seq 1 100); do
  if ssh -q "$(id -un)@localhost" true >/dev/null 2>&1; then
    ready=true
    break
  fi
  if ! kill -0 "$server_pid" 2>/dev/null; then
    cat "$work/sshd.log" >&2
    exit 1
  fi
  sleep 0.1
done
if [[ "$ready" == false ]]; then
  cat "$work/sshd.log" >&2
  echo "isolated test sshd did not become ready on 127.0.0.1:$port" >&2
  exit 1
fi

echo "Using isolated loopback sshd on port $port with MaxStartups=1000"
"$@"
