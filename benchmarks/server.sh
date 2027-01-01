#!/usr/bin/env bash
# Runs B1 to B6 on a rented Ubuntu server. benchmarks/README.md explains the steps.
set -euo pipefail

repository=https://github.com/AP3008/ORKA.git
home=/opt/orka-benchmarks
unit=orka-benchmarks
latest=$home/log.txt

fail() {
  echo "$*" >&2
  exit 1
}

install_missing() {
  local packages=()
  command -v git >/dev/null || packages+=(git ca-certificates)
  command -v docker >/dev/null || packages+=(docker.io)
  dpkg -s openjdk-25-jdk-headless >/dev/null 2>&1 || packages+=(openjdk-25-jdk-headless)
  if ((${#packages[@]})); then
    echo "Installing from Ubuntu's own packages: ${packages[*]}"
    export DEBIAN_FRONTEND=noninteractive
    apt-get -qq -o DPkg::Lock::Timeout=600 update
    apt-get -qq -y -o DPkg::Lock::Timeout=600 install "${packages[@]}" >/dev/null
  fi
}

cpu_times() {
  awk '/^cpu /{for (i = 2; i <= 9; i++) total += $i; print total - $5 - $6, total}' /proc/stat
}

check_machine() {
  local cpus disk
  case "$1" in
    full) cpus=8 disk=40 ;;
    smoke) cpus=2 disk=10 ;;
  esac
  (($(nproc) >= cpus)) || fail "Refused: $1 needs at least $cpus CPUs, and this machine has $(nproc)."
  (($(awk '/^MemTotal/{print int($2 / 1048576)}' /proc/meminfo) >= 14)) ||
    fail "Refused: the benchmarks need a machine with 16 GB of memory or more."
  (($(df --output=avail -BG /var/lib | tail -n 1 | tr -dc 0-9) >= disk)) ||
    fail "Refused: $1 needs $disk GB of free disk space."
  if [[ "$1" == full && ! -d "$results" && -e /run/reboot-required ]]; then
    fail "Refused: Ubuntu waits for a reboot. Reboot now, because a new kernel in the middle would end the set."
  fi
  if command -v docker >/dev/null && [[ -n "$(docker ps -q)" ]]; then
    fail "Refused: other containers are running. See docker ps."
  fi
  local busy total busy_later total_later percent
  read -r busy total < <(cpu_times)
  sleep 10
  read -r busy_later total_later < <(cpu_times)
  percent=$((100 * (busy_later - busy) / (total_later - total)))
  ((percent < 10)) ||
    fail "Refused: other work uses $percent% of the CPUs. A new server may still be updating itself. Try again in some minutes."
}

has_private_ports() {
  [[ "$(docker network inspect bridge \
    --format '{{index .Options "com.docker.network.bridge.host_binding_ipv4"}}')" == 127.0.0.1 ]]
}

keep_ports_private() {
  local config=/etc/docker/daemon.json
  if ! has_private_ports; then
    if [[ ! -e "$config" ]]; then
      mkdir -p /etc/docker
      echo '{"ip": "127.0.0.1"}' >"$config"
    fi
    systemctl restart docker
    has_private_ports ||
      fail "Refused: add \"ip\": \"127.0.0.1\" to $config, or Kafka and PostgreSQL are open to the internet."
  fi
}

get_code() {
  if [[ ! -d "$clone" ]]; then
    rm -rf "${clone:?}.new"
    git clone --quiet "$repository" "$clone.new"
    git -C "$clone.new" checkout --quiet --detach "$commit"
    mv "$clone.new" "$clone"
  fi
  if [[ "$(git -C "$clone" rev-parse HEAD)" != "$commit" || -n "$(git -C "$clone" status --porcelain)" ]]; then
    fail "Refused: $clone has changed files or another commit."
  fi
}

start() {
  systemctl stop apt-daily.timer apt-daily-upgrade.timer
  systemctl reset-failed "$unit" 2>/dev/null || true
  rm -f "${archive:?}"
  mkdir -p "$results"
  touch "$log"
  ln -sfn "$log" "$latest"
  systemd-run --quiet --unit="$unit" \
    --property=KillSignal=SIGKILL \
    --property=ExecStopPost="/bin/bash $clone/benchmarks/server.sh remove-containers" \
    --property=StandardOutput="append:$log" \
    --property=StandardError="append:$log" \
    --setenv=HOME=/root \
    --setenv=JAVA_HOME="$(dpkg -L openjdk-25-jdk-headless | sed -n 's|/bin/javac$||p')" \
    /bin/bash "$clone/benchmarks/server.sh" work "$commit" "$size"
}

work() {
  local status=0
  cd "$clone"
  ./gradlew -q --console=plain :benchmarks:run --args="$size all" || status=$?
  tar -czf "$archive.new" --exclude=unfinished -C "$(dirname "$results")" "$(basename "$results")"
  mv "$archive.new" "$archive"
  exit "$status"
}

remove_containers() {
  local containers
  while mapfile -t containers < <(docker ps -aq --filter label=org.testcontainers=true) &&
    ((${#containers[@]})); do
    docker rm -fv "${containers[@]}" >/dev/null 2>&1 || sleep 1
  done
}

state() {
  systemctl show --property=ActiveState --value "$unit"
}

watch_progress() {
  echo "The benchmarks run in the background. You can close this connection."
  echo "To see the progress again, or to continue after a stop, run the same command again."
  echo "To stop: systemctl stop $unit. The whole log: $latest"
  local pid
  pid=$(systemctl show --property=MainPID --value "$unit")
  if ((pid)); then
    tail -n +1 -f --pid="$pid" "$log" | grep --line-buffered -E '^20[0-9-]+T|^Exception' || true
  fi
  while [[ "$(state)" != inactive && "$(state)" != failed ]]; do
    sleep 1
  done
  if [[ -f "$archive" ]]; then
    local address
    read -r _ _ address _ <<<"${SSH_CONNECTION:-}"
    echo "To download the files, run this on your own computer:"
    echo "scp '${SUDO_USER:-root}@[${address:-ADDRESS-OF-THE-SERVER}]:$archive' ."
  fi
  if [[ "$(state)" == failed || ! -f "$archive" ]]; then
    fail "The benchmarks stopped early. The reason is in $latest, and all files so far are in $results."
  fi
  echo "Everything is done."
}

case "${1:-}" in
  install) install_missing; exit ;;
  remove-containers) remove_containers; exit ;;
  work) action=work; shift ;;
  *) action=run ;;
esac

commit=${1:-}
size=${2:-full}
if [[ ! "$commit" =~ ^[0-9a-f]{40}$ || ! "$size" =~ ^(full|smoke)$ ]]; then
  fail "Use: bash server.sh <full commit id> [full|smoke]"
fi
clone=$home/$commit
results=$clone/benchmarks/results/all-$size
log=$results/log.txt
archive=$home/orka-benchmarks-${commit:0:7}-$size.tar.gz

if [[ "$action" == work ]]; then
  work
fi
if ((EUID)); then
  exec sudo --preserve-env=SSH_CONNECTION bash "$0" "$@"
fi
if [[ "$(state)" == inactive || "$(state)" == failed ]]; then
  check_machine "$size"
  install_missing
  keep_ports_private
  get_code
  docker info >/dev/null || fail "Docker doesn't run."
  start
elif [[ "$(readlink "$latest")" != "$log" ]]; then
  fail "The benchmarks already run with another commit or size. See $latest."
fi
watch_progress
