#!/usr/bin/env bash
# 在 Cloud Shell 里打开虚拟机上的实盘网页控制台：bash console.sh 虚拟机名
# 先在虚拟机上执行 sudo bash live.sh web。本脚本经 IAP 建 SSH 隧道，把 Cloud Shell 的
# 8080 端口转到虚拟机本机的 8788 端口，再用 Cloud Shell 的“网页预览”打开。
# 不需要带横线的参数。按 Ctrl+C 结束。
set -euo pipefail

PORT=8080
REMOTE=8788

die() {
  printf '错误：%s\n' "$*" >&2
  exit 1
}
command -v gcloud >/dev/null || die "没有找到 gcloud，请在 Cloud Shell 里运行"
command -v curl >/dev/null || die "没有找到 curl"
project=$(gcloud config get-value project 2>/dev/null || true)
[ -n "$project" ] || die "没有选定项目。请在谷歌云控制台顶部选好项目，再重新打开 Cloud Shell"

# Exit code 7 means nothing listens there. Anything else means something answers.
probe() {
  local code=0
  curl -s -o /dev/null --noproxy '*' -m "$1" "http://127.0.0.1:$PORT/" || code=$?
  return "$code"
}
code=0
probe 2 || code=$?
[ "$code" = 7 ] || die "Cloud Shell 的 $PORT 端口已被占用。请先结束占用它的程序，或关掉这个 Cloud Shell 标签页重开一个"

# Instance names and zones, matched exactly here rather than through a filter expression.
list=$(gcloud compute instances list --format='value(name,zone.basename())') ||
  die "读不到项目 $project 的虚拟机列表。请确认选对了项目；若提示未登录，先执行 gcloud auth login"
[ -n "$list" ] || die "项目 $project 里没有虚拟机。请在谷歌云控制台顶部选对项目"
mapfile -t rows <<<"$list"
instance=${1:-}
if [ -z "$instance" ]; then
  [ "${#rows[@]}" = 1 ] || die "项目 $project 里不止一台虚拟机，请写上名字，例如 bash console.sh japan-01"
  instance=${rows[0]%%[[:space:]]*}
fi
[[ $instance =~ ^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$ ]] || die "虚拟机名格式不对：$instance"
zones=()
for row in "${rows[@]}"; do
  read -r name zone <<<"$row"
  [ "$name" != "$instance" ] || zones+=("$zone")
done
[ "${#zones[@]}" = 1 ] || die "在项目 $project 里找不到唯一的虚拟机 $instance"
zone=${zones[0]}

# Reports once the console answers through the tunnel. Until the tunnel listens, curl
# exits with 7. Any other failure means the tunnel is up but the console is not.
watch_tunnel() {
  local code
  for _ in $(seq 120); do
    sleep 1
    code=0
    probe 5 || code=$?
    case $code in
    0)
      printf '\n隧道已建立。点 Cloud Shell 上方的“网页预览”按钮，选“在端口 %s 上预览”，再粘贴令牌。\n' "$PORT"
      printf '令牌在虚拟机上执行 sudo bash live.sh web 查看。用完按 Ctrl+C 结束。\n'
      return
      ;;
    7) ;;
    *)
      printf '\n隧道通了，但虚拟机上的控制台没有响应。请先在虚拟机上执行 sudo bash live.sh web\n'
      return
      ;;
    esac
  done
}

# Ctrl+C / SIGTERM stops the tunnel loop cleanly without reconnecting.
stop=0
watcher=""
trap 'stop=1' INT TERM
trap '[ -z "${watcher:-}" ] || kill "$watcher" 2>/dev/null || true' EXIT

attempt=0
delay=3
while [ "$stop" = 0 ]; do
  attempt=$((attempt + 1))
  if [ "$attempt" = 1 ]; then
    printf '正在连接 %s（%s）。第一次使用会生成 SSH 密钥，可能要等半分钟……\n' "$instance" "$zone"
  else
    printf '隧道已断开，%s 秒后自动重连 %s（第 %s 次）……（按 Ctrl+C 退出）\n' "$delay" "$instance" "$attempt"
    sleep "$delay" || break
    [ "$stop" = 0 ] || break
    if [ "$delay" -lt 15 ]; then
      delay=$((delay * 2))
      [ "$delay" -le 15 ] || delay=15
    fi
  fi
  watch_tunnel &
  watcher=$!
  started=$(date +%s)
  code=0
  # Each reconnect installs a fresh 10-minute OS Login key. Keepalive detects dead IAP paths within ~15s,
  # and -C compresses JSON API traffic ~85% across the Cloud Shell -> IAP -> VM tunnel.
  gcloud compute ssh "$instance" --zone="$zone" --tunnel-through-iap --quiet \
    --ssh-key-expire-after=10m -- \
    -C -N -o ConnectTimeout=15 -o ExitOnForwardFailure=yes -o ControlMaster=no \
    -o ServerAliveInterval=5 -o ServerAliveCountMax=3 -o TCPKeepAlive=yes \
    -L "$PORT:127.0.0.1:$REMOTE" || code=$?
  kill "$watcher" 2>/dev/null || true
  wait "$watcher" 2>/dev/null || true
  watcher=""
  if [ "$stop" = 1 ] || [ "$code" = 130 ] || [ "$code" = 143 ]; then
    printf '隧道已关闭。\n'
    exit 0
  fi
  # Reset backoff when the previous tunnel stayed healthy for at least 60 seconds.
  if [ $(($(date +%s) - started)) -ge 60 ]; then
    delay=3
  fi
done
printf '隧道已关闭。\n'
