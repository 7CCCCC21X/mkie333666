#!/usr/bin/env bash
# Google Cloud Shell entrypoint. Use explicit projects, IAP, and short-lived OS Login keys.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
die() { echo "$*" >&2; exit 1; }
usage() {
  cat <<'USAGE'
bash google-cloud.sh ACTION --project PROJECT_ID [--zone asia-southeast1-b] [--name predict-paper] [--machine e2-small]
  plan        只显示部署计划，不访问 Google Cloud
  check       只读检查项目、账号、计费及已启用 API
  create      新建专用网络、IAP 规则、收费虚拟机和持久磁盘，随后安装
  deploy      在指定的现有虚拟机上安装或升级，不创建虚拟机
  status | health | logs | report | decisions | orders | review | quality | backup | watch | balances | alerts | replay | compare | tg-test | tg-chats
  latency     在虚拟机上测速约 1 分钟：出块到下单各阶段耗时，结果存入账本供网页“测速”页复盘
  start | stop | restart | pause | resume | emergency | rollback | shell
  recover     说明解除链重组停机会做什么，确认后用 recover-yes 执行，再用 resume 恢复
  web         经 IAP 隧道把虚拟机上的网页控制台转到本机 http://127.0.0.1:8787
  web-token   显示网页控制台的访问令牌
也可设置 GCP_PROJECT_ID、GCP_ZONE、GCP_INSTANCE 和 GCP_MACHINE。
USAGE
}
action=${1:-help}
if [[ $# -gt 0 ]]; then shift; fi
project=${GCP_PROJECT_ID:-}
zone=${GCP_ZONE:-asia-southeast1-b}
instance=${GCP_INSTANCE:-predict-paper}
machine=${GCP_MACHINE:-e2-small}
while (($#)); do
  [[ $# -ge 2 ]] || die '缺少参数值'
  case $1 in
    --project) project=$2 ;;
    --zone) zone=$2 ;;
    --name) instance=$2 ;;
    --machine) machine=$2 ;;
    *) die '不支持的参数' ;;
  esac
  shift 2
done
case "$action" in
  help|--help|-h) usage; exit 0 ;;
  plan|check|create|deploy|status|health|logs|report|decisions|orders|review|quality|backup|watch|balances|alerts|replay|compare|tg-test|tg-chats|latency|start|stop|restart|pause|resume|emergency|recover|recover-yes|rollback|shell|web|web-token) ;;
  *) usage >&2; exit 2 ;;
esac
[[ $project =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || die '请用 --project 指定 Google Cloud 项目 ID'
[[ $zone =~ ^[a-z]+-[a-z]+[0-9]+-[a-z]$ ]] || die '可用区格式不正确'
[[ $instance =~ ^[a-z]([a-z0-9-]{0,45}[a-z0-9])?$ ]] || die '实例名必须为 1 到 47 个小写字母、数字与短横线'
[[ $machine =~ ^e2-(micro|small|medium)$ ]] || die '创建时支持 e2-small、e2-micro、e2-medium'
region=${zone%-*}
network=$instance-vpc
subnet=$instance-subnet
rule=$instance-iap-ssh
tag=$instance-iap
marker=predict-paper-gce-v1-$instance
plan() {
  echo "项目 $project，区域 $zone，实例 $instance"
  echo "新建方案为 $machine，Debian 12，20 GB pd-standard，临时外部 IPv4，删除保护"
  echo "独立 VPC $network，仅从 IAP 网段访问 SSH。无业务端口，无服务账号。"
  echo '仅运行 paper，初次安装离线，Telegram 仅预览。虚拟机、磁盘、IPv4 和流量可能收费。'
}
if [[ $action == plan ]]; then plan; exit 0; fi
command -v gcloud >/dev/null || die '请在 Google Cloud Shell 或已安装 Google Cloud CLI 的终端中运行'
gc() { gcloud --project="$project" --quiet "$@"; }
preflight() {
  gc projects describe "$project" --format='value(projectId)' | grep -Fxq "$project" || die '账号没有目标项目访问权限'
  gc billing projects describe "$project" --format='value(billingEnabled)' | grep -ixq true || die '项目未启用计费，或当前账号无权查询。脚本不会自动开通计费。'
}
if [[ $action == check ]]; then
  preflight
  gc services list --enabled --format='value(config.name)' --filter='config.name:(compute.googleapis.com iap.googleapis.com oslogin.googleapis.com)'
  echo '项目访问与计费检查通过，创建资源还需要对应 IAM 权限。'
  exit 0
fi
# On a retry, reuse only objects we created. Never add a rule to another VPC.
ensure_component() {
  local resource=$1
  shift
  local existing
  existing=$(gc compute "$@" list --filter="name=$resource" --format='value(description)')
  if [[ -n $existing ]]; then
    [[ $existing == "$marker" ]] || die "发现非本部署的同名资源 $resource"
    return
  fi
  case $resource in
    "$network") gc compute networks create "$network" --subnet-mode=custom --description="$marker" ;;
    "$subnet") gc compute networks subnets create "$subnet" --network="$network" --region="$region" \
      --range=10.67.0.0/24 --description="$marker" ;;
    "$rule") gc compute firewall-rules create "$rule" --network="$network" --direction=INGRESS \
      --action=ALLOW --rules=tcp:22 --source-ranges=35.235.240.0/20 --target-tags="$tag" --description="$marker" ;;
  esac
}
tunnel=(--zone="$zone" --tunnel-through-iap --ssh-key-expire-after=10m)
remote() {
  gc compute ssh "$instance" "${tunnel[@]}" --command="$1" --ssh-flag=-oConnectTimeout=15
}
if [[ $action == shell ]]; then
  gc compute ssh "$instance" "${tunnel[@]}"
  exit 0
fi
if [[ $action == web ]]; then
  # The forward listens on this computer's loopback only. The console stops with the session.
  echo '浏览器打开 http://127.0.0.1:8787 ，令牌用 web-token 操作查看。按 Ctrl+C 结束。'
  gc compute ssh "$instance" "${tunnel[@]}" --ssh-flag=-oConnectTimeout=15 \
    --ssh-flag=-oExitOnForwardFailure=yes --ssh-flag=-oServerAliveInterval=15 \
    --ssh-flag=-oServerAliveCountMax=3 --ssh-flag=-oTCPKeepAlive=yes \
    --ssh-flag=-L127.0.0.1:8787:127.0.0.1:8787 \
    --ssh-flag=-t --command='sudo -n /usr/local/sbin/predictctl web'
  exit 0
fi
if [[ $action != create && $action != deploy ]]; then
  remote "sudo -n /usr/local/sbin/predictctl $action"
  exit 0
fi
[[ -f release.tar.gz && -f release.tar.gz.sha256 ]] || die '请在解压后的部署包里运行。源码目录先运行 bash scripts/package-gce.sh'
checksum=$(cut -d' ' -f1 release.tar.gz.sha256)
[[ $checksum =~ ^[0-9a-f]{64}$ ]] || die '校验文件格式错误'
printf '%s  release.tar.gz\n' "$checksum" | sha256sum -c -
if [[ $action == create ]]; then
  plan
  preflight
  gc services enable compute.googleapis.com iap.googleapis.com oslogin.googleapis.com
  existing=$(gc compute instances list --filter="name=$instance" --format='value(name)')
  [[ -z $existing ]] || die '同名 VM 已存在。确认目标后请使用 deploy 操作。'
  ensure_component "$network" networks
  ensure_component "$subnet" networks subnets
  ensure_component "$rule" firewall-rules
  gc compute instances create "$instance" --zone="$zone" --machine-type="$machine" \
    --network="$network" --subnet="$subnet" --tags="$tag" --labels=app=predict-paper,mode=paper \
    --image-family=debian-12 --image-project=debian-cloud --boot-disk-size=20GB \
    --boot-disk-type=pd-standard --no-boot-disk-auto-delete --deletion-protection \
    --no-service-account --no-scopes --shielded-secure-boot --shielded-vtpm --shielded-integrity-monitoring \
    --metadata=enable-oslogin=TRUE,block-project-ssh-keys=TRUE,serial-port-enable=FALSE
else
  [[ $(gc compute instances describe "$instance" --zone="$zone" --format='value(status)') == RUNNING ]] || die '目标 VM 未运行'
fi
echo "正在通过 IAP 连接 $project / $zone / $instance"
ready=no
for _ in {1..12}; do
  # The architecture check is evaluated on the VM.
  # shellcheck disable=SC2016
  if remote 'test "$(uname -m)" = x86_64 && test -d /run/systemd/system && sudo -n true'; then
    ready=yes
    break
  fi
  if [[ $action != create ]]; then break; fi
  sleep 5
done
[[ $ready == yes ]] || die 'IAP、系统架构、SSH 或 sudo 校验失败。请检查现有资源和权限，修复后运行 deploy，勿重复创建。'
stage=$(remote 'umask 077 && mktemp -d /tmp/predict-paper.XXXXXXXXXXXX')
[[ $stage =~ ^/tmp/predict-paper\.[a-zA-Z0-9]{12}$ ]] || die '无法确认远端临时目录'
gc compute scp "${tunnel[@]}" release.tar.gz "$instance:$stage/release.tar.gz"
remote "set -eu; trap 'cd /tmp; rm -rf -- \"$stage\"' EXIT; cd '$stage'; echo '$checksum  release.tar.gz' | sha256sum -c -; tar --no-same-owner -xzf release.tar.gz; sudo -n /bin/bash ./install.sh install"
remote "sudo -n /usr/local/sbin/predictctl health && sudo -n /usr/local/sbin/predictctl status"
echo '部署及心跳校验完成。'
