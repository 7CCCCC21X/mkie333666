#!/usr/bin/env bash
# 实盘管理（Docker Compose）。在项目目录执行 sudo bash live.sh 加一个动作，不需要任何带横线的参数：
#   setup      首次设置：钱包、私钥（隐藏输入）、跟随名单、风控，可接着设置 Telegram
#   telegram   设置或更换 Telegram 机器人
#   check      只读预检：私钥、钱包类型、余额、授权和交易所登录，不下单
#   start      预检通过后启动或重启实盘，读入改过的风控；同时停止模拟盘。不会解除暂停
#   status     查看状态              logs       查看最近日志
#   report     全面检查：运行、版本、数据源、市场、资金、持仓、信号、延迟和提醒
#   decisions  最近决策：跟随钱包最近 10 笔成交跟了没有、没跟的原因
#   orders     订单持仓：现金、持仓和最近 8 笔订单的结果
#   review     复盘：今天每一期的盈亏、胜率、跟单对象的成绩和没跟的原因
#   shares     份额核对：对方买入的份额、我们买上的份额、其余没跟的原因。shares 昨天 看昨天
#   race       谁跟得快：我们和其他观察账号的买入比对方晚几个区块。race 3天 看最近三天
#   ahead      提前看：跟单对象的成交能比上链早多久看到、提前下了几单（开关在 Telegram 里发 /ahead on、/aheadbuy on）
#   pause      暂停新开仓            emergency  紧急停止
#   resume     解除暂停              stop       停止实盘进程
#   recover    解除链重组停机：先说明会做什么，recover yes 才执行，之后再 resume 恢复买卖
#   settle     列出没有结果的订单、原因和了结后的账，settle yes 才按这个账了结，不下单不撤单
#   web        启动实盘网页控制台并显示访问令牌，在 Cloud Shell 里用 console.sh 打开
#   web-stop   关闭网页控制台
#   web-token  换一个新的控制台令牌，旧令牌马上失效（令牌泄露或截过图时用）
#   latency    测速约 1 分钟：出块到下单各阶段耗时，结果存入实盘账本供控制台复盘
#   nodes      BSC 节点改用两个公开节点，一个出错时自动改用另一个
#   ahead-nodes 设置提前看、提前下单专用的节点（AHEAD_WSS）：只用免费的或包月不限量的
#   update     拉取新代码并重新编译镜像
#   build      只用现有代码重新编译镜像并写入版本号，update 会自动执行这一步
#   compact    安全压缩实盘数据库：清空历史 books 盘口快照并回收磁盘，完整保留所有订单/决策/复盘
#
# 私钥只写入 /etc/predict-live/key，仅 root 可读，不进 .env、命令行参数、日志或 Git。
# 其余设置写入项目的 .env，保持原所有者，权限 600。
set -euo pipefail
cd "$(dirname "$0")"

SECRETS=/etc/predict-live
ENV_FILE=.env
# PublicNode first, 48 Club when it fails. The bot takes up to four of each, comma separated.
PUBLIC_RPC=https://bsc-rpc.publicnode.com,https://rpc-bsc.48.club
PUBLIC_WSS=wss://bsc-rpc.publicnode.com,wss://rpc-bsc.48.club/ws/
# For the watch of transactions that no block holds yet: 48 Club pushes none of them.
PUBLIC_AHEAD=wss://bsc-rpc.publicnode.com

say() { printf '%s\n' "$*"; }
die() {
  printf '错误：%s\n' "$*" >&2
  exit 1
}
compose() { docker compose "$@"; }
running() { [ -n "$(compose ps --status running -q "$1" 2>/dev/null)" ]; }

[ "$(id -u)" = 0 ] || die "请加 sudo 运行：sudo bash live.sh ${1:-setup}"
command -v docker >/dev/null || die "没有找到 docker"

# The last value of KEY in .env, without surrounding quotes.
env_get() {
  [ -f "$ENV_FILE" ] || return 0
  sed -n "s/^$1=//p" "$ENV_FILE" | tail -n 1 | sed 's/^"\(.*\)"$/\1/'
}
# Replace KEY in .env. The new file keeps the owner and is readable by the owner only.
env_set() {
  local key=$1 value=$2 tmp
  case $value in
  *[[:space:]\$\"\'\`\\#]*) die "$key 含有不支持的字符" ;;
  esac
  [ "$(env_get "$key")" != "$value" ] || return 0
  tmp=$(mktemp "$ENV_FILE.XXXXXX")
  grep -v "^$key=" "$ENV_FILE" >"$tmp" || true
  printf '%s=%s\n' "$key" "$value" >>"$tmp"
  chown --reference="$ENV_FILE" "$tmp"
  chmod 600 "$tmp"
  mv -f "$tmp" "$ENV_FILE"
}
ensure_env() {
  if [ ! -f "$ENV_FILE" ]; then
    install -m 600 -o "${SUDO_UID:-0}" -g "${SUDO_GID:-0}" .env.example "$ENV_FILE"
    say "已从 .env.example 新建 .env"
  fi
  chmod 600 "$ENV_FILE"
}
# Read one line without echoing it. The value never appears in a command line.
ask_secret() {
  local __value
  IFS= read -rs -p "$1" __value || true
  printf '\n' >&2
  printf -v "$2" '%s' "${__value//[[:space:]]/}"
}
ask() {
  local __value
  IFS= read -r -p "$1" __value || true
  printf -v "$2" '%s' "${__value//[[:space:]]/}"
}

nodes_and_api() {
  if [ -z "$(env_get BSC_RPC)" ]; then
    env_set BSC_RPC "$PUBLIC_RPC"
    say "BSC_RPC 未设置，已使用公开节点 $PUBLIC_RPC"
  fi
  if [ -z "$(env_get BSC_WSS)" ]; then
    env_set BSC_WSS "$PUBLIC_WSS"
    say "BSC_WSS 未设置，已使用公开节点 $PUBLIC_WSS"
  fi
  env_set FEED network
  if [ -z "$(env_get PREDICT_API_KEY)" ]; then
    local api
    ask_secret "请输入 Predict API Key（输入时不显示，粘贴后按回车）：" api
    [ -n "$api" ] || die "API Key 为空"
    env_set PREDICT_API_KEY "$api"
    api=''
    say "API Key 已写入 .env"
  fi
}

setup() {
  ensure_env
  nodes_and_api
  say ""
  say "【1/4】钱包类型"
  say "  1 = Predict 账户：在 predict.fun 网页上的账户地址（充值地址），私钥是登录用钱包（如 MetaMask）的私钥"
  say "  2 = 普通钱包：账户地址就是这把私钥自己的地址"
  local choice kind address key list last4 kind_name
  ask "请输入 1 或 2：" choice
  case $choice in
  1) kind=predict kind_name="Predict 账户" ;;
  2) kind=eoa kind_name="普通钱包" ;;
  *) die "只能输入 1 或 2，没有改动" ;;
  esac
  ask "请输入下单的账户地址（0x 开头，42 位）：" address
  address=${address,,}
  [[ $address =~ ^0x[0-9a-f]{40}$ ]] || die "地址格式不对，没有改动"

  say ""
  say "【2/4】签名私钥"
  if [ -f "$SECRETS/key" ]; then
    local replace
    ask "已有私钥文件。输入 yes 替换，直接回车保留原文件：" replace
    [ "$replace" = yes ] || say "保留原私钥文件"
    [ "$replace" = yes ] || key=keep
  fi
  if [ "${key:-}" != keep ]; then
    ask_secret "请粘贴私钥（输入时不显示，按回车结束）：" key
    key=${key#0x}
    key=${key#0X}
    [[ $key =~ ^[0-9a-fA-F]{64}$ ]] || die "私钥应为 64 位十六进制，没有改动"
  fi

  say ""
  say "【3/4】跟随哪些账号"
  say "以后也可以在网页控制台的“集群”页增减跟单账号，每次修改都发 Telegram 提醒。"
  ask "直接回车 = 全部 12 个信号账号（和模拟盘相同）；或输入地址，用逗号分隔：" list
  list=${list,,}
  [ -n "$list" ] || list=all
  [[ $list == all || $list =~ ^0x[0-9a-f]{40}(,0x[0-9a-f]{40})*$ ]] || die "地址格式不对，没有改动"

  say ""
  say "【4/4】风控"
  if [ -f "$SECRETS/risk.json" ]; then
    say "沿用已有的 $SECRETS/risk.json："
    cat "$SECRETS/risk.json"
  else
    say "将使用保守的初始风控（单位 USDT）：单笔 5，单场 10，同时 1 场，当日亏损 10 后停止开仓"
    say "注意：钱包里的全部 USDT 都可能用来跟单，没有总额上限。启动后可在网页控制台设置累计亏损上限"
  fi
  say "以后可用 sudo nano $SECRETS/risk.json 修改，改完执行 sudo bash live.sh start 生效"

  say ""
  say "即将用真实资金下单："
  say "  钱包：$address（$kind_name）"
  say "  跟随：$([ "$list" = all ] && echo '全部 12 个信号账号' || echo "$list")"
  ask "确认请输入钱包地址的最后 4 位：" last4
  [ "${last4,,}" = "${address: -4}" ] || die "未确认，没有改动"

  install -d -m 700 -o root -g root "$SECRETS"
  if [ "$key" != keep ]; then
    (
      umask 077
      printf '0x%s\n' "$key" >"$SECRETS/key.new"
    )
    mv -f "$SECRETS/key.new" "$SECRETS/key"
  fi
  key=''
  if [ ! -f "$SECRETS/risk.json" ]; then
    install -m 600 -o root -g root deploy/live/risk.json "$SECRETS/risk.json"
  fi
  env_set EXECUTION_KIND "$kind"
  env_set EXECUTION_ADDRESS "$address"
  env_set LIVE_ALLOWLIST "$list"
  env_set LIVE_CONFIRM "I_ACCEPT_REAL_ORDERS_FOR_$address"
  say ""
  say "已保存。私钥在 $SECRETS/key（仅 root 可读），其余设置在 .env。"
  if [ -z "$(env_get TELEGRAM_BOT_TOKEN)" ]; then
    local tg
    ask "现在设置 Telegram 提醒和远程暂停吗？输入 y 设置，直接回车跳过：" tg
    [ "$tg" != y ] || telegram
  fi
  say ""
  say "下一步：sudo bash live.sh check（第一次会先编译实盘镜像，约 10 到 20 分钟）"
}

telegram() {
  ensure_env
  if running live; then
    die "实盘正在运行，会和设置过程抢 Telegram 消息。请先 sudo bash live.sh stop，设置完再 start"
  fi
  # An older paper container may still poll this bot and would take the /start below.
  if running bot; then
    compose stop bot
    say "已停止模拟盘，免得它收走你发给机器人的消息。实盘启动时本来也会停止它。"
  fi
  say "1. 在 Telegram 里找 @BotFather，发送 /newbot，按提示起名，最后它会给出一串令牌"
  say "   （形如 123456789:AA...）。已有机器人可以继续用它的令牌。"
  local token
  ask_secret "2. 请粘贴机器人令牌（输入时不显示）：" token
  [[ $token =~ ^[0-9]+:[A-Za-z0-9_-]{20,}$ ]] || die "令牌格式不对，没有改动"
  env_set TELEGRAM_BOT_TOKEN "$token"
  token=''
  say "3. 在 Telegram 里打开你的机器人，点开始或发送 /start。"
  read -r -p "   发完后回到这里按回车：" _ || true
  local out chats users n chat user pick
  out=$(compose run --rm -T bot tg-chats) || die "查询失败：请核对令牌，并确认没有别的程序在用这个机器人"
  mapfile -t chats < <(printf '%s\n' "$out" | grep -oE '"chat_id": -?[0-9]+' | grep -oE '[-]?[0-9]+$')
  mapfile -t users < <(printf '%s\n' "$out" | grep -oE '"user_id": [0-9]+' | grep -oE '[0-9]+$')
  n=${#chats[@]}
  [ "$n" -gt 0 ] && [ "$n" = "${#users[@]}" ] ||
    die "没有收到 /start。请确认是发给这个机器人的，然后重试：sudo bash live.sh telegram"
  if [ "$n" = 1 ]; then
    chat=${chats[0]} user=${users[0]}
    ask "找到聊天 $chat（用户 $user）。直接回车确认，输入 n 取消：" pick
    [ -z "$pick" ] || die "已取消"
  else
    for i in "${!chats[@]}"; do say "  $((i + 1)) = 聊天 ${chats[$i]}，用户 ${users[$i]}"; done
    ask "请输入要用的序号：" pick
    [[ $pick =~ ^[0-9]+$ ]] && [ "$pick" -ge 1 ] && [ "$pick" -le "$n" ] || die "序号不对"
    chat=${chats[$((pick - 1))]} user=${users[$((pick - 1))]}
  fi
  env_set TELEGRAM_CHAT_ID "$chat"
  env_set TELEGRAM_USER_IDS "$user"
  env_set TELEGRAM_SEND yes
  env_set TELEGRAM_POLL yes
  say "4. 发送一条测试消息……"
  compose run --rm -T bot tg-test >/dev/null || die "测试消息没有发出，请检查网络和令牌"
  say "已发送，请在 Telegram 里查看。"
  say "实盘启动后，在 Telegram 里发送 /menu 打开按钮：状态、暂停开仓、紧急停止。"
  say "暂停开仓和紧急停止要在 60 秒内再点一次确认。输入框旁菜单按钮里的指令选中后立即执行。"
  say "只有实盘接收指令。每条消息开头的【实盘】或【模拟】表示是哪一边发的。"
}

check() {
  say "预检中（只读，不会下单）……"
  compose run --rm -T live live-check
}

start() {
  [ -f "$SECRETS/key" ] || die "还没有设置，请先 sudo bash live.sh setup"
  check || die "预检没有通过，请按上面 problems 里的提示处理后再试"
  if running bot; then
    compose stop bot
    say "已停止模拟盘，避免和实盘抢公开节点的额度"
  fi
  # The bot reads the risk and key files once, at start. Compose only recreates a container
  # whose own settings changed, and a mounted file's content is not one of them, so an
  # edited risk.json would pass the check above and then never reach the running bot.
  compose up -d --wait --wait-timeout 120 --force-recreate live ||
    die "实盘没有正常启动，请执行 sudo bash live.sh logs 查看原因"
  # An open console shows the limits it read at start too, and moves to a new image.
  if running live-web; then
    compose up -d --force-recreate live-web
  fi
  say "实盘已启动。以后更新请用 sudo bash live.sh update。"
  say "不要再执行不带服务名的 docker compose up -d，那会把模拟盘也启动起来。"
  cli status
  # A pause or a stop from before outlives the restart. Say so in words, after the figures.
  # An image from before this script knows no such command, and then says nothing.
  cli stops 2>/dev/null || true
}

# Run a command in the live container, or in a one-off one when it is stopped.
cli() {
  if running live; then
    compose exec -T live predict-cluster "$@"
  else
    compose run --rm -T live "$@"
  fi
}

update() {
  local user=${SUDO_USER:-root}
  runuser -u "$user" -- git pull --ff-only
  # Build with the script just pulled, so that its own changes apply to this update.
  exec bash "./${0##*/}" build
}

# Build the images from the code here, with its commit, which status and the full check show.
build() {
  local user=${SUDO_USER:-root}
  BUILD_COMMIT=$(runuser -u "$user" -- git rev-parse --short HEAD 2>/dev/null) || BUILD_COMMIT=''
  export BUILD_COMMIT
  compose build bot
  compose build live
  # The same build as live, so it comes from the cache in seconds.
  compose build live-web
  say "已更新到版本 ${BUILD_COMMIT:-未知}。实盘运行中的话，执行 sudo bash live.sh start 换上新版本（会先预检）"
}

# The console reads the live ledger, can pause it and change its money limits, never resume.
# It holds no key.
web() {
  [ -f "$SECRETS/risk.json" ] || die "还没有设置，请先 sudo bash live.sh setup"
  say "启动网页控制台……"
  compose up -d --wait --wait-timeout 120 live-web ||
    die "控制台没有正常启动，请执行 sudo docker compose logs live-web 查看原因"
  # The console writes a new token on first start. Give it a moment.
  local token='' _
  for _ in 1 2 3 4 5; do
    token=$(compose exec -T live-web predict-cluster web --print-token 2>/dev/null) && [ -n "$token" ] && break
    sleep 1
  done
  [ -n "$token" ] || die "读不到访问令牌，请执行 sudo docker compose logs live-web 查看原因"
  say "网页控制台在这台服务器的 127.0.0.1:8788 运行，显示实盘账本，只能经隧道打开。"
  say ""
  say "访问令牌（只粘贴到控制台页面，不要发给别人，也不要截图）："
  say "$token"
  say ""
  say "打开方法：在谷歌云控制台右上角点 Cloud Shell 图标，在 Cloud Shell 里依次执行"
  say "  cd ~/mkie333666"
  say "  git pull"
  say "  bash console.sh $(hostname)"
  say '看到“隧道已建立”后，点 Cloud Shell 上方的“网页预览”按钮，选“在端口 8080 上预览”，粘贴上面的令牌。'
  say "控制台可以暂停开仓、紧急停止、调整资金参数，还能确认待复核地址、导入地址、增减跟单账号（每次修改都发 Telegram 提醒）。"
  say "令牌能让机器人跟任意地址下单，请像私钥一样保管。解除暂停仍要在服务器上执行 sudo bash live.sh resume。"
  say "不用时执行 sudo bash live.sh web-stop 关闭。"
}

# The console keeps its token in memory: delete the file, then restart it to write a new one.
web_token() {
  [ -f "$SECRETS/risk.json" ] || die "还没有设置，请先 sudo bash live.sh setup"
  say "换新的控制台令牌，旧令牌马上失效……"
  compose up -d --wait --wait-timeout 120 live-web ||
    die "控制台没有正常启动，请执行 sudo docker compose logs live-web 查看原因"
  compose exec -T live-web rm -f /live/web-token || die "删不掉旧令牌，没有改动"
  compose restart live-web >/dev/null ||
    die "控制台没有重新启动，请执行 sudo docker compose logs live-web 查看原因"
  say "已换新令牌。浏览器里已打开的控制台需要重新输入令牌。"
  web
}

latency() {
  say '测速约 1 分钟。期间多占一些公开节点的额度，不要频繁运行。结果存入实盘账本，可在控制台“测速”页复盘。'
  cli latency
}

# Host names in a node list. A node address can carry an access key, so the rest is never shown.
hosts() {
  local out='' part IFS=,
  for part in $1; do
    part=${part#*://}
    part=${part%%[/?#]*}
    part=${part##*@}
    out+="${out:+、}$part"
  done
  printf '%s' "${out:-未设置}"
}

nodes() {
  ensure_env
  say "原来的节点：HTTPS $(hosts "$(env_get BSC_RPC)")；WSS $(hosts "$(env_get BSC_WSS)")"
  env_set BSC_RPC "$PUBLIC_RPC"
  env_set BSC_WSS "$PUBLIC_WSS"
  say "现在的节点：HTTPS $(hosts "$PUBLIC_RPC")；WSS $(hosts "$PUBLIC_WSS")"
  say "先用第一个，出错时自动改用下一个。执行 sudo bash live.sh start 生效（会先预检）。"
}

# The watch has its nodes push every transaction that waits for a block, and every fill of
# the venue. A node that bills by the message must never get that by default, so it has a
# setting of its own and never falls back on BSC_WSS.
ahead_nodes() {
  ensure_env
  local list='' part host n=0 IFS
  say "提前看和提前下单（Telegram 里的 /ahead、/aheadbuy）专用的节点。现在：$(hosts "$(env_get AHEAD_WSS)")"
  say "它要节点推送全网的待打包交易和平台所有人的成交日志，每个节点一天一千多万条、约 30 GB 入站流量。"
  say "⚠️ 节点按量计费的话，几小时到一天就可能用完一个月的额度。只填免费的，或包月不限量的。"
  say "没有设置时这两项打不开，也不会改用 BSC_WSS 里的节点。"
  ask_secret "直接按回车用公开节点 $(hosts "$PUBLIC_AHEAD")；要用别的就粘贴 1 至 4 个 wss 地址，逗号分隔（输入时不显示）；输入 off 清空：" list
  case $list in
  '') list=$PUBLIC_AHEAD ;;
  off | OFF) list='' ;;
  esac
  list=${list//，/,}
  IFS=,
  for part in $list; do
    [ -n "$part" ] || continue
    n=$((n + 1))
    case $part in
    wss://?*) ;;
    *) die "第 $n 个地址不是 wss:// 开头，没有改动" ;;
    esac
    host=$(hosts "$part")
    case ",$(env_get BSC_WSS)," in
    *"://$host"*)
      case ",$PUBLIC_WSS," in
      *"://$host"*) ;;
      *) say "⚠️ $host 也在 BSC_WSS 里。如果它按量计费，不要用在这里，重新执行一次换掉。" ;;
      esac
      ;;
    esac
  done
  unset IFS
  [ "$n" -le 4 ] || die "最多 4 个地址，没有改动"
  env_set AHEAD_WSS "$list"
  say "现在的节点：$(hosts "$list")"
  say "执行 sudo bash live.sh start 生效（会先预检）。"
  if [ -n "$list" ]; then
    say "之后在 Telegram 私信机器人：/ahead on 只记录，/aheadbuy on 提前下单。两项默认都是关的。"
  fi
}

compact() {
  local was_live=0 was_web=0 rc=0
  running live && was_live=1
  running live-web && was_web=1
  if [ "$was_live" -eq 1 ]; then
    say "1. 暂停实盘容器以释放数据库锁……"
    compose stop live
  fi
  if [ "$was_web" -eq 1 ]; then
    compose stop live-web
  fi
  say "2. 正在安全压缩实盘数据库（只读重建不含历史盘口的新库，完整保留所有订单/决策/复盘/风控/余额）……"
  compose run --rm -T live compact "$@" || rc=$?
  if [ "$rc" -ne 0 ]; then
    say "警告：数据库压缩失败（退出码 $rc），为保障资金与账本安全，不会自动重启实盘容器！"
    say "请先检查上面的错误信息及数据目录中的数据库/备份文件，确认账本完整后再手动执行："
    say "  sudo bash live.sh status"
    say "  sudo bash live.sh start"
    if [ "$was_web" -eq 1 ]; then
      say "  sudo bash live.sh web"
    fi
    die "数据库压缩失败，实盘已保持停止状态"
  fi
  if [ "$was_web" -eq 1 ]; then
    compose up -d --wait --wait-timeout 120 live-web ||
      say "提示：网页控制台未能自动恢复，稍后可执行 sudo bash live.sh web"
  fi
  if [ "$was_live" -eq 1 ]; then
    say "3. 重新启动实盘容器……"
    compose up -d --wait --wait-timeout 120 live ||
      die "数据库已压缩完成，但重启实盘失败，请执行 sudo bash live.sh logs 查看原因"
  fi
  say "实盘数据库压缩完成。执行 df -h 可查看释放后的磁盘空间。"
}

case ${1:-} in
setup) setup ;;
telegram) telegram ;;
check) check ;;
start) start ;;
stop) compose stop live ;;
status | pause | emergency | resume | report | decisions | orders | review) cli "$1" ;;
recover | settle | shares | race | ahead) cli "$@" ;;
logs) compose logs --tail 100 live ;;
web) web ;;
web-stop) compose stop live-web ;;
web-token) web_token ;;
latency) latency ;;
nodes) nodes ;;
ahead-nodes) ahead_nodes ;;
update) update ;;
build) build ;;
compact) shift; compact "$@" ;;
*)
  sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'
  exit 1
  ;;
esac
