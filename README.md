# Predict 集群监控与 Telegram 提醒 · Rust

监控 BNB Smart Chain 上的 USDT 资金路径和 Predict 成交，维护观察名单，按同一集群模拟跟单。默认离线、仅预览 Telegram、实盘名单为空。默认 Rust、Docker 与 Google Cloud 发布包只接受 `MODE=paper`，没有交易签名或主网下单入口。状态中的 `exchange_compiled=false` 可核实该隔离。无需提供交易私钥。

源码另有[独立交易适配器和核验记录](docs/exchange.md)，需要显式编译和多重本地确认。仅完成离线测试，尚未与生产服务联调。所有构建均不提供授权、充值、转账和提现操作。

## 在谷歌云常驻运行

推荐使用 [Google Compute Engine 部署说明](deploy/google-cloud/README.md)。已提供 Cloud Shell 脚本，使用 IAP 管理、systemd 自启动、持久化 SQLite，并在升级时执行离线自检和启动检查。无需公网业务端口。虚拟机、IP、存储和流量可能收费。

从仓库运行 `bash scripts/package-gce.sh` 生成部署包，或直接使用交付的 `Predict-Google-Cloud.tar.gz`。上传到已选择正确项目的 Google Cloud Shell 后执行以下只读检查。

```bash
tar xzf Predict-Google-Cloud.tar.gz
cd Predict-Google-Cloud
export GCP_PROJECT_ID="$(gcloud config get-value project)"
bash google-cloud.sh plan
bash google-cloud.sh check
```

确认费用、新加坡区域与配置后可执行 `bash google-cloud.sh create` 新建。复用现有机器需指定 GCP_INSTANCE 和 GCP_ZONE，然后执行 `bash google-cloud.sh deploy`。详见部署说明。部署不会自动接入 Telegram 或开启主网交易。

## 使用 Docker Compose

使用 Docker Compose v2。初次构建需要下载依赖。宿主机有 Cargo 时，脚本会按 Cargo.lock 校验并缓存依赖，构建容器可离线编译。只有 Docker 时会在构建阶段使用官方 Rust 镜像编译。

```sh
sh docker-build.sh
docker compose run --rm bot replay
docker compose run --rm bot tg-test
docker compose up -d --wait
docker compose exec -T bot predict-cluster status
```

`replay` 只在内存中执行，不接触服务数据库、网络和 Token。`tg-test` 默认仅在终端显示中文预览。常驻进程默认是 `FEED=offline`，可查询状态和演练风控。尚未联网时，确认区块和真实余额显示为空，初始 100 U 为模拟资金。看到心跳只表示进程在运行。

## 实盘（Docker Compose）

实盘使用单独的 `live` 服务：镜像带下单功能，账本放在单独的数据卷，私钥只存在本机的 `/etc/predict-live/key`，仅 root 可读。普通的 `docker compose up -d` 不会启动它。所有操作都通过 `live.sh` 完成，不需要输入带横线的参数。

```sh
sudo bash live.sh setup      # 钱包、私钥（隐藏输入）、跟随名单、风控，可接着设置 Telegram
sudo bash live.sh check      # 只读预检，不下单
sudo bash live.sh start      # 预检通过后启动实盘，同时停止模拟盘
sudo bash live.sh status     # 另有 pause、emergency、resume、stop、logs
sudo bash live.sh report     # 全面检查，与 Telegram 的“全面检查”相同
sudo bash live.sh decisions  # 最近决策；orders 看订单持仓，都与 Telegram 按钮相同
sudo bash live.sh update     # 拉取新代码并重新编译镜像，版本号写进程序
sudo bash live.sh web        # 启动实盘网页控制台并显示令牌，web-stop 关闭
sudo bash live.sh web-token  # 换新的控制台令牌，旧令牌马上失效
sudo bash live.sh latency    # 测速约 1 分钟，结果在控制台“测速”页
```

- **预检**：核对私钥文件、钱包类型、USDT 余额是否不低于单笔上限、交易合约的 USDT 额度和份额授权、交易所登录，以及有没有未成交挂单。Predict 账户还会核对链上签名人。授权只核对当前 BTC 场次用到的交易合约。程序不会替你授权或转账，缺授权时请用这个钱包在 Predict 网页完成一次交易授权。预检还会在 `markets` 里列出找到的当前和下一期场次，`order_delay_ms` 是该市场的下单延迟。暂时找不到当前场次时写在 `notes` 里，不算预检失败，启动后程序会继续查找。
- **写入的内容**：`setup` 要求输入钱包地址最后 4 位确认，之后才写入任何文件。私钥不进 `.env`、命令行参数、日志或 Git。其余设置写入 `.env`：`EXECUTION_KIND`、`EXECUTION_ADDRESS`、`LIVE_ALLOWLIST`、`LIVE_CONFIRM`。`LIVE_ALLOWLIST` 为 `all` 表示全部 12 个信号账号，也可以填用逗号分隔的地址。这是第一次启动时的跟单名单，之后可以在网页控制台的“集群”页增减，规则见下文网页控制台的“跟单名单”。
- **风控**：`/etc/predict-live/risk.json` 初始取自 `deploy/live/risk.json`：本金上限 50 U、单笔 5 U、单场 10 U、同时 1 场，当日亏损 10 U 后停止开仓。修改后执行 `sudo bash live.sh start` 生效：预检的 `limits` 显示启动后生效的值，包括跟单金额 `trigger`、`fixed`、`ratio`；预检通过后重启实盘，约几秒；没通过时正在运行的实盘不受影响。重启期间目标若减仓，重启后会暂停开仓并提醒核对持仓，所以最好在没有持仓时修改。改本金上限时，策略现金按差额增减，不能调到低于持仓已占用的资金。实盘还要求 `config.json` 里至少 2 个确认区块、订单核对时限不超过 120 秒。字段说明见[交易适配器说明](docs/exchange.md)。
- **在控制台改资金参数**：策略本金 `capital`、每单金额 `fixed` 或比例 `ratio`、单笔上限 `maxOrder`、每期累计买入 `maxMarket`、同时持仓市场 `maxMarkets`、亏损上限 `loss` 这六项也能在网页控制台调高或调低，不用重启，从下一笔决策起生效，每次修改都发 Telegram 提醒。生效中的数值存在实盘账本里。重启时风控文件里这六项没改过，就沿用控制台改的数值，预检的 `limits.source` 显示“网页控制台”；改过其中任何一项，这六项就全部以文件为准，并发提醒列出变化。其余几项只能改风控文件。
- **Telegram**：Telegram 只把每条指令交给一个正在接收的程序，所以只让实盘接收。模拟盘的指令开关是单独的 `PAPER_TELEGRAM_POLL`，默认关闭。若另有程序在用同一个机器人接收指令，实盘会发“指令冲突”提醒。每条消息开头的【实盘】或【模拟】表示来源。
- **停止开仓**：`pause`、`emergency` 和健康检查只读写实盘账本，风控文件或其他设置写错时也能用。`resume` 和 `start` 仍要求全部设置有效。
- **订单状态**：订单因限流、连不上交易所等原因根本没有发出时，直接作废并暂停开仓。已经发出但交易所查不到的订单，等链上确认区块超过订单签名的有效期且没有成交后作废。链上有成交但交易所查不到的，保持“未知”并暂停，等你核对。
- **网页控制台**：`web` 在单独的 `live-web` 容器里启动控制台，读写实盘账本，不接触私钥，`/etc/predict-live` 里只挂载只读的风控文件。端口只发布在服务器本机的 `127.0.0.1:8788`。在 Cloud Shell 里进入仓库目录，执行 `bash console.sh japan-01` 建立隧道，再用“网页预览”打开 8080 端口，粘贴 `web` 显示的令牌。网页上能暂停新开仓、紧急停止、调整资金参数，还能确认待复核地址、导入地址和增减跟单账号。解除暂停只能在服务器上执行 `sudo bash live.sh resume`。控制台开着时，`start` 会一并换上新版本。
- **停止模拟盘**：`start` 会先停止模拟盘，避免两边同时占用公开节点的额度。之后请用 `live.sh update` 更新，不要执行不带服务名的 `docker compose up -d`，它会把模拟盘也启动起来。
- **尚未验证**：实盘下单路径还没有在真实撮合服务上跑过。建议使用只放小额资金的专用钱包，先观察几天。

## 配置 Telegram

实盘用户可以直接运行 `sudo bash live.sh telegram`，按提示完成下面的步骤。

1. 在 Telegram 中找到官方 **@BotFather**，执行 `/newbot` 创建机器人。将 Token 保存到部署机器的本地秘密存储。不要把它写进 Git、终端命令或聊天记录。
2. 若本地还没有 `.env`，执行下方命令并用编辑器填写 `TELEGRAM_BOT_TOKEN`。已有配置请直接编辑，保留已有值。

   ```sh
   (umask 077 && cp -n .env.example .env)
   ```

3. 在目标私聊或群里对机器人发送 `/start`。在启动指令轮询之前，用下方命令查询近期 `/start` 和 `/status` 对应的聊天及用户 ID。该命令读取 Telegram 更新，不发送消息，不自动授权，不显示消息内容。若已配置 webhook 或有其他进程轮询同一机器人，先处理冲突。

   ```sh
   docker compose run --rm bot tg-chats
   ```

4. 核对 ID 后将 `TELEGRAM_CHAT_ID` 设为允许接收提醒的数字 ID，多个用逗号隔开，群 ID 保留负号。将 `TELEGRAM_SEND` 改为 `yes`。如需远程控制，再设置数字用户白名单 `TELEGRAM_USER_IDS`，并打开指令轮询：Compose 的模拟盘用 `PAPER_TELEGRAM_POLL=yes`，实盘和其他运行方式用 `TELEGRAM_POLL=yes`。只需提醒时保持轮询关闭。同一个机器人只让一个程序接收指令。
5. 以下第一条命令会在开启发送后向白名单发出一条**真实测试消息**。第二条会重新加载配置。

   ```sh
   docker compose run --rm bot tg-test
   docker compose up -d --force-recreate --wait
   ```

Telegram 在模拟模式下也能独立工作。要收到新资金和新成交提醒，还需配置联网数据源。默认只预览，预览过的历史消息不会在切换后重新发送。可选项见 `config.json` 中的 `telegramNotifyStartup`、`telegramNotifyTrades`、`telegramNotifyFirstFill`、`telegramNotifySkips`。部署环境支持受限文件时可通过 `TELEGRAM_BOT_TOKEN_FILE` 注入进程，需自行将只读文件挂载到容器并传入该变量，避免同时提供明文环境变量。各 `_FILE` 文件不超过 4096 字节。Compose 模板使用 `.env`。不要共享含凭证的 `docker compose config` 或容器检查输出。

| Telegram 指令或按钮 | 作用 |
| --- | --- |
| `/menu`、`/start` | 在输入框下方显示按钮：状态、全面检查、最近决策、订单持仓、暂停开仓、紧急停止 |
| `/status`、按钮“状态” | 查询数据源、确认高度、暂停状态和策略仓位。数据源异常时列出名称和原因，另列今日已自动恢复的短暂中断次数 |
| `/check`、按钮“全面检查” | 一条消息看全：程序是否在运行、版本、能否开仓及暂停原因，数据源和节点，当前与下一期市场及冻结，执行钱包、风控额度和下一单能否开，持仓与订单，今日信号，延迟和提醒。需要处理的问题列在最前面，并写明影响和处理办法 |
| `/decisions`、按钮“最近决策” | 跟随钱包在跟踪市场里最近 10 笔实时成交，每笔写明跟了没有；没跟的用白话写原因（如“3 秒内主动买入不到 500 U”“这一场已有持仓”），跟了的带订单结果。末尾是今日实时成交和跟单笔数，以及断线补回、只记账不跟单的笔数和其他市场的笔数 |
| `/orders`、按钮“订单持仓” | 策略现金、持仓成本、今日已实现亏损和上限，实盘另有执行钱包余额；每个持仓的方向、份数、成本、跟随的钱包、收盘时间或是否冻结；最近 8 笔订单的结果（成交份数、均价、花费或收回），以及未完成和状态未知的订单数 |
| `/pause`、`/stop_open` | 立即暂停开仓，保留风控减仓 |
| `/emergency` | 立即冻结全部自动动作并报告剩余仓位 |
| 按钮“暂停开仓”“紧急停止” | 先回复确认按钮。60 秒内点“确认暂停开仓”或“确认紧急停止”才执行，点“取消”放弃 |

接收指令的程序启动时，会把 `/status`、`/check`、`/decisions`、`/orders`、`/pause`、`/emergency`、`/menu` 设为白名单聊天的指令菜单，在输入框旁的菜单按钮里选择，选中即执行，不再确认。按钮的确认只认同一个人在同一聊天里接着发的那条按钮或指令。群里的机器人默认开启隐私模式，可能收不到按钮发出的文字，群里请用指令。群里带机器人名的写法（如 `/pause@机器人名`）同样有效，名字不分大小写；写的是群里另一个机器人的名字时不执行。只有用户和聊天同时在白名单内的直接消息才有效。没有远程恢复、开启实盘、导出凭据或资金操作。通知按事件和聊天分别持久化，收到 429 时遵守 retry_after，网络错误退避重试，永久错误标为 failed。紧急停止、跟单名单改动、余额和新号提醒优先于常规成交。若远端已收到消息但响应丢失，Telegram 无法保证严格只送达一次。

**每日巡检**：每天北京时间 23:55 自动推送一次全面检查，内容和 `/check` 相同。程序那时没在运行的话，当天启动满 2 分钟后补发一次（刚启动时数据源还没连上），错过的日子不补。要改时间，在服务器 `.env` 里设 `TELEGRAM_DAILY_REPORT=08:00`（模拟盘用 `PAPER_TELEGRAM_DAILY_REPORT`），设为 `no` 关闭，然后 `sudo bash live.sh start` 让设置生效。不用 Compose 时改 `config.json` 的 `telegramDailyReport`，`null` 关闭。

**静音推送**：跳过、首笔观察、模拟成交和模拟结算、数据源“已恢复”、结论正常的每日巡检，都以静音方式推送（照常收到，手机不响）。实盘下单、暂停、紧急停止、冻结、数据源不可用、新关联账号、余额超线、跟单名单改动和有问题的每日巡检照常响铃。消息超过 Telegram 上限时截短，末尾注明“太长，后面的已截断”。

数据源中断持续 30 秒才推送“不可用”，注明原因和已持续时长。恢复后 30 秒内又中断的算同一次中断，断开时间累计满 30 秒推送“反复中断”，注明断开次数和累计时长。推送过的中断，恢复后稳定 30 秒才推送“已恢复”。没到提醒时长就结束的中断只记录，按北京日计数，显示在 `/status`、`status` 命令和网页控制台里。时长默认 30 秒，可在 `config.json` 加 `healthAlertMs`（毫秒）修改，设为 0 则每次中断和恢复都立即推送。

**历史快照提醒示例**

```text
【模拟 · 余额超线】2026-12-14 21:09:50 北京时间
mkie333666  ·  模拟跟单
0xea19c59a0f350a2ee314f99995a0d45885ed8188
Predict 钱包现金 47623.712377568573610286 U，持仓另计
https://predict.fun/profile/0xea19c59a0f350a2ee314f99995a0d45885ed8188
已确认区块 139303308，严格超过 1000 U
同一账号每天只提醒第一次超线（北京时间）
```

## 接入只读数据

在本地 `.env` 中设置 `FEED=network`、`BSC_RPC`（HTTPS）、`BSC_WSS`（WSS），并填写 `PREDICT_API_KEY`。使用 `docker compose up -d --force-recreate --wait` 加载。需要允许访问你选择的 BSC 节点、api.predict.fun、ws.predict.fun。Telegram 需要 api.telegram.org。

- **多个节点**：`BSC_RPC` 和 `BSC_WSS` 各可填 1 至 4 个地址，用英文逗号分隔，例如 `BSC_RPC=https://bsc-rpc.publicnode.com,https://rpc-bsc.48.club`、`BSC_WSS=wss://bsc-rpc.publicnode.com,wss://rpc-bsc.48.club/ws/`。
- **怎么切换**：先用第一个。HTTPS 节点出错、限流或还没看到所需区块时，同一请求立即改问下一个，之后一直用答上来的那个，直到它也出错。
- **实时成交的区块头**：用 WSS 节点推送的新区块头（`newHeads` 订阅），不再先等 HTTPS 节点核对。名单账号在跟踪市场里成交时，这个区块的区块头已经推送到就马上决策。成交日志先到时，一边等推送，一边同时问所有 HTTPS 节点，谁先给出这个区块的区块头就用谁，不改变先问哪个节点。HTTPS 节点出错时，推送最多再等 620 毫秒，从收到成交日志算起。成交日志里的区块哈希必须和所用区块头一致；HTTPS 节点先答出另一个区块时，照旧当作链重组，停下等复核。
- **事后核对**：每笔实时成交还会被落后 3 个区块的确认扫描用 HTTPS 节点再查一遍，查不到就当作链重组，紧急停止自动动作，等你核对。WSS 节点推来不在正式链上的成交时，实盘最多多下一笔单（同一时间只有一笔在途），大约 2 到 3 秒后停下。单笔不超过风控文件的 `maxOrder`，北京日亏损加持仓成本仍受 `loss` 限制。
- **限流**：限流中的节点先跳过。所有节点都答不了时，等最早解除限流的那个，最多等 10 秒。更长的限流立即报错，写明还要等多久，由程序稍后重试。
- **备用节点的日志**：备用节点给日志前，先确认自己已经有查询范围的最后一个区块，没有就不用它的结果。有的节点被问到超过自身高度的区块时不报错，只返回它看到的部分。
- **WebSocket**：节点自身连不上、拒绝订阅或断开，而且连上不到 30 秒时，改连下一个。用了 30 秒以上才断开的，先重连原节点。HTTPS 查询出错导致的重连不换 WebSocket 节点。
- **链 ID 核对**：填了多个 HTTPS 节点时，每个节点先核对链 ID，不是 BSC 主网（56）的节点会被停用。
- **只显示主机名**：状态、日志和提醒里只出现节点的主机名，不出现完整地址。地址里带 Key 时也不会泄露。


- 只配 BSC 时可读取资金与归档日志。没有 Predict 凭证时，新地址保持待复核，禁止触发模拟开仓。配置后仍须等待确认快照、合约与市场参数、持仓核对、REST 对账和新鲜盘口。
- `watchlist.json` 校验 13 个初始 Predict 账号、24 个资金或路径地址及 19 个外围地址，共 56 个唯一地址。original9 与 related3 是初始跟单名单，indirect1 仅观察。新发现的账号默认只观察，要跟单时在网页控制台的“集群”页确认；也可以在那里打开“新关联账号自动跟单”，规则见下文网页控制台的同名条目。
- 比较官方 USDT 合约、确定交易顺序、按交易聚合日志后判定超线。余额等于 1000 不触发。同一账号北京时间每天只提醒第一次超线，当天回落后再超线不重复提醒，第二天起重新计算；断线期间曾超线的交易会补报，但已经提醒过更晚一天的不再补。余额未知保持未知。
- 默认可追踪两层短时、同额或扣费中转。核验账号地址，404 留队重试。转入后满 7 天仍查不到 Predict 账号的候选不再复核，记入审计；之后再收到被跟踪账号的转账会重新成为候选。新号与余额同时触发合并一条。将自己的地址填入 `own`，交易所热钱包、桥及代付服务等填入 `blocked`。自动过滤尘埃、公共合约和批量转出，仍可能误判没有标签的公共 EOA。资金关系不能证明身份。
- `markets.json` 初始为空数组。自动发现需要官方返回明确资产、时间、涨跌结果、手续费及最小订单字段。不会从标题片段猜方向。若发现失败，使用下表填写经核实的当前和后续场次对象，再重建服务。不要把回放的 sampleId 当作线上 ID。

| markets.json 字段 | 含义 |
| --- | --- |
| `id`、`asset`、`seconds` | 真实市场数字 ID 字符串、精确标的、周期秒数 |
| `start`、`end` | UTC Unix 毫秒整数 |
| `tokens` | 对象，十进制 token ID 字符串映射为 `U` 和 `D`，必须确认 YES 对应涨 |
| `exchange`、`isNegRisk`、`isYieldBearing` | 小写合约地址和两个布尔值，须与部署类型一致 |
| `precision`、`feeRateBps`、`feeExponent` | 价格小数位数、基点费率和费用指数 |
| `minQty`、`minValue` | 最低份数与最低 U 金额，十进制字符串 |

## 操作、停止与恢复

```sh
docker compose logs --tail 30 bot
docker compose exec -T bot predict-cluster status
docker compose exec -T bot predict-cluster report
docker compose exec -T bot predict-cluster decisions
docker compose exec -T bot predict-cluster orders
docker compose exec -T bot predict-cluster watch
docker compose exec -T bot predict-cluster balances
docker compose exec -T bot predict-cluster alerts
docker compose exec -T bot predict-cluster pause
docker compose exec -T bot predict-cluster emergency
docker compose exec -T bot predict-cluster resume
docker compose stop
docker compose start
docker compose down
```

`pause`、`emergency`、`resume` 是独立命令。出现订单未知或链重组，恢复会被拒绝。重组时保留原库和事件证据，人工核对后使用新的数据目录或新命名卷重建确认基线，旧仓不会自动迁移。单市场锁不会通过 resume 清除。down 保留卷，切勿随意加 `-v`。

容器以非 root 用户运行，根目录只读。SQLite WAL 文件在命名卷的 `/data/predict-rust-paper.sqlite`，Rust 版不读取旧版数据库。主机直跑默认用 `data/`，可用 `DATA_DIR` 或 `--data-dir` 改目录。程序新建的数据目录仅运行账号可访问，新建的账本及其 WAL 文件仅运行账号可读写，已有目录和文件保持原权限。同一目录只允许一个常驻实例。先停服务再连同 WAL 文件备份。历史快照和原始日志会持续占用空间，请监控数据卷。

## 网页控制台

`web` 命令启动网页看板，提供暂停新开仓、紧急停止和解除暂停三个按钮，还能调整资金参数。它是独立进程，和常驻进程读写同一个账本，不参与跟单决策。默认只监听本机 `127.0.0.1:8787`。

```sh
cargo run --release -- web                # 浏览器打开 http://127.0.0.1:8787
cargo run --release -- web --print-token  # 只显示访问令牌
docker compose --profile web up -d --wait web  # 模拟盘账本，必须写服务名
docker compose exec -T web predict-cluster web --print-token
sudo bash live.sh web                     # 实盘账本，见上文“实盘”
bash google-cloud.sh web-token            # 谷歌云：显示令牌
bash google-cloud.sh web                  # 谷歌云：经 IAP 隧道转到本机 8787 端口
```

- **页面**：总览页有现金、当日亏损、持仓、订单、当日风险额度、决策原因分布、延迟分位数、数据源（异常时附原因，正常时附今日短暂中断次数）和风控参数。另有决策（最新 200 条）、持仓与订单、提醒（最新 100 条）和集群页面。页面每 3 秒刷新当前标签，标签页在后台时暂停。
- **令牌**：首次启动在数据目录生成 `web-token`，仅运行账号可读写。也可用 `WEB_TOKEN` 或 `WEB_TOKEN_FILE` 指定 16 至 256 个可见 ASCII 字符。所有接口都要令牌，令牌错误时延迟 1 秒才返回。页面用 `X-Console-Token` 请求头发送令牌，脚本也可以用 `Authorization: Bearer`。两者都带时只看前者。浏览器只在当前标签页保存令牌。
- **主机名**：只接受 `127.0.0.1`、`localhost`、`[::1]` 和 `--bind` 指定的具体 IP，用来防止外部网页借 DNS 重绑定访问控制台。经反向代理用域名访问时，把域名写入 `WEB_HOSTS`，多个用逗号分隔，不带端口。整个域名只接受 `.cloudshell.dev`，即 Cloud Shell 网页预览。这个域名下的名字只由谷歌分配，实盘控制台默认带上它。
- **控制**：按钮只接受本页面发出的 JSON 请求。浏览器在 `Sec-Fetch-Site` 里注明请求是否由同一地址的页面发出，网页无法伪造，服务端以它为准；经代理访问时 Host 可能被改掉，不能拿来比对。不发这个头的旧浏览器改为核对 `Origin` 与访问地址一致。被拒绝时提示里写明原因。实盘账本不能在网页上解除暂停。出现链重组或订单未知时，网页也不能恢复。每次操作都写入审计记录并发出提醒。
- **资金参数**：“风控参数”卡片里点“修改资金参数”，可以调高或调低策略本金、每单金额或比例、单笔上限、每期累计买入、同时持仓市场和亏损上限。保存前服务端先核对并列出改动，确认后才写入账本，常驻进程从下一笔决策起按新数值下单，同时发出 Telegram 提醒并写入审计记录。改策略本金时策略现金按差额增减，不能低于持仓占用的资金。开不出单的组合会被拒绝并说明原因，例如每单金额超过单笔上限、每期累计买入、亏损上限或策略本金。页面打开后数值被别处改过时，保存会被拒绝，需要刷新。常驻进程要先用新版本启动过一次，才能在网页上修改。与配置不同的数值，旁边注明配置里的数值。重启时配置里这几项没改过就沿用控制台的数值，改过任何一项就全部以配置为准。注意：令牌除了能让机器人停下，现在也能调高这几项风险，请像私钥一样保管。
- **跟单名单**：“集群”页的观察账号表多了“跟单”一列，写明实盘跟单、模拟跟单或仅观察，每行有“跟单”或“取消跟单”按钮。待复核地址旁的“确认并跟单”把它确认为关联账号并加入跟单。“导入地址”卡片里每行粘贴一个地址，地址后空一格可以写备注名，点“检查”后逐个选择只观察还是跟单；超过阈值的外部余额旁的“导入…”会把地址填进去。每次保存前服务端先核对并列出改动，确认后才写入账本，常驻进程从下一笔决策起按新名单跟单，同时发出 Telegram 提醒（“跟单名单已修改”，只加观察时是“观察账号已添加”）并写入审计记录。新加的地址一般 15 秒内开始实时跟踪。取消跟单的账号不再开新仓，已经跟着它开的仓位仍跟随它减仓。会被拒绝的地址：本机器人自己的钱包、`config.json` 的排除名单、交易所合约和系统地址、观察名单里的资金或中转地址、观察名单标为非交易账号的地址。一次最多 50 个地址，跟单账号最多 100 个。常驻进程要先用新版本启动过一次，才能在网页上修改。
- **重启时的跟单名单**：配置里的名单（实盘是 `LIVE_ALLOWLIST`，模拟盘是观察名单里的初始跟单账号）和上次启动时一样，就沿用控制台改过的名单。配置改过，就只按配置的改动增减：配置里新加的账号加入跟单，配置里删掉的账号取消跟单，控制台的其他改动保留。启动时如果因此改了名单，会发 Telegram 提醒列出增减。本机器人自己的钱包和排除名单里的地址总会被去掉。
- **新关联账号自动跟单**：“集群”页的开关，默认关闭。打开后，机器人核实的新关联账号（资金来自观察账号，并且 Predict 接口查到是账号）在核实的同时加入跟单，这条“新关联账号”提醒里写明已自动加入和现在跟单的账号数，不想跟就在观察账号表里取消。只对打开后核实的账号生效，打开前已经在观察的账号不变；待复核地址要等核实后才会加入。本机器人自己的钱包（包括执行钱包）、排除名单、交易所合约和系统地址不会加入，跟单账号已满 100 个时也不加入，提醒里写明原因。关闭后新核实的账号只观察，已经自动加入的账号继续跟单。打开和关闭都发 Telegram 提醒（“跟单名单已修改”）并写入审计记录，重启后保持原来的状态。资金往来不能证明是同一个人，打开后可能跟到不相关的账号；实盘会用执行钱包的真钱下单，单笔、单个市场和每天的亏损仍受资金参数限制。常驻进程要先用新版本启动过一次，才能在网页上打开。
- **令牌能加跟单地址**：拿到令牌的人可以让实盘机器人跟任意地址下单，例如加入自己的钱包，再故意和机器人对着成交，亏的是执行钱包的钱。令牌只粘贴到控制台页面，不要发给别人，也不要截图。令牌发出去过或截过图，执行 `sudo bash live.sh web-token` 换新令牌。收到不是你做的“跟单名单已修改”提醒时，先在 Telegram 发紧急停止，再换令牌。不用 `live.sh` 时，删除数据目录里的 `web-token` 再重启控制台，也会生成新令牌。
- **网络**：服务是明文 HTTP。不要把端口直接开放到公网，请经 SSH 隧道、内网或 HTTPS 反向代理访问。Compose 只把端口发布在宿主机本机。谷歌云的 `web` 操作需在装有 Google Cloud CLI 和浏览器的电脑上运行。经 Cloud Shell 网页预览已能打开实盘控制台和查看数据。按钮原先比对 `Origin` 与 Host，在网页预览下被误拒，已改为以 `Sec-Fetch-Site` 为准，改后的效果还没在网页预览上实测。

## 测速与复盘

`latency` 命令实测从链上出块到本程序下单的各阶段耗时，默认监听 60 秒，结果存入账本。网页控制台的“测速”页列出最近一次测速、历次测速记录，以及每个实时信号在各阶段花的时间。

```sh
cargo run --release -- latency                # 本机，需要 BSC_RPC 和 BSC_WSS
cargo run --release -- latency --seconds 300  # 可监听 10 至 600 秒
docker compose exec -T bot predict-cluster latency
sudo bash live.sh latency                     # 实盘：结果存入实盘账本
bash google-cloud.sh latency                  # 谷歌云：在虚拟机上测
```

- **测什么**：订阅全部 Predict 成交日志，不限于名单。同时订阅新区块头。记录每个区块第一条日志的到达时间，按常驻进程的做法取区块头：推送先到就不用等，日志先到时取推送和 HTTPS 节点中先到的那个。每个区块另外照旧问一遍 HTTPS 节点，作为对照列出。另测 Predict 接口往返 10 次（建连那一次单独列出）、数据目录所在磁盘的 40 次同步提交，以及账本里最近 1000 次实时决策的耗时。
- **出块时间**：取区块头里的毫秒时间，BSC 每 0.45 秒出一个块。
- **预估**：模拟买入等于出块到可以决策，加上决策、预留记账和一次落盘。模拟卖出的可以决策时刻取区块头就绪和收到后 `sellBatchMs` 两者中较晚的一个。实盘发出比模拟买入多一次落盘，实盘回复再多一次接口往返。实盘两行是估算，测速不会真的下单。每个区块单独计时。常驻进程一次只等一个区块头：前一个区块的成交还在等区块头时，后一个区块的成交要排队。区块头先推送到的区块不用等。这段排队不在预估里，只在“实际信号”的合计里。
- **实际信号**：常驻进程为每个实时信号记下区块时间、区块头就绪和交给决策的时刻。“测速”页据此把每个信号拆成出块到收到推送、区块头、卖出合并等待、排队、决策和下单几段。只有 `FEED=network` 的实时信号有这些记录，回放和断线补录的不计入。
- **影响**：测速期间约每秒多 2 至 3 个节点请求，可以和常驻进程同时运行，公开节点可能因此限流。账本只增加一条测速记录，只保存节点的主机名，不保存完整地址或 Key。临时文件测完即删。
- **回退**：新增的两张表旧版程序会忽略，回退版本不需要迁移。

## 模拟策略

所有金额和价格均使用十进制字符串，内部 18 位定点整数，乘除用 256 位中间数。配置值是模拟初值，未做盈利验证。

| 配置 | 默认行为 |
| --- | --- |
| asset、seconds | 仅 BTC 涨跌 300 秒，其他市场只记录 |
| trigger、windowMs | 单账号主动买入 3 秒首次累计到 500 U |
| sellBatchMs | 同一订单连续卖出合并窗口，默认 50 毫秒，可设 0 关闭，最多 250 毫秒 |
| confirmations、confirmMs | 单号触发。设为 2 时需两个不同账号在确认窗口同向 |
| fixed、ratio | 固定 5 U。ratio 大于 0 时改按比例：目标 3 秒内主动买入首次超过 trigger 那一刻的累计额乘以 ratio，0.01 即 1%。两种都受单笔上限约束，买入不足 1 U 不下单 |
| chase、maxPrice、sellSlip | 绝对追价 0.01 U、最高买价 0.99、卖出允许折让 0.03 |
| maxOrder、maxMarket、maxMarkets、loss | 单笔 5 U、每期累计买入 10 U、同时一个市场、北京日已实现亏损加持仓成本不超过 20 U。超过单笔上限的按上限下单，超过其余限额的整单跳过 |
| expiry、bookAge、cutoff | 信号 3 秒、盘口 1 秒、收盘前 20 秒不开仓 |
| reversals | 每期最多额外反手一次 |
| blocks、auditBlocks、maxBlockRange | 确认深度、校验快照间隔、补漏区块范围上限 |
| healthAlertMs | 可选，`config.json` 默认不写。数据源累计中断达到此时长才推送提醒，推送过的中断恢复后稳定此时长才推送“已恢复”。默认 30000 毫秒，0 为立即推送，最长 600000 |
| hops、relaySeconds、relayFee、dust | 可追踪中转层数、每跳时限、最大扣费、最小转账 |
| fanout、fanoutWindowSeconds | 默认 1800 秒内累计向 20 个不同地址转出，列为公共路径，跨重启保留 |

策略只从一条经过检查的实时链上路径开仓。目标卖出按其卖前份额和本机器人净仓比例减仓。每条链上日志单独去重、落库、与 REST 对账。连续卖出按同一目标、场次、方向、订单哈希和吃单或挂单的角色聚合，新订单、角色改变、到期或买入会结束当前窗口；连接中断时，等待中的卖单先交给策略再重连。后续新成交只对未消费的增量再按比例减仓。小额减仓累积到起订门槛，卖单不受开仓门槛限制。目标某一方向剩下不到 1 份（价值不到最小买入额 1 USDT），视为已经平仓：本机器人随之全部卖出，这点零头也不算双向持有。本机器人自己剩下不到 0.01 份（交易所最小卖出量）卖不掉，记为零，成本计入亏损。其他账号不能强制切换跟随对象。双向持有、未平仓、部分退出、在途单或对账异常均不能直接反手。模拟开仓要求全部可成交，退出允许部分成交并取消余量。已确认结算的输方计零，赢方按兑付额计入模拟现金一次。现金、已映射市场的可见持仓和外部余额分开显示。钱包现金不代表可下单额度。

## 本地开发与离线验收

Rust 1.94.1、Python 3、C 编译器用于编译内置 SQLite。无需 Node.js。原生进程读取已设置的环境变量，默认不加载 .env 文件。

```sh
python3 check_fixtures.py
cargo fetch --locked
sh verify.sh
target/release/predict-cluster replay
target/release/predict-cluster tg-test
MODE=paper FEED=offline TELEGRAM_SEND=no target/release/predict-cluster run
```

另一个终端可执行 `target/release/predict-cluster status`。前台运行用 Ctrl+C 停止。云环境可先执行 `sh scripts/cloud-setup.sh`，然后 `. ./scripts/cloud-env.sh`。一键验证依次运行输入校验、Google Cloud 脚本测试、格式检查、两种构建的 Clippy 和 Rust 测试，再运行默认 release 构建、三遍回放和通知预览。网络测试只使用临时回环服务。安装缓存就绪后，可用 `docker build --network none --target tests .` 在禁用外网的容器中验证。

本次运行的具体结果和时间指标见[离线验收记录](docs/validation.md)。

### 真实样本和合成实验

| 目标 | 买涨 | 卖涨 | 买跌 |
| --- | --- | --- | --- |
| koopqp12 | 01:55:21，340 笔 | 01:56:47，162 笔 | 01:57:32，275 笔 |
| fdgsjibgvsjig | 01:55:29，87 笔 | 01:56:59，47 笔 | 01:57:36，66 笔 |

时间为 2026-12-13 北京时间。程序按区块和日志序号解码 977 条真实成交，核对 28 个不同订单哈希。六组逐项比较首尾时间、首笔哈希、方向、笔数、不同订单数、USDT 和份额。8 笔转账使用独立初始名单及样本账号查询，识别 3 个仅观察账号。余额快照只报 mkie333666，7 个超线外部地址单列。

`simulation.json` 中的盘口、费用、深度和门槛为合成值。以区块秒构建模拟时钟。同一秒内的样本视为在相同模拟时间被观察，默认 50 毫秒窗口下逐笔保留 977 条日志，产生 1 次买入和 1 次按比例减仓。三遍累计意图数均为 2。其余卖单未通过模拟价格保护或不属于当前跟随对象，旧仓未确认平掉，因此该样本下没有自动反手。合成测试另行验证两个方向的完整反手。回放不提供历史收益估计。

`simulation.metrics` 的数组依次为 P50、P95、P99。decision_us、paper_submit_us、paper_confirmation_us 为本地判断、写入意图和本地模拟回报处理的微秒耗时。源时间只有秒精度，实际观察时只给粗略秒级上界。样本没有真实到达时间，source_seconds_upper 为空。失败率使用百万分比，跳过与部分成交单列。目前没有足够的实盘盘口和到达时间来比较不同延迟或单双账号策略的收益。

### 延迟和单号、双号的对照实验

联网模拟积累完整场次后，用以下命令离线分析。默认选择最近有目标成交且已结算的场次，指定数字 ID 可使用 `compare --market 真实市场编号`。

```sh
docker compose exec -T bot predict-cluster compare
```

实验只读模拟账本，在内存中分别重放 500、1000、2000、3000、5000 毫秒的额外延迟，每种分别要求一个或两个不同账号同向。延迟从原决策时刻开始，保留实际收到数据的时间和当时已经收齐的卖单分组。只使用决策时已收到、交易所时间不晚于该时刻且仍然有效的盘口和市场参数。最后才使用结算结果。

- 每组报告开仓、减仓、跳过原因、价差、冲击、估算手续费和结算后净变化。按当前模拟配置从单场次起始资金独立开始，保留信号过期规则。默认 3 秒过期，额外延迟 5 秒将失去开仓资格。
- `insufficient` 表示缺少有效盘口、完整时间序列、当时的参数、链上确认、成交对账或结算结果。该组合不输出收益。只有旧版行情或 fixtures 时无法生成真实数据对比。`no_order` 表示信号未通过模拟风控。
- 单场次模拟不包含市场排队、其他场次的资金占用、网络抖动或真实成交保证。请勿把有限场次外推为可实现收益。

### 接口检查与限制

2026-12-14 按官方 @predictdotfun/sdk 1.3.8 核对 BSC 56 的 USDT、交易合约、条件代币合约，以及 OrderFilled 和 ERC-1155 ABI。Rust 直接解析协议。官方文档与 OpenAPI 在当前云环境返回 403。已辅助检查[第三方保存的旧版 REST 规范](https://github.com/influenzETH/predict-client-rs/blob/05eed7838cfc9179deefd29b0121c2469b7f13a9/openapi/openapi.json)，其字段与任务中的新接口存在差异，特别是账号查询、成交腿哈希、最小订单和费用指数。没有用主网凭证进行验证，也没有向 Telegram 发送真实消息。API 响应字段、限流、心跳、最小订单、费用模型及主页链接仍需联网核验。2026-12-16 起官方文档可以访问，市场发现、盘口订阅和下单门槛已按现行 OpenAPI 改写，见[验证记录](docs/validation.md)。

- BSC 仅用 eth_chainId、eth_blockNumber、eth_getBlockByNumber、eth_subscribe logs、eth_getLogs、eth_getCode 及只读 eth_call。USDT 合约为 `0x55d398326f99059ff775485246999027b3197955`。目标持仓按映射场次的 ERC-1155 balanceOfBatch 核验，不覆盖所有未映射历史市场。
- `GET /v1/account/{address}` 核验智能钱包地址。`GET /v1/orders/matches` 使用 marketId 或 signerAddress、first、after，按页重叠扫描，每页一次提交。同毫秒和迟到数据按稳定键归并，逐腿读取买卖、结果、份额、价格和费用。restAmountUnit 默认为 wei，只有确认接口使用十进制份额时才改为 shares。冲突会冻结该场次。
- 自动发现按官方的系列接口找场次。`GET /v1/series?marketVariant=CRYPTO_UP_DOWN` 找出与 `asset` 和 `seconds` 相符的涨跌系列，`GET /v1/series/{slug}/rounds` 读取尚未结束的场次，第一个是当前场次，其后是下一期。市场对象本身不带起止时间，起止时间、价格源和系列都取自场次，与市场自带的字段冲突时整个场次不用。每个市场要求 Up/Down 两个结果、结果 ID（positionId）和费用字段。`GET /v1/markets/{id}` 刷新状态与费率，`/v1/markets/{id}/orderbook` 读取盘口快照。手动映射（`autoMarkets=false`）读取 `markets.json`。
- 官方市场没有最小下单字段，门槛按交易规则固定：买入至少 1 USDT，市价卖出至少 0.01 份，卖出没有金额下限。涨跌市场有下单延迟（`speedBump.delayMs`），非只挂单的订单要等这段时间才进盘口，期间盘口变化超过签名的最差价格时，全部成交否则取消的市价单会被取消。
- `wss://ws.predict.fun/ws` 握手时带 `x-api-key`，每个市场单独订阅一次 predictOrderbook/{marketId}（服务端只读取订阅参数里的第一个主题），要求 permessage-deflate。断线清缓存，重连后重新订阅。确认扫描和 REST 只补账，未决订单、补漏错过退出和重组会告警。默认发布版不认证执行钱包。单独编译的可选适配器仅订阅自己的 predictWalletEvents，收到事件后按订单哈希和规范链重新核对。
