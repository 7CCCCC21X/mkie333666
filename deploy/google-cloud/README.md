# Google Cloud 常驻部署

建议用 Google Compute Engine。主进程持续订阅 WebSocket，以 systemd 启动，SQLite 保存在虚拟机的持久磁盘上。没有 Web 管理端，也不开放业务端口。发布包包括 Linux x86_64 Rust 可执行文件，目标虚拟机无需 Docker、编译器、GitHub Token 或交易私钥。所有命令只支持模拟交易。

## 在 Google Cloud Shell 部署

先选中有计费账号的项目。新建将启用 Compute Engine、IAP 和 OS Login API，需要相应 Service Usage、网络、实例和防火墙管理权限。还需要读取项目与计费状态、IAP 隧道和 OS Login 管理员权限。脚本不创建计费账号、不授予 IAM 角色。操作前请确认项目、区域、费用。已有实例可跳过创建权限与计费检查。

将提供的 `Predict-Google-Cloud.tar.gz` 上传到 Cloud Shell 主目录，先在可信渠道核对外层压缩包的 SHA-256。然后执行以下命令。

```bash
cd ~
tar xzf Predict-Google-Cloud.tar.gz
cd Predict-Google-Cloud
export GCP_PROJECT_ID="$(gcloud config get-value project)"
export GCP_ZONE=asia-southeast1-b
export GCP_INSTANCE=predict-paper
export GCP_MACHINE=e2-small
bash google-cloud.sh plan
bash google-cloud.sh check
```

如果项目未设置或显示错误，将 GCP_PROJECT_ID 改成正确项目 ID。plan 只显示配置，check 只读。下面两条路径二选一。

### 新建专用虚拟机

确认可产生费用后执行一次。

```bash
bash google-cloud.sh create
```

使用 Debian 12、20 GB pd-standard 启动盘、删除保护、保留启动盘、临时外部 IPv4 供出站访问。创建独立 VPC 和 10.67.0.0/24 子网。脚本只允许 IAP 的 35.235.240.0/20 访问带指定标签机器的 TCP 22。使用 OS Login、短时 SSH 密钥，不挂载 Google 服务账号。可按需求改为 e2-micro 或 e2-medium。虚拟机、磁盘、外部 IPv4 与流量均有可能计费。不要假设属于免费层。

### 安装到已有机器或升级

目标必须为运行中的 x86_64 Debian 12/13 或 Ubuntu 24.04，具备 systemd、IAP SSH 和免密 sudo。确认目标机器没有另一份需要保留的同名服务。脚本不改现有 VM 的网络、SSH、服务账号或磁盘。已有机器的防火墙和权限由管理员维护。

```bash
export GCP_INSTANCE=实际实例名
export GCP_ZONE=实际可用区
bash google-cloud.sh deploy
```

创建后若 IAP 尚未就绪，机器仍会计费。核对 IAP 权限、OS Login、TCP 22 规则、机器状态和组织策略，修复后使用 deploy 重试。请勿为 SSH 放开全网。上传通过 IAP，执行前在本地和远端验证校验和。安装仅复制发布包中的程序和配置，保留机器上的 bot.env、config.json、markets.json 和原有数据库。旧服务有联网配置时，重新部署会按原配置启动。

## 验收与运维

```bash
bash google-cloud.sh status
bash google-cloud.sh health
bash google-cloud.sh replay
bash google-cloud.sh compare
bash google-cloud.sh tg-test
bash google-cloud.sh logs
bash google-cloud.sh balances
bash google-cloud.sh watch
bash google-cloud.sh alerts
```

新装后应为 `mode=paper`、`feed=offline`、`live=false`、`exchange_compiled=false`、`telegram=preview`、`running=true`。心跳只说明程序活着。回放包含 977 条目标成交、28 个订单哈希和 6 组交易。使用发布包默认参数和合成盘口，三遍累计都是 2 个模拟意图，1 次买入、1 次减仓。没有真实历史盘口，无法估算收益。compare 只读本地采集数据，按最近已结算场次比较延迟，缺少真实盘口和到达时间时显示 insufficient。此处 tg-test 强制仅预览。程序保持运行不需要 Cloud Shell 一直打开。

| 操作 | 结果 |
| --- | --- |
| `bash google-cloud.sh pause` | 暂停开仓，允许减仓 |
| `bash google-cloud.sh emergency` | 紧急停止全部模拟动作，重启后仍保留 |
| `bash google-cloud.sh resume` | 本地恢复，拒绝绕过未决订单与链重组 |
| `bash google-cloud.sh recover`、`recover-yes` | 前者只说明解除链重组停机会做什么，后者执行，之后再用 resume 恢复 |
| `bash google-cloud.sh stop`、`start`、`restart` | 管理 systemd 进程 |
| `bash google-cloud.sh rollback` | 切换至上次发布，保留配置和数据库 |
| `bash google-cloud.sh shell` | 通过 IAP 登录虚拟机 |
| `bash google-cloud.sh web-token` | 显示网页控制台的访问令牌 |
| `bash google-cloud.sh web` | 在虚拟机上临时启动网页控制台，经 IAP 隧道转到本机 http://127.0.0.1:8787 ，按 Ctrl+C 结束 |
| `bash google-cloud.sh latency` | 在虚拟机上测速约 1 分钟，可与常驻进程同时运行。需要 `bot.env` 里的 `BSC_RPC` 和 `BSC_WSS`。结果存入账本，网页控制台的“测速”页可复盘 |

网页控制台只在 `web` 会话期间运行，只监听虚拟机本机，不新增防火墙规则或公网端口。`web` 需在装有 Google Cloud CLI 和浏览器的电脑上运行，经 Cloud Shell 网页预览访问未经测试。页面和安全规则见仓库中文 README。

升级失败会尝试退回上一程序版本。回滚不会撤销数据库迁移，跨版本升级前先备份。连接服务器后用 `sudo predictctl status` 查询，`sudo predictctl stop` 停止，`sudo predictctl start` 启动。配置在 `/etc/predict-paper/`。数据库、WAL 和锁位于 `/var/lib/predict-paper/`。停服务后备份整个目录并限制备份权限，定期监控磁盘容量。

**停止进程不会停止 VM 计费，停止 VM 也可能仍有磁盘等费用。** 长期停用需要到 Compute Engine 检查并停止虚拟机。已开启删除保护，删除前先备份，核对保留磁盘、IP 和网络资源，按需手工清理。脚本没有删除云资源的命令。

## 只读联网与 Telegram

执行 `bash google-cloud.sh shell` 进入机器。用 `sudoedit /etc/predict-paper/bot.env` 在本地编辑。不要将密钥写进命令、部署包、仓库、实例元数据或聊天。该文件默认仅 root 可读，按 systemd EnvironmentFile 语法填写，不使用 export。

- 只读监控需设置 `FEED=network`、`BSC_RPC`、`BSC_WSS` 和 `PREDICT_API_KEY`，节点需支持历史读取与日志订阅。两个节点变量各可填 1 至 4 个地址，用英文逗号分隔，第一个出错时自动改用下一个。“提前看”另用 `AHEAD_WSS`，不设置时打不开；它要节点推送全网的待打包交易，只能填不按量计费的节点。`POLY_WSS` 和 `POLY_RPC` 是跟 Polymarket 账号用的 Polygon 节点，不设置时用两个公共节点。保持 `MODE=paper`。
- 在 Telegram 的 @BotFather 创建机器人，向其发送 /start，先填写 `TELEGRAM_BOT_TOKEN`。在轮询关闭时运行 `sudo predictctl tg-chats` 查询最近的聊天和用户 ID，核对后填写 `TELEGRAM_CHAT_ID`。该查询不会发送任何消息。设置 `TELEGRAM_SEND=yes` 后会实际发送新提醒。多个聊天 ID 用逗号分隔。若启用控制指令，还需填写数字用户白名单 `TELEGRAM_USER_IDS` 并设 `TELEGRAM_POLL=yes`。不需要控制时保持关闭。
- `sudoedit /etc/predict-paper/config.json` 调整风控与提醒。`markets.json` 为经核实的场次映射。详见仓库中文 README。执行 `sudo predictctl restart`，再看 `sudo predictctl status` 和 `sudo predictctl logs`。检查数据源状态、已确认高度和提醒投递结果，不能只看心跳。

## 从源码制作相同格式的部署包

在仓库根目录执行 `bash scripts/package-gce.sh`，输出 `dist/Predict-Google-Cloud.tar.gz`，需要可构建 Linux/amd64 镜像的 Docker 环境。已有本地构建的镜像可设置 `PREDICT_GCE_IMAGE`。打包时会检查镜像内可执行文件的构建标记，拒绝含实盘交易组件的镜像。仅使用自己信任的源码和镜像。构建前检查 config.json、markets.json 和 watchlist.json 无敏感定制内容。不要把 .env 或机器上的 bot.env 放入包中。
