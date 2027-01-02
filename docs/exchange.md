# 交易适配器与接口核验记录

默认的 Rust 二进制、Compose 的 `bot` 镜像和 Google Cloud 压缩包均不包含认证签名与交易请求代码，用 `status` 可看到 `exchange_compiled=false`、`live=false` 与 `mode=paper`。只有 Compose 的 `live` 服务会单独编译下单功能，用法见 README 的“实盘（Docker Compose）”。交易所接口和费率尚未通过当前生产服务核验。

## 核验范围

2026-12-14 使用 `@predictdotfun/sdk` 1.3.8 对照部署地址、OrderFilled ABI、EOA 与 Predict Account 的签名流程、EIP-712 摘要和市价单整数参数。项目以 Rust 实现协议，运行时无需 Node.js。SDK 的计算结果作为离线测试向量保存在 `src/net/exchange/signing.rs`。测试用临时随机签名人校验签名恢复，不记录私钥、JWT 或签名值。

最初访问 [官方文档](https://dev.predict.fun/llms.txt) 和 [OpenAPI](https://dev.predict.fun/openapi/rest.json) 得到 HTTP 403。2026-12-16 起可以访问，市场发现、盘口订阅和下单门槛已按现行 OpenAPI 改写，见[验证记录](validation.md)。辅助对照的是 [第三方保存的 REST 规范副本](https://github.com/influenzETH/predict-client-rs/blob/05eed7838cfc9179deefd29b0121c2469b7f13a9/openapi/openapi.json)，文件 SHA-256 为 `f76d9f6be92b77ca1b3f28e49c384537bc35027ffb7f9fc2ba52768d13d3c890`。副本没有覆盖任务要求的全部新字段。联网前需核对以下项目。

| 接口或数据 | 本实现读取或提交的内容 | 未验证的情况 |
| --- | --- | --- |
| GET /v1/account/{address} | 目标智能钱包地址、用户名，404 保留候选 | 此路径来自开发要求，旧规范仅列出 /account。须确认公开查询权限和新号数据结构 |
| GET /v1/orders/matches | marketId 或 signerAddress，first、after，分页重叠。交易哈希、订单哈希、方向、signer、逐腿数量、价格、费用 | 旧规范未覆盖腿哈希等信息。字段不足或无法归并会冻结市场 |
| GET /v1/series、/v1/series/{slug}/rounds、/v1/markets/{id} | 系列、场次起止、价格源、结果 ID（positionId）、风险类型、价格精度、feeRateBps、feeExponent、下单延迟 speedBump | 字段已按现行 OpenAPI 核对。市场没有门槛字段，按交易规则固定为买入 1 USDT、市价卖出 0.01 份。尚未用真实凭证读到线上数据。手动映射也要从行情刷新状态、映射、费率与指数 |
| GET /v1/markets/{id}/orderbook | 全量 YES 盘口，时间为毫秒，价量按十进制读取 | 需核验线上心跳、深度更新和小数位 |
| Predict WebSocket | 握手带 x-api-key，每个主题单独订阅：predictOrderbook/{marketId}、predictWalletEvents/{jwt}，permessage-deflate | 只订阅本人钱包。收到事件后唤醒查单，事件本身不增加仓位。交易状态由 REST 定期刷新 |
| GET /v1/auth/message、POST /v1/auth | 动态挑战、signer、message、signature，令牌到期前刷新 | 测试只使用回环 HTTP 与 WS 服务器 |
| POST /v1/orders | MARKET，isFillOrKill、isMinAmountOut、slippageBps、自成交与冻结余额策略、带哈希签名订单 | 必须再次确认生产接口对最小收到量、买卖价格限制、精度截断和费用的定义 |
| GET /v1/orders、GET /v1/orders/{hash} | OPEN 订单、按签名哈希返回的市场、订单主体、状态和累计份数 | 需要核验最新状态枚举和结算时序。查不到、`data` 为空、状态认不出或份数与链上不符时订单保持未知；确认区块超过签名有效期 30 秒后，按链上确认的成交入账 |
| POST /v1/orders/remove-by-hash | 仅处理本策略已落库、经查单核验并仍为 OPEN 的哈希 | 只移除本策略挂单。下单延迟期间订单还没进盘口，查到 OPEN 不算挂单：过了下单回复的 `removalLockedUntil`（最多按发单后 10 秒算）再 3 秒仍为 OPEN 才移除并暂停开仓，没有这个时间的从发单算起 3 秒。移除请求的回答记在订单上：`noop` 表示盘口当时没有挂着它，`removed` 表示它在盘口挂过。前一次请求没有明确回答（超时、处理中）时，后一次的 `noop` 不能说明它没挂过：订单可能就是被前一次移掉的。撤单与链上结算存在竞态，需等待双重确认 |

链 ID 固定 56。token ID 为十进制 uint256 字符串。链上金额与份额、下单的 makerAmount、takerAmount、pricePerShare 使用 18 位最小单位，价格与预算在本地使用十进制字符串。成交补账数量默认按 wei 解析，配置 `restAmountUnit=shares` 可显式指定十进制份额。手续费对象的 SHARES 和 COLLATERAL 分别表示份额和抵押品。费用估计来自逐档模拟，最终只按确认回执更新。

## 离线验证

```sh
cargo test --locked --offline --all-features --lib exchange::
cargo build --locked --offline --release --features exchange --target-dir target/exchange
```

编译本身不会启动程序。默认情况下，即使带该功能编译，运行仍使用 paper。测试覆盖授权缺失、本人地址和合约签名人不符、自成交保护、钱包订阅、重复调度、认证期间状态变化、提交超时后重启、补到已成交回执、撤单等待确认和紧急停止。测试中的 RPC、交易服务与 Telegram 请求均为本机回环服务或只预览。

## 本地启用条件

推荐使用 Docker Compose 的 `live` 服务和 `live.sh`，它会替你完成下面各项，私钥通过隐藏输入写入仅 root 可读的文件。仓库只附带保守的初始风控文件 `deploy/live/risk.json`，不附私钥。不要向聊天、Git、日志、命令历史或 Telegram 提供任何凭据。Google Cloud 模拟服务没有切换入口。手动运行时须满足以下条件。

1. 在独立受控主机和数据目录中使用单独编译的 `target/exchange/release/predict-cluster`。跟随名单只允许初始 12 个策略账号中的明确子集，有两种写法，只能选一种：在单独维护的本地名单里填写 `live_allowlist` 并通过 `--watchlist` 传入；或者设置 `LIVE_ALLOWLIST`，取值 `all` 表示全部 12 个信号账号，也可以填用逗号分隔的地址。这只是第一次启动时的跟单名单，之后可以在网页控制台的“集群”页增减，重启时配置没改就沿用控制台的名单（见 README 网页控制台的“跟单名单”）。自动发现的账号默认只观察；在控制台打开“新关联账号自动跟单”后，机器人核实的新关联账号会自动加入跟单，每加入一个都发提醒（见 README 网页控制台的“新关联账号自动跟单”）。下单前再按账本里的当前名单核对一次，名单缺失时不发送开仓订单。
2. 使用受限的本地环境文件设置 `EXECUTION_ADDRESS`、`EXECUTION_KIND`（eoa 或 predict）和 `EXECUTION_KEY_FILE`。最后一项只接受本机受保护的文件路径，文件须为普通文件且仅所有人可读写。执行钱包不能是目标、资金路径或公共合约地址。Predict Account 会核对 ECDSA 验证器中的实际所有者。
3. 将 `LIVE_RISK_FILE` 设为独立的风控 JSON 文件路径，全部字段必须提供，不能直接使用模拟配置。以下表格列出单位。实盘启用前应单独评估本金、费用、最坏亏损与可承受风险。
4. 必须配置 HTTPS 的 `BSC_RPC`、WSS 的 `BSC_WSS`、`PREDICT_API_KEY` 或相应的 `_FILE` 路径。`AHEAD_WSS` 可以不配：它只给“提前看”和“提前下单”用，不配时这两项打不开，也不会改用 `BSC_WSS`。`POLY_WSS`、`POLY_RPC` 也可以不配：不配时跟 Polymarket 账号用两个公共 Polygon 节点。最后由本人明确选择 `FEED=network`、`MODE=live`，并将 `LIVE_CONFIRM` 设置为 `I_ACCEPT_REAL_ORDERS_FOR_` 后拼接完整小写执行地址。任何缺项都会拒绝初始化或阻断发送。
5. 先运行 `live-check` 做只读预检。它核对私钥文件、钱包类型和签名人、USDT 余额、当前场次所用交易合约的额度与份额授权、交易所登录和未成交挂单，不签链上交易，不下单。全部通过才返回成功。输出的 `markets` 列出找到的当前和下一期场次及下单延迟 `order_delay_ms`。找不到当前场次只写进 `notes`，不算失败。
6. 由本人自行选择启动 `run`。查看 `status`、`pause`、`emergency`、`resume` 时使用相同模式、配置、名单和数据目录。实盘独立使用 `predict-rust-live.sqlite`，绑定执行地址，不复用模拟账本。

| 风控文件必填字段 | 类型与单位 |
| --- | --- |
| maxOrder、maxMarket、loss、trigger、fixed | 十进制字符串，单位 U，分别为单笔、单期、当日亏损、触发额和固定金额 |
| capital | 十进制字符串，单位 U。只是必填项，不限制实盘能动用的金额：实盘按执行钱包的实际 USDT 余额下单 |
| ratio | 十进制字符串。大于 0 时优先于 fixed：目标 windowMs 内主动买入首次超过 trigger 时的累计额乘以此值，0.01 即 1%。仍受单笔限额约束 |
| chase、maxPrice、sellSlip | 十进制字符串，单位 U/份，固定追价、最高买价和卖出折让 |
| expiry、bookAge、cutoff、windowMs、confirmMs、sellBatchMs | 整数毫秒，信号有效期、盘口有效期、收盘前保护期、成交窗口、多人确认窗口和卖单合并窗口 |
| buyBatchMs、buyQuietMs | 整数毫秒，可省略。主动买入合并窗口（默认 80）和窗口内的静默间隔（默认 30）：同一钱包的后续成交超过静默间隔没来就决策，最晚到窗口结束。单钱包风控的 `buyQuietMs` 只替换这一个钱包的静默间隔，0 为不等 |
| maxMarkets、reversals、confirmations | 整数，同时持有市场数、每期额外反手上限、所需同向人数 |

fixed、ratio、maxOrder、maxMarket、maxMarkets、loss 六个资金字段启动时写入实盘账本，网页控制台可以在运行中调高或调低，下一笔决策起生效。之后启动时，风控文件里这六个字段与上次启动相同，就沿用账本里的数值；有任何不同，就全部改用文件里的数值。累计亏损上限没有对应的文件字段，只在网页控制台设置，存在实盘账本里，规则见 README 的“累计亏损上限”。`live-check` 的 `limits` 显示启动后生效的数值，`source` 注明来自风控文件还是网页控制台。

chase、maxPrice、trigger、windowMs 四个策略字段也能在网页控制台改，chase 还能在 Telegram 改（`/chase`）。它们和六个资金字段分开记，账本里只存和文件不同的数值。之后启动时，文件里这四项中哪一项和上次启动不同，就只有那一项改用文件里的数值，其余沿用账本里的。在线改 chase 要小于 1。追价越大，盘口最差一档到限价的空间越大，换成的 slippageBps 也越大，最多 9999；接口允许 0 到 10000。

## 订单保护与异常处置

- 只允许本地构建的 FOK 市价单。签名前检查本人可用抵押品、授权、可卖净仓、在途订单、nonce、钱包 WS、最新盘口和市场参数。买入最多付到跟随价加追价（不超过最高买价），卖出最低卖到目标卖价减卖出折让。盘口最差一档到这条界线的空间按 SDK 的算法换成 slippageBps 一起签名：买入签名的最少份数、卖出签名的最少 USDT 按这个比例下调，下单延迟期间盘口变化没有越过界线就照常成交。签名的整数比仍保证均价不越过界线，无法保证时跳过。买入按签名金额成交，份数可能比计划少，但不少于签名的最少份数，也可能多几 wei（交易所按金额除以均价换算份数），都按链上回执记账。不会因最低交易量调高预算。
- USDT allowance、ERC-1155 isApprovedForAll、余额、持仓和 nonce 均为只读调用。程序不会申请授权。挂单或冻结资金不清时拒绝新增风险。手动仓不记为策略仓。
- SQLite 在提交前持久化意图、订单参数、订单哈希和一次性发送标记。已经发出、可能到了交易所的订单没有自动重试。确定没有发出的卖单（签名前检查没通过，本机没能发出，2 秒内没能连上交易所，或交易所直接以 HTTP 400、401、403、422、429 拒收）作废后，跟卖在 20 秒内用新的盘口另下一单，底价和签名前的全部检查不变，间隔从 0.25 秒起逐次加倍，交易所要求等待时等到那时。买单在同样情况下作废后不重下，只提醒，开仓照常；连续 3 笔买单都没有发出才暂停开仓，有一笔买单发到交易所，或人工恢复开仓后，重新计数，夹在中间的卖单不算。只有查询和确认区块的成交累计一致才记为最终状态。撤单需再次查到相同终态，且确认区块时间晚于首次观察到该终态。查单超时、状态未知或数量异常保持冻结，禁止再次提交。
- 市价单显示 OPEN 引起的暂停，在订单查到终态、又没有迹象表明它在盘口挂过时自己结束，之后推送“自动恢复开仓”。算数的终态有两种：FILLED，且移除请求的回答不是 `removed`；CANCELLED 且没有成交，且移除请求的回答是 `noop`、此前的移除请求也都有明确回答，或查单的 `statusReason` 是接口说明里列出的平台一侧的原因（例如 `ORDERBOOK_UNMATCHABLE`、`SETTLEMENT_FAILED`，只有新协议的订单带这个字段）。其余都保持暂停，等人工 `resume`：移除请求的回答是 `removed`；`statusReason` 是 `USER` 或 `ONCHAIN`；CANCELLED 没有 `statusReason`，或写的是市场已结束（`MARKET_RESOLVED`）、接口说明里没有的值，移除请求又没有得到算数的 `noop`；EXPIRED、部分成交、INVALIDATED；签名过期后按链上记录了结；移除请求由不记回答的旧版本发出；还有别的暂停原因、紧急停止或链重组停机；这类自动恢复已经连续 3 次。订单的取消来源照同样的依据记，比原来只少不多：移除请求得到过 `removed` 或 `noop` 的 CANCELLED 订单，平台写明 `USER` 或 `ONCHAIN`、或看不出是谁取消的而回答是 `removed` 时，记为机器人撤单；平台写明是自己取消的、或看不出是谁取消的而回答是 `noop` 时，记为交易所取消。移除请求没有得到这两种回答的，和原来一样记为交易所取消。
- 卖单份数保留 5 位有效数字，例如 9.876543 份按 9.8765 份卖出。全部退出时取整留下的零头不算没卖完，不再暂停开仓；不到 0.01 份的零头卖不掉，账本记为零、成本计入亏损，钱包里的这点份额不影响持仓核对。深度不够时只按底价以上的买盘下单，剩下的等比这次成交更新的盘口再卖，20 秒内没卖完才暂停开仓。已经发出的订单被取消，或部分成交后取消，仍会马上暂停开仓，提示核对剩余持仓。没卖掉的不到 1 份时，最多也值不到 1 U，比最小的买单还小，所以只发“未卖出”提醒，不暂停开仓，留到结算；这期间对方在这一场再买，不管哪个方向都不跟。例外：交易所判定订单无效、订单结果未知，或账本里没有这个市场的记录时，剩多少都暂停。仓位上千份时（多见于很低的价格），零头可能超过 0.01 份，会留到结算，这期间不能在这一场反手，也占一个持仓市场名额。
- 紧急停止阻断新自动动作，保留订单核查，报告策略仓位，不会代替本人清仓。停机重启不会补发历史信号。重启前就在排队的跟卖在剩下的时间里接着试，已经过时的直接提醒；重启时发现没发出的订单作废并提醒，不重下。若旧仓、在途单、失败结算或精度零头仍需处理，先在官方客户端核对，保留账本和回执，禁止清库绕过保护。
- 这套保护尚未用真实撮合服务验证。真实网络延迟、成交保障、费率、市场可用性与收益均无法据此承诺。
