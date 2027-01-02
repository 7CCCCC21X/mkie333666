//! The pages the bot answers with. They read the ledger and change nothing.
use super::*;

/// Read-only view of current copy-sizing and trigger settings, plus copy-pasteable commands.
pub(super) fn settings_page(c: &Connection, cfg: &Config) -> Result<String> {
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let eff_trigger = risk.effective_trigger(cfg);
    let eff_window_s = risk.effective_window_ms(cfg) / 1000;
    let eff_max_price = risk.effective_max_price(cfg);
    let eff_confirmations = risk.effective_confirmations(cfg);
    let bal_cap = if risk.max_balance_pct > ZERO {
        format!("，余额占比 ≤ {}", risk::format_pct(risk.max_balance_pct))
    } else {
        String::new()
    };
    let sizing = if risk.ratio > ZERO {
        let mode_basis = match risk.sizing_mode {
            risk::SizingMode::TargetCash => "目标买入额",
            risk::SizingMode::TargetShares => "目标买入份额",
            risk::SizingMode::Balance => "可用余额",
            risk::SizingMode::TargetNetPosition => "目标实时净持仓",
        };
        format!(
            "按比例：{mode_basis} × {}，单笔上限 {} U{bal_cap}",
            risk::format_pct(risk.ratio),
            short(risk.max_order)
        )
    } else {
        format!(
            "固定金额：每单 {} U（单笔上限 {} U{bal_cap}）",
            short(risk.fixed.min(risk.max_order)),
            short(risk.max_order)
        )
    };
    let copy_mode_line = match risk.copy_mode {
        risk::CopyMode::Quorum => format!(
            "{}（需 {eff_confirmations} 个账号同向）",
            risk.copy_mode.cn()
        ),
        _ => risk.copy_mode.cn().to_owned(),
    };
    let confirm_note = if eff_confirmations > 1 {
        format!("，仍需 {eff_confirmations} 个账号同向确认")
    } else {
        String::new()
    };
    let trigger = if risk.instant_follow {
        format!(
            "即时跟单（已开启）：跳过 {eff_window_s} 秒满 {} U 门槛{confirm_note}",
            short(eff_trigger)
        )
    } else {
        format!(
            "按门槛触发（即时跟单已关闭）：{eff_window_s} 秒内主动买入满 {} U 才跟{confirm_note}",
            short(eff_trigger)
        )
    };
    let exec_opts = {
        let mut parts = vec![];
        if risk.exact_tick_recovery {
            parts.push("单笔精确跳档还原开".into());
        } else {
            parts.push("精确跳档还原关（严格模式）".into());
        }
        if risk.max_chase_pct > ZERO {
            parts.push(format!(
                "相对追价上限 +{}",
                risk::format_pct(risk.max_chase_pct)
            ));
        } else {
            parts.push("相对追价关闭".into());
        }
        if risk.dynamic_shrink {
            parts.push(format!(
                "动态缩单 ≥ {}",
                risk::format_pct(risk.effective_min_fill_ratio())
            ));
        } else {
            parts.push("缩单关闭".into());
        }
        if risk.limit_wait_ms > 0 {
            parts.push(format!("限价短等 {} ms", risk.limit_wait_ms));
        } else {
            parts.push("短等关闭".into());
        }
        let mut adds = match risk.add_limit(None) {
            risk::AddLimit::Disabled => "同向加仓关闭".to_owned(),
            risk::AddLimit::Max(n) => format!("同向加仓 ≤ {n} 次"),
            risk::AddLimit::Unlimited => "同向加仓不限次数".to_owned(),
        };
        adds.push_str(&risk.unlimited_note(&risk::wallet_rules(c)?));
        parts.push(adds);
        if risk.sizing_mode == risk::SizingMode::TargetNetPosition
            || risk.catchup_enabled
            || risk.catchup_use_current_limit
            || !risk.auto_sync_in_flight
        {
            parts.push(if risk.catchup_enabled {
                format!(
                    "漏单补齐开（{}秒）",
                    crate::net_pos::effective_catchup_age_ms(&risk) / 1000
                )
            } else {
                "漏单补齐关".into()
            });
            parts.push(if risk.catchup_use_current_limit {
                "补齐按当前价开".into()
            } else {
                "补齐按旧限价".into()
            });
            parts.push(if risk.auto_sync_in_flight {
                "确认后自动补单开".into()
            } else {
                "确认后自动补单关".into()
            });
        }
        if risk.follow_maker_buys {
            parts.push("跟被动挂单开".into());
        } else {
            parts.push("仅跟主动买入".into());
        }
        if risk.ioc_buys {
            parts.push("买单可部分成交（IOC）".into());
        }
        if risk.final_sooner {
            parts.push("确认加快开（按链上最终确认）".into());
        }
        if risk.ahead_buys || risk.ahead_watch {
            let what = match risk.ahead_buys {
                true => "提前下单开（买入没上链就跟）",
                false => "提前看开（只记录）",
            };
            parts.push(format!("{what}{}", crate::ahead::lacks_nodes(c)?));
        }
        if risk.small_fill_accumulate {
            parts.push("小额合并开".into());
        }
        if risk.requote_on_zero_fill {
            if live {
                parts.push("零成交安全重报开（实盘仅只读影子）".into());
            } else {
                parts.push("零成交安全重报开（模拟重报）".into());
            }
        }
        if !risk.allow_pre_round {
            parts.push("盘前开仓关闭".into());
        } else if risk.pre_round_secs > 0
            || risk.pre_round_max_order > ZERO
            || !risk.pre_round_allow_add
        {
            parts.push("盘前开仓限流".into());
        }
        parts.join(" · ")
    };
    let streak = {
        let mut parts = vec![];
        if risk.max_loss_streak > 0 {
            parts.push(format!("全局连亏 {} 期暂停", risk.max_loss_streak));
        }
        if risk.wallet_loss_streak > 0 {
            let mins = if risk.wallet_cooldown_mins > 0 {
                risk.wallet_cooldown_mins
            } else {
                30
            };
            parts.push(format!(
                "单钱包连亏 {} 期冷却 {mins} 分钟",
                risk.wallet_loss_streak
            ));
        }
        if parts.is_empty() {
            "未开启".into()
        } else {
            parts.join("；")
        }
    };
    let mode = if live { "实盘" } else { "模拟" };
    Ok(format!(
        "跟单设置（{mode}）\n\
跟单模式：{copy_mode_line}\n\
下单方式：{sizing}\n\
触发模式：{trigger}\n\
执行保护：{exec_opts}\n\
资金风控：每期累计最多 {} U · 同时最多 {} 个市场 · 当日亏损上限 {} U{}\n\
买价与连亏：固定追价 +{} · 最高买价 {} · 连亏保护：{streak}\n\n\
快捷修改（私信机器人发送，核对后点确认保存）：\n\
• 点下方“跟单开关”或发 /switches — 一键切换漏单补齐、补齐按当前价、确认后自动补单、跟被动挂单、多地址独立跟单\n\
• /mode independent — 切为多地址独立跟单（single 单地址 / quorum 2 多钱包同向确认）\n\
• /ratio 10% 50 — 按目标买入金额 10% 跟单，单笔上限 50 U（也支持 shares / balance）\n\
• /ratio 5% 50 net — 按目标实时净持仓 5% 跟单，单笔上限 50 U\n\
• /wratios — 查看全部跟单及自定义比例钱包；/wratio 地址或名称 10% 设独立比例；/wratio 地址或名称 default 恢复全局\n\
• /tracking [钱包] — 查看净持仓比例跟踪与偏离；/gaps 查看待补漏单\n\
• /catchup on 30 — 开启净持仓漏单补齐（30 秒内，仅下次合格买入触发；/catchup off 关闭）\n\
• /catchup_price on|off — 补齐是否按当前波次追价上限（不被旧碎片历史限价卡死）\n\
• /autosync on|off — 前笔买单确认完成后是否自动补齐在途期间差额\n\
• /maker on|off — 是否跟随目标被动挂单（maker）买入\n\
• /ioc on|off — 实盘买单是否用 IOC：能成交多少算多少，其余取消（默认关，整单成交或整单取消）\n\
• /final on|off — 自己订单的结果和执行钱包核对是否按链上最终确认算：通常早 1 个区块（默认关，按固定的确认区块数）\n\
• /ahead on|off — 提前看：记下跟单对象的成交能比上链早多久看到，只记录不下单（默认关，要先配置 AHEAD_WSS）\n\
• /aheadbuy on|off — 提前下单：对方的买入还没上链就跟（默认关，只对按净持仓比例跟的账号，要先配置 AHEAD_WSS）\n\
• /fixed 20 — 切回每单固定 20 U（也可 /fixed 20 50 同时设单笔上限）\n\
• /cap 10% — 单笔不超过可用余额 10%（/cap off 关闭）\n\
• /tickfix on — 开启单笔精确 1-wei 跳档还原（默认关闭，仅还原可证明的取整截断）\n\
• /shrink on 40% — 盘口不足时自动缩单（最低 10%–100%，/shrink off 关闭）\n\
• /wait 250 — 盘口超限价时短等 250ms 按推送触发（/wait off 关闭）\n\
• /requote on — 零成交作废重报（实盘仅只读影子实验，不自动重发订单；/requote off 关闭）\n\
• /add 2 — 允许同地址同方向连续加仓最多 2 次（/add off 禁止加仓；按净持仓跟单时可用 /add on 不限次数）\n\
• /chase 0.05 — 固定追价，最多比对方均价贵 0.05（不超过最高买价）\n\
• /chasepct 20% — 低价档相对追价上限 +20%（/chasepct off 关闭）\n\
• /instant on — 开启即时跟单（/instant off 恢复 {eff_window_s} 秒满 {} U 门槛）\n\
• 直接点下方“即时跟单”按钮可一键核对切换",
        short(risk.max_market),
        risk.max_markets,
        short(risk.loss),
        TotalLoss::load(c, &risk)?.map_or(String::new(), |t| format!(" · {}", t.line(&risk))),
        crate::check::price(risk.fixed_chase(cfg)),
        crate::check::price(eff_max_price),
        short(eff_trigger),
    ))
}

/// Interactive status panel for the 5 core copy-execution switches (`/switches` or `跟单开关`).
pub(super) fn switches_page(c: &Connection, cfg: &Config, private: bool) -> Result<String> {
    let live = db::flag(c, "live")?;
    let risk = Risk::load(c, cfg)?;
    let mode = if live { "实盘" } else { "模拟" };
    let cu_state = if risk.catchup_enabled {
        let cap = if risk.catchup_max_order > ZERO {
            format!("，单次上限 {} U", short(risk.catchup_max_order))
        } else {
            String::new()
        };
        format!(
            "🟢 已开启（有效期 {} 秒{cap}）",
            crate::net_pos::effective_catchup_age_ms(&risk) / 1000
        )
    } else {
        "⚪ 已关闭（默认）".to_owned()
    };
    let cu_price_state = if risk.catchup_use_current_limit {
        "🟢 已开启（按当前波次追价上限）"
    } else {
        "⚪ 已关闭（默认，严格按旧碎片历史限价）"
    };
    let autosync_state = if risk.auto_sync_in_flight {
        "🟢 已开启（默认）"
    } else {
        "⚪ 已关闭"
    };
    let maker_state = if risk.follow_maker_buys {
        "🟢 已开启（主动买 + 被动挂单均跟）"
    } else {
        "⚪ 已关闭（默认，仅跟主动买入）"
    };
    let ioc_state = if risk.ioc_buys {
        "🟢 已开启（IOC：能成交多少算多少）"
    } else {
        "⚪ 已关闭（默认，FOK：整单成交或整单取消）"
    };
    let final_state = if risk.final_sooner {
        format!(
            "🟢 已开启（按链上最终确认，至少低于最新区块 {} 个）",
            risk::FINAL_DEPTH
        )
    } else {
        format!("⚪ 已关闭（默认，固定等 {} 个确认区块）", cfg.blocks)
    };
    let listens = !crate::ahead::nodes(c)?.is_empty();
    let ahead_state = if !listens && (risk.ahead_buys || risk.ahead_watch) {
        "🟡 开着，但没配置 AHEAD_WSS（提前看专用的节点），没有在记录"
    } else if risk.ahead_buys {
        "🟢 已开启（记录照常；下不下单看第 9 项）"
    } else if risk.ahead_watch {
        "🟢 已开启（只记录，不下单）"
    } else if !listens {
        "⚪ 已关闭（默认；打开前要先配置 AHEAD_WSS）"
    } else {
        "⚪ 已关闭（默认）"
    };
    let aheadbuy_state = if !listens && risk.ahead_buys {
        "🟡 开着，但没配置 AHEAD_WSS，不会提前下单"
    } else if risk.ahead_buys {
        "🟢 已开启（对方的买入没上链就下单）"
    } else {
        "⚪ 已关闭（默认，等成交上链再下单）"
    };
    let indep_state = match risk.copy_mode {
        risk::CopyMode::Independent => "🟢 已开启（多地址独立分仓，互不占位）".to_owned(),
        risk::CopyMode::SingleLeader => "⚪ 已关闭（当前：单地址先到先跟）".to_owned(),
        risk::CopyMode::Quorum => format!(
            "⚪ 已关闭（当前：多钱包同向确认，需 {} 个同向）",
            risk.effective_confirmations(cfg)
        ),
    };
    let footer = if private {
        "点下方对应按钮即可一键核对切换（60 秒内确认后立即生效），点“返回主菜单”切回主键盘。"
    } else {
        "修改开关请在和机器人的私信中操作（私信点“跟单开关”或发 /switches 会弹出快捷切换按钮）。"
    };
    Ok(format!(
        "跟单开关面板（{mode}）\n\n\
1. 漏单补齐（/catchup）：{cu_state}\n\
   目标下一次合格买入时，合并补齐前面有效期内漏掉的差额\n\n\
2. 补齐按当前价（/catchup_price）：{cu_price_state}\n\
   开启后大户拉盘涨价不再被旧碎片历史限价卡死（仍严格受最高买价、追价上限与不拉高均价约束）\n\n\
3. 确认后自动补单（/autosync）：{autosync_state}\n\
   前笔买单确认完成后，自动补上在途几秒里目标继续加仓、本来就会跟的部分，无需等下一波新买单\n\n\
4. 跟被动挂单（/maker）：{maker_state}\n\
   开启后目标挂出的限价单被别人砸成交（maker）也会触发跟单买入\n\n\
5. 多地址独立跟单（/mode）：{indep_state}\n\
   开启后同一场内多个跟单钱包各自独立开仓、加仓与跟卖，不再互相抢占名额\n\n\
6. 买单部分成交（/ioc）：{ioc_state}\n\
   只影响实盘买单。开启后盘口被别人抢先吃掉一部分时，买到剩下的那部分，不再整单作废；没有按钮，发 /ioc on 或 /ioc off 切换\n\n\
7. 确认加快（/final）：{final_state}\n\
   只影响实盘。开启后自己订单的结果和执行钱包的核对按节点报告的“已最终确认”区块算，通常早 1 个区块，下一笔买单能早一点发出；没有按钮，发 /final on 或 /final off 切换\n\n\
8. 提前看（/ahead）：{ahead_state}\n\
   它自己只记录，不下单。开启后记下跟单对象的成交有多少能在上链前从节点提前看到、早多久；发 /ahead 看记录，没有按钮，发 /ahead on 或 /ahead off 切换（/ahead off 会连第 9 项一起关掉）\n\n\
9. 提前下单（/aheadbuy）：{aheadbuy_state}\n\
   开启后节点提前推送了跟单对象的买入，就不等它上链直接下单，能早零点几秒；那笔交易可能不上链。只对按净持仓比例跟、开着即时跟单的账号生效；没有按钮，发 /aheadbuy on 或 /aheadbuy off 切换\n\n\
{footer}"
    ))
}

/// Read-only `/wratios` list showing global default ratio and every followed / custom-rule wallet.
pub(super) fn wallet_ratios_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    time: i64,
) -> Result<String> {
    let risk = Risk::load(c, cfg)?;
    let rules = risk::wallet_rules(c)?;
    let g = crate::monitor::Graph::load(c, w)?;
    let followed = follow::copied(c, cfg, w)?;
    let muted = follow::muted(c)?;
    let global_info = risk.effective_ratio_info(None);
    let mut addrs: BTreeSet<String> = followed.iter().cloned().collect();
    for a in rules.keys() {
        addrs.insert(a.clone());
    }
    let mut rows: Vec<(bool, bool, String)> = addrs
        .into_iter()
        .filter(|a| !muted.contains(a))
        .map(|a| {
            let has_indep = rules.get(&a).and_then(|r| r.ratio).is_some();
            let is_fol = followed.contains(&a);
            (has_indep, is_fol, a)
        })
        .collect();
    rows.sort_by(|x, y| y.0.cmp(&x.0).then(y.1.cmp(&x.1)).then(x.2.cmp(&y.2)));
    let indep_cnt = rows.iter().filter(|r| r.0).count();
    let mut out = format!(
        "【单钱包跟单比例列表】\n\
         全局默认：{}\n\
         全局硬上限：单笔 {} U · 单场 {} U · 日风险 {} U\n\
         展示 {} 个钱包（其中独立比例 {} 个，跟单中 {} 个）\n",
        global_info.with_basis_cn(),
        short(risk.max_order),
        short(risk.max_market),
        short(risk.loss),
        rows.len(),
        indep_cnt,
        followed.len(),
    );
    if rows.is_empty() {
        out.push_str("\n当前暂无跟单中或配置了独立规则的钱包。");
    } else {
        out.push('\n');
        let pf = crate::orders::Portfolio::load(c, cfg, time)?;
        for (_, is_fol, a) in &rows {
            let rule = rules.get(a);
            let info = risk.effective_ratio_info(rule);
            let name = g
                .accounts
                .get(a)
                .map(|x| x.name.as_str())
                .or_else(|| g.poly_labels.get(a).map(String::as_str))
                .filter(|s| !s.is_empty());
            // What it is changed with, too.
            let cs = crate::poly::typed(a, |x| g.accounts.contains_key(x) || rules.contains_key(x));
            let who = match name {
                Some(n) => format!("{n} ({cs})"),
                None => cs,
            };
            let role = if *is_fol { "跟单中" } else { "仅观察" };
            let open_cost = pf
                .positions
                .values()
                .filter(|p| p.leader == *a && p.qty >= crate::protocol::MIN_SHARES)
                .try_fold(ZERO, |acc, p| acc.plus(p.basis))?;
            let cost_part = if open_cost > ZERO {
                format!(" · 持仓成本 {} U", short(open_cost))
            } else {
                String::new()
            };
            let extra_rule = rule
                .map(|r| {
                    let mut copy = r.clone();
                    copy.ratio = None;
                    copy.describe()
                })
                .filter(|s| !s.is_empty())
                .map(|s| format!(" · 其余独立规则：{s}"))
                .unwrap_or_default();
            out.push_str(&format!(
                "• {who}\n  └ {role} · 生效：{}{cost_part}{extra_rule}\n",
                info.with_basis_cn(),
            ));
        }
    }
    out.push_str(
        "\n用法：\n\
         • /wratio 地址或名称 — 查看该钱包详细比例与生效上限\n\
         • /wratio 地址或名称 10% — 私信设置独立跟单比例\n\
         • /wratio 地址或名称 default — 私信恢复全局默认比例（保留其余独立风控）",
    );
    Ok(out)
}

/// Read-only `/wratio <target>` single-wallet ratio & effective parameter view.
pub(super) fn wallet_ratio_detail_page(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    query: &str,
    time: i64,
) -> Result<String> {
    let meant = match resolve_wallet_for_ratio(c, w, query)? {
        Ok(found) => found,
        Err(msg) => return Ok(msg),
    };
    let twin = meant.twin_line();
    let Meant {
        wallet: addr,
        name,
        typed,
        ..
    } = meant;
    let risk = Risk::load(c, cfg)?;
    let rules = risk::wallet_rules(c)?;
    let rule = rules.get(&addr);
    let info = risk.effective_ratio_info(rule);
    let global_info = risk.effective_ratio_info(None);
    let followed = follow::copied(c, cfg, w)?.contains(&addr);
    let cs = crate::poly::shown(&addr);
    let who = if name.is_empty() {
        cs
    } else {
        format!("{name} ({cs})")
    };
    let eff_max_order = rule
        .and_then(|r| r.max_order)
        .map_or(risk.max_order, |v| v.min(risk.max_order));
    let eff_max_market = rule
        .and_then(|r| r.max_market)
        .map_or(risk.max_market, |v| v.min(risk.max_market));
    let eff_max_price = risk.effective_max_price_for(cfg, rule);
    let eff_bal_pct = risk.effective_max_balance_pct_for(rule);
    let pv = risk::preview_wallet_ratio_change(
        c,
        cfg,
        &addr,
        rule.and_then(|r| r.ratio),
        "next_trade",
        time,
    )?;
    let mut out = format!(
        "【单钱包跟单比例详情】\n\
         钱包：{who}\n\
         状态：{}\n\
         当前生效：{}\n\
         全局默认：{}\n\
         生效上限：单笔 {} U · 单场 {} U · 最高买价 {}",
        if followed { "跟单中" } else { "仅观察" },
        info.with_basis_cn(),
        global_info.display_cn(),
        short(eff_max_order),
        short(eff_max_market),
        crate::units::price(eff_max_price),
    );
    if eff_bal_pct > ZERO {
        out.push_str(&format!(" · 余额占比 ≤ {}", risk::format_pct(eff_bal_pct)));
    }
    if let Some(oc) = rule.and_then(|r| r.max_open_cost) {
        out.push_str(&format!(" · 最大持仓成本 {} U", short(oc)));
    }
    if let Some(r) = rule {
        let desc = r.describe();
        if !desc.is_empty() {
            out.push_str(&format!("\n独立风控：{desc}"));
        }
    }
    if let Some(arr) = pv["positions"].as_array()
        && !arr.is_empty()
    {
        out.push_str(&format!(
            "\n当前活跃仓位：{} 条 · 目标净持仓 {} 份 · 我方当前 {} 份 · 理想目标 {} 份",
            arr.len(),
            pv["total_target_qty"].as_str().unwrap_or("0"),
            pv["total_our_qty"].as_str().unwrap_or("0"),
            pv["total_new_desired_qty"].as_str().unwrap_or("0"),
        ));
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        out.push_str(&format!(
            "\n在途订单：待确认 {} 笔 · 状态未知 {} 笔",
            pv["pending_orders_count"].as_u64().unwrap_or(0),
            pv["unknown_orders_count"].as_u64().unwrap_or(0),
        ));
    }
    out.push_str(&twin);
    out.push_str(&format!(
        "\n\n快捷修改（私信发送，确认后生效）：\n\
         • /wratio {typed} 10% — 设为独立比例 10%\n\
         • /wratio {typed} default — 恢复全局默认比例（保留其余独立风控）"
    ));
    Ok(out)
}

/// The prompt for addresses. Telegram opens its reply box on it, so the addresses can
/// simply be sent. Leaving the list asks which accounts, so it shows them.
pub(super) fn prompt(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    mode: Mode,
    time: i64,
) -> Result<String> {
    let mut s = format!("{}。\n一行一个 0x 地址", mode.prompt());
    if !mode.removes() {
        s.push_str("，地址后面可以空一格写备注");
    }
    s.push_str(&format!(
        "，一次最多 {} 个。\n发送后先核对，再点“{}”才保存。",
        mode.most(),
        mode.confirm_button()
    ));
    match mode {
        Mode::Follow => s.push_str(
            "\n想单独设某个账号的跟单比例，在它那一行最后写上，如：0x地址 备注 5%。不写就按全局比例。",
        ),
        Mode::Watch => s.push_str("\n只观察的账号不跟单，只提醒资金往来和余额。"),
        Mode::Unfollow => {
            s.push_str("\n要全部取消，点“清空跟单”或发 /clear。");
            let followed = follow::lines(c, cfg, w)?;
            s.push_str(&format!("\n现在跟单 {} 个账号：", followed.len()));
            for line in followed {
                s.push('\n');
                s.push_str(&line);
            }
        }
        Mode::Fund => {
            s.push_str(
                "\n资金钱包是给目标的新号打钱或转 Gas 的钱包。它转出 BNB（Gas）或 USDT 给新地址，机器人会提醒并继续盯收款地址：收款地址转出的 USDT 到了谁手里、对方是不是 Predict 账号，都会提醒。它转给已知账号也会提醒。\n",
            );
            s.push_str(&crate::monitor::funders_text(c, w)?);
        }
        Mode::Unfund => {
            s.push('\n');
            s.push_str(&crate::monitor::funders_text(c, w)?);
        }
        Mode::Poly | Mode::PolyWatch => {
            s.push_str(&match mode {
                Mode::Poly => format!(
                    "\n账号在 Polymarket 的 {}下注后，满足跟单条件就在 Predict 同一场买同方向。",
                    crate::poly::rounds(cfg)
                ),
                _ => "\n只观察的账号不跟单，只提醒首笔下注和余额。".to_owned(),
            });
            s.push_str("\n要填账号的交易地址，就是 polymarket.com/profile/ 后面那个 0x 地址，不是登录用的钱包地址。也可以直接发主页链接。\n");
            s.push_str(&crate::poly::text(c, cfg, time)?);
        }
        Mode::Unpoly => {
            s.push('\n');
            s.push_str(&crate::poly::text(c, cfg, time)?);
        }
    }
    Ok(s)
}
/// Status lines shared by every reply that reports the state.
pub(super) fn report(c: &Connection, head: &str) -> Result<String> {
    let summary =
        db::get::<String>(c, "portfolio_summary")?.unwrap_or_else(|| "暂无策略持仓".into());
    let feed = db::get::<String>(c, "feed")?.unwrap_or_else(|| "offline".to_owned());
    let height = db::get::<Value>(c, "head")?
        .and_then(|v| v["height"].as_u64())
        .map_or_else(|| "未知".to_owned(), |n| n.to_string());
    let yes = |flag: bool| if flag { "是" } else { "否" };
    // Sources that are down, each with its reason when one was recorded.
    let mut down = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,8) FROM kv WHERE key>'health:' AND key<'health;' AND value='false' ORDER BY key",
    )?;
    for name in q.query_map([], |r| r.get::<_, String>(0))? {
        let name = name?;
        down.push(match db::get::<String>(c, &format!("why:{name}"))? {
            Some(why) => format!("{name}（{why}）"),
            None => name,
        });
    }
    let mut sources = if down.is_empty() {
        String::new()
    } else {
        format!("\n异常数据源：{}", down.join("；"))
    };
    // Outages too short to be alerted, today.
    let today = beijing_day(now());
    let mut brief = vec![];
    let mut q = c.prepare_cached(
        "SELECT substr(key,7),value FROM kv WHERE key>'brief:' AND key<'brief;' ORDER BY key",
    )?;
    for row in q.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))? {
        let (name, value) = row?;
        let v: Value = serde_json::from_str(&value)?;
        if v["day"].as_i64() == Some(today)
            && let Some(n) = v["count"].as_u64()
        {
            brief.push(format!("{name} {n} 次"));
        }
    }
    if !brief.is_empty() {
        sources += &format!("\n今日短暂中断（已自动恢复）：{}", brief.join("；"));
    }
    // A pause names its reason, so that nobody has to look for it among the alerts.
    let paused = if db::flag(c, "pause")? {
        format!("是（{}）", crate::check::pause_reason(c, now())?)
    } else {
        "否".to_owned()
    };
    Ok(format!(
        "{head}\n数据源 {feed}，已确认区块 {height}{sources}\n暂停开仓：{paused}，紧急停止：{}\n{summary}{}",
        yes(db::flag(c, "emergency")?),
        TotalLoss::below(c)
    ))
}

impl Bot {
    /// A page on one snapshot of the ledger. It never fails the command: an error, or
    /// a bug that panics, becomes the reply. A command that failed would be fetched
    /// again, and fail again, after every restart.
    pub(super) fn page(&self, db: &mut Connection, page: Page) -> String {
        let Some(pages) = &self.pages else {
            return format!("{}只能在常驻进程里使用", page.title());
        };
        crate::check::snapshot(db, |c| pages(c, page))
            .unwrap_or_else(|e| format!("{}没有完成：{e:#}", page.title()))
    }
    /// Single-wallet performance & activity detail for `/wallet <query>`, built on one snapshot.
    pub(super) fn wallet_detail(&self, db: &mut Connection, query: &str) -> String {
        let Some(settings) = &self.settings else {
            return "单钱包详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::wallet_page(c, cfg, w, query, now()))
            .unwrap_or_else(|e| format!("单钱包详情没有完成：{e:#}"))
    }
    /// Dated review for `/review <day>`, built on one snapshot.
    pub(super) fn review_day(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "按日期复盘只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::page_for(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("复盘没有完成：{e:#}"))
    }
    /// Missed-copy diagnostic for `/missed <day|wallet>`, built on one snapshot.
    pub(super) fn missed_detail(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "未跟排查只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::missed_page(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("未跟排查没有完成：{e:#}"))
    }
    /// 份额核对 for `/shares [day]`, built on one snapshot.
    pub(super) fn shares_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "份额核对只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::shares_page(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("份额核对没有完成：{e:#}"))
    }
    /// 谁跟得快 for `/race [time]`, built on one snapshot.
    pub(super) fn race_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "谁跟得快只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::race::page(c, cfg, w, arg, now()))
            .unwrap_or_else(|e| format!("谁跟得快没有完成：{e:#}"))
    }
    /// 提前看 for `/ahead [day]`, built on one snapshot.
    pub(super) fn ahead_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "提前看只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            let on = Risk::watches_ahead(c)?;
            let copied = crate::follow::copied(c, cfg, w)?;
            crate::ahead::page(c, on, &copied, arg, now())
        })
        .unwrap_or_else(|e| format!("提前看没有完成：{e:#}"))
    }
    /// Current copy-sizing and trigger settings for `/settings`, built on one snapshot.
    pub(super) fn settings_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "跟单设置只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| settings_page(c, cfg))
            .unwrap_or_else(|e| format!("跟单设置没有完成：{e:#}"))
    }
    /// Interactive 4-switch status panel for `/switches` or `跟单开关`, built on one snapshot.
    pub(super) fn switches_view(&self, db: &mut Connection, private: bool) -> String {
        let Some(settings) = &self.settings else {
            return "跟单开关只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| switches_page(c, cfg, private))
            .unwrap_or_else(|e| format!("跟单开关没有完成：{e:#}"))
    }
    /// All followed / custom-ratio wallets list for `/wratios`, built on one snapshot.
    pub(super) fn wratios_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "单钱包比例列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| wallet_ratios_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("单钱包比例列表查询没有完成：{e:#}"))
    }
    /// Single-wallet ratio detail (or usage help when empty) for `/wratio [target]`.
    pub(super) fn wratio_query_view(&self, db: &mut Connection, arg: &str) -> String {
        let q = arg.trim();
        if q.is_empty() {
            return "单钱包跟单比例用法：\n\
                • /wratios — 查看全部跟单及独立比例钱包\n\
                • /wratio 地址或名称 — 查看单个钱包生效比例与风控上限\n\
                • /wratio 地址或名称 10% — 私信设置独立跟单比例\n\
                • /wratio 地址或名称 default — 私信恢复全局默认比例（保留其余风控）"
                .to_owned();
        }
        let Some(settings) = &self.settings else {
            return "单钱包比例详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| wallet_ratio_detail_page(c, cfg, w, q, now()))
            .unwrap_or_else(|e| format!("单钱包比例查询没有完成：{e:#}"))
    }
    /// Active TargetNetPosition tracking summary for `/tracking [wallet]`.
    pub(super) fn tracking_view(&self, db: &mut Connection, filter: &str) -> String {
        let Some(settings) = &self.settings else {
            return "净持仓跟踪只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            crate::net_pos::format_tracking_page(c, cfg, filter, now())
        })
        .unwrap_or_else(|e| format!("净持仓跟踪查询没有完成：{e:#}"))
    }
    /// Pending missed-fill catch-up queue for `/gaps [页码]`.
    pub(super) fn gaps_view(&self, db: &mut Connection, arg: &str) -> String {
        let Some(settings) = &self.settings else {
            return "漏单待补队列只能在常驻进程里使用".to_owned();
        };
        let (cfg, _) = settings.as_ref();
        crate::check::snapshot(db, |c| {
            crate::net_pos::format_gaps_page_paged(c, cfg, arg, now())
        })
        .unwrap_or_else(|e| format!("漏单待补队列查询没有完成：{e:#}"))
    }
    pub(super) fn monitor_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "监控统计只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::monitor_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("监控统计没有完成：{e:#}"))
    }
    pub(super) fn active_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "活跃钱包列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::active_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("活跃钱包列表没有完成：{e:#}"))
    }
    pub(super) fn sleeping_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "休眠钱包列表只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::tier::sleeping_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("休眠钱包列表没有完成：{e:#}"))
    }
    pub(super) fn balance_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "资金余额只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::balance_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("资金余额没有完成：{e:#}"))
    }
    pub(super) fn positions_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "当前持仓只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::positions_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("当前持仓没有完成：{e:#}"))
    }
    pub(super) fn pnl_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "收益概览只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::review::pnl_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("收益概览没有完成：{e:#}"))
    }
    pub(super) fn risk_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "风控详情只能在常驻进程里使用".to_owned();
        };
        let (cfg, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::risk_page(c, cfg, w, now()))
            .unwrap_or_else(|e| format!("风控详情没有完成：{e:#}"))
    }
    pub(super) fn latency_view(&self, db: &mut Connection) -> String {
        let Some(settings) = &self.settings else {
            return "延迟诊断只能在常驻进程里使用".to_owned();
        };
        let (_, w) = settings.as_ref();
        crate::check::snapshot(db, |c| crate::check::latency_page(c, w, now()))
            .unwrap_or_else(|e| format!("延迟诊断没有完成：{e:#}"))
    }
}
