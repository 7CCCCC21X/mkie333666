//! Changes asked for in a text message: each is worked out against the ledger, told with
//! what it comes to, and saved only once its button confirms it.
use super::*;

/// Validates and formats a proposed Telegram risk update. Returns `(reply, Some((base, new)))`
/// when ready for user confirmation, or `(reply, None)` when refused or informational only.
pub(super) fn preview_risk_change(
    c: &Connection,
    cfg: &Config,
    title: &str,
    new: Risk,
    extra: Option<String>,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    if !risk::editable(c)? {
        return Ok((
            "机器人还在用旧版本，改了也不会生效。请先重启换上新版本（实盘：sudo bash live.sh start），再在这里修改"
                .into(),
            None,
        ));
    }
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    let mut next = new;
    if live {
        next.capital = current.capital;
    }
    let problems = next.problems_for(live);
    if !problems.is_empty() {
        return Ok((format!("不能保存：{}", problems.join("；")), None));
    }
    if current.same_for(&next, cfg, live) {
        return Ok(("当前已经是这个设置，没有改动。".into(), None));
    }
    let changes = current.changes_with(&next, cfg, live);
    let mut reply = format!("{title}前的核对：\n{}", changes.join("\n"));
    if let Some(note) = extra
        && !note.is_empty()
    {
        reply.push('\n');
        reply.push_str(&note);
    }
    for note in risk::chase_notes(c, cfg, &current, &next)? {
        reply.push('\n');
        reply.push_str(&note);
    }
    let rules = risk::wallet_rules(c)?;
    let impacts = current.wallet_rule_impacts(&next, &rules);
    if !impacts.is_empty() {
        reply.push_str("\n⚠️ 影响单钱包独立规则：\n");
        for (wallet, desc) in &impacts {
            let short_w = wallet.get(..10).unwrap_or(wallet.as_str());
            reply.push_str("• ");
            reply.push_str(short_w);
            reply.push_str("…：");
            reply.push_str(desc);
            reply.push('\n');
        }
        reply.pop();
    }
    if live && (current.raises_with(&next, cfg, live) || !impacts.is_empty()) {
        reply.push_str("\n⚠️ 实盘提醒：本次修改会提高下单敞口、改变按份额/金额口径或影响单钱包规则，请仔细核对。");
    }
    reply.push_str(&format!(
        "\n60 秒内点“{RISK_CONFIRM_BUTTON} #{code}”保存，点“{CANCEL_BUTTON}”放弃。"
    ));
    Ok((reply, Some((current, next))))
}

pub(super) fn preview_ratio(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    let current = Risk::load(c, cfg)?;
    if parts.is_empty() {
        let now_mode = if current.ratio > ZERO {
            format!(
                "当前：{} × {}，单笔上限 {} U",
                current.sizing_mode.cn(),
                risk::format_pct(current.ratio),
                short(current.max_order)
            )
        } else {
            format!(
                "当前：每单固定 {} U（单笔上限 {} U）",
                short(current.fixed.min(current.max_order)),
                short(current.max_order)
            )
        };
        return Ok((
            format!(
                "设置跟单比例\n{now_mode}\n\n用法：\n\
• /ratio 5% 50 net — 按目标实时净持仓 5% 同步跟单，单笔上限 50 U（支持连续加仓与等比例跟卖；开启时目标已有旧仓默认等待新轮）\n\
• /ratio 10% 50 — 按目标买入额 10% 跟单，单笔上限 50 U\n\
• /ratio 10% 50 shares — 按目标成交份额 10% 计算盘口预算（我方盘口更便宜时少花 U；注：实盘 FOK 按预算成交，撮合瞬间价格改善时成交份额可能略高于该比例）\n\
• /ratio 5% 50 balance — 按自身可用余额 5% 跟单\n\
• /ratio 10% — 按 10% 跟单，保持当前模式与单笔上限 {} U\n\
• /fixed 20 — 切回每单固定 20 U",
                short(current.max_order)
            ),
            None,
        ));
    }
    if parts.len() > 3 {
        return Ok((
            "参数太多。用法：/ratio 5% 50 net（或 cash|shares|balance）".into(),
            None,
        ));
    }
    let first = parts[0].to_ascii_lowercase();
    if matches!(first.as_str(), "0" | "0%" | "0％" | "off" | "关" | "关闭") {
        let mut next = current.clone();
        next.ratio = ZERO;
        if next.sizing_mode == risk::SizingMode::TargetNetPosition {
            next.sizing_mode = risk::SizingMode::TargetCash;
        }
        if let Some(cap_str) = parts.get(1) {
            let Some(cap) = parse_usdt(cap_str) else {
                return Ok((
                    format!("单笔上限格式不对：{cap_str}，请填正数（如 50）"),
                    None,
                ));
            };
            next.max_order = cap;
        }
        return preview_risk_change(
            c,
            cfg,
            "关闭按比例跟单",
            next,
            Some(format!(
                "将恢复每单固定 {} U（如需改固定金额可发 /fixed 金额）",
                short(current.fixed)
            )),
            code,
        );
    }
    let ratio = match parse_ratio(parts[0]) {
        Ok(r) if r > ZERO => r,
        Ok(_) => {
            return Ok((
                "比例必须大于 0（若想关闭按比例并恢复固定金额，请发 /ratio off 或 /fixed 金额）"
                    .into(),
                None,
            ));
        }
        Err(msg) => return Ok((msg, None)),
    };
    let mut next = current.clone();
    next.ratio = ratio;
    for extra_arg in &parts[1..] {
        if let Some(m) = risk::SizingMode::parse(extra_arg) {
            next.sizing_mode = m;
        } else if let Some(cap) = parse_usdt(extra_arg) {
            next.max_order = cap;
        } else {
            return Ok((
                format!(
                    "无法识别参数：{extra_arg}。单笔上限请填正数（如 50），模式可填 net / cash / shares / balance"
                ),
                None,
            ));
        }
    }
    let extra = match next.sizing_mode {
        risk::SizingMode::TargetCash => {
            let sample = |u: u128| -> String {
                let target = Amount(u * ONE.0);
                let mine = next.budget(target).unwrap_or(ZERO);
                format!("目标 {u} U → 我跟 {} U", short(mine))
            };
            format!(
                "按目标金额 × {}、单笔上限 {} U 示例：{}；{}；{}",
                risk::format_pct(next.ratio),
                short(next.max_order),
                sample(100),
                sample(500),
                sample(2000),
            )
        }
        risk::SizingMode::TargetShares => format!(
            "按目标份额 × {}、单笔上限 {} U：按当前盘口报价将下单预算控制在对方份额的 {} 以内（我方盘口更便宜时少花 U；注：实盘 FOK 按预算成交，若撮合瞬间出现更优价格改善，实际成交份额可能略高于该比例）",
            risk::format_pct(next.ratio),
            short(next.max_order),
            risk::format_pct(next.ratio),
        ),
        risk::SizingMode::Balance => format!(
            "按可用余额 × {}、单笔上限 {} U：每单按自身可用余额比例计算，与对方单笔体量解耦",
            risk::format_pct(next.ratio),
            short(next.max_order),
        ),
        risk::SizingMode::TargetNetPosition => format!(
            "按目标实时净持仓 × {}、单笔上限 {} U：仅跟踪目标主动买入后的净持仓差额，支持连续加仓与等比例跟卖；开启时目标已有旧仓默认等待其清仓后从新轮开始（注：实盘 FOK 若撮合价格改善，实际成交份额可能略高于该比例，后续不会自动卖出多余份额）{}",
            risk::format_pct(next.ratio),
            short(next.max_order),
            if next.net_continuous_add {
                ""
            } else {
                "\n提示：连续加仓现在是关着的，只跟目标的首次买入。发 /add on 可以打开。"
            },
        ),
    };
    preview_risk_change(c, cfg, "修改跟单比例", next, Some(extra), code)
}

/// The account a `/wratio` command means.
pub(super) struct Meant {
    /// Its address, or its id when it is on Polymarket.
    pub(super) wallet: String,
    pub(super) name: String,
    /// What to send to mean it again.
    pub(super) typed: String,
    /// What to send for the account on Polymarket that has the address of this wallet.
    pub(super) twin: Option<String>,
}
impl Meant {
    /// Added to a reply about a wallet that a person may have meant as the other one.
    pub(super) fn twin_line(&self) -> String {
        match &self.twin {
            Some(id) => {
                format!(
                    "\n注意：Poly 名单里也有这个地址，这里是 Predict 上的账号。Poly 账号请用 {id}"
                )
            }
            None => String::new(),
        }
    }
}

/// Strictly resolves a wallet query for `/wratio` commands.
/// Accepts a full 20-byte `0x...` address (any casing, or Predict/BscScan URL), or a unique
/// username / address prefix. Refuses ambiguous or duplicate usernames listing every candidate's
/// full EIP-55 address (Scenario 112).
pub(super) fn resolve_wallet_for_ratio(
    c: &Connection,
    w: &Watchlist,
    query: &str,
) -> Result<std::result::Result<Meant, String>> {
    let q = query.trim();
    if q.is_empty() {
        return Ok(Err("请提供钱包地址或唯一用户名。".into()));
    }
    let g = crate::monitor::Graph::load(c, w)?;
    let rules = risk::wallet_rules(c)?;
    // An account on Polymarket goes by its own id. Its plain address finds it as well,
    // unless a wallet here has the same one.
    let called = crate::poly::called(c)?;
    let taken = |a: &str| g.accounts.contains_key(a) || rules.contains_key(a);
    let meant = |wallet: String, name: String| Meant {
        typed: crate::poly::typed(&wallet, taken),
        twin: called
            .contains_key(&wallet)
            .then(|| crate::poly::typed(&crate::poly::id(&wallet), taken)),
        wallet,
        name,
    };
    let poly = |a: &str| {
        let name = called.get(a)?;
        Some(meant(crate::poly::id(a), crate::poly::label(a, name)))
    };
    if let Some(a) = crate::poly::linked(q) {
        return Ok(poly(&a).ok_or_else(|| {
            format!("未在 Poly 名单中找到 {a}。\n请先使用 /poly 或 /polywatch 添加后再设置比例。")
        }));
    }
    if let Some(addr) = crate::units::extract_wallet_address(q) {
        if let Some(acc) = g.accounts.get(&addr) {
            return Ok(Ok(meant(addr, acc.name.clone())));
        }
        if rules.contains_key(&addr) {
            return Ok(Ok(meant(addr, String::new())));
        }
        if let Some(found) = poly(&addr) {
            return Ok(Ok(found));
        }
        let cs = crate::units::checksum_address(&addr).unwrap_or_else(|_| addr.clone());
        return Ok(Err(format!(
            "未在观察名单中找到地址 {cs}。\n请先使用 /follow 或 /watch 添加该地址后再设置比例。"
        )));
    }
    let q_low = q.to_ascii_lowercase();
    // Each with the names it is found by. One on Polymarket is told apart from a wallet here
    // by what messages call it, which can be sent as well.
    let all: Vec<(String, String, Vec<String>)> = g
        .accounts
        .iter()
        .map(|(a, acc)| {
            (
                a.clone(),
                acc.name.clone(),
                vec![acc.name.to_ascii_lowercase()],
            )
        })
        .chain(called.iter().map(|(a, name)| {
            let label = crate::poly::label(a, name);
            let names = match name.as_str() {
                "" => vec![],
                name => vec![name.to_ascii_lowercase(), label.to_ascii_lowercase()],
            };
            (crate::poly::id(a), label, names)
        }))
        .collect();
    let mut exact: Vec<(String, String)> = all
        .iter()
        .filter(|(.., names)| names.contains(&q_low))
        .map(|(a, name, _)| (a.clone(), name.clone()))
        .collect();
    exact.sort_by(|x, y| x.0.cmp(&y.0));
    if exact.len() == 1 {
        let (a, name) = exact.remove(0);
        return Ok(Ok(meant(a, name)));
    }
    if exact.len() > 1 {
        let mut msg = format!(
            "存在 {} 个同名账号「{q}」，为防改错钱包已拒绝操作，请直接使用完整 0x 地址：\n",
            exact.len()
        );
        for (a, name) in exact.iter().take(10) {
            let cs = crate::poly::typed(a, taken);
            msg.push_str(&format!("• {name}：{cs}\n"));
        }
        return Ok(Err(msg.trim_end().to_owned()));
    }
    let mut partial: Vec<(String, String)> = all
        .into_iter()
        .filter(|(a, _, names)| {
            let a = crate::poly::address_of(a).unwrap_or(a);
            (q_low.starts_with("0x") && q_low.len() >= 6 && a.starts_with(&q_low))
                || names.iter().any(|name| name.contains(&q_low))
        })
        .map(|(a, name, _)| (a, name))
        .collect();
    partial.sort_by(|x, y| x.0.cmp(&y.0));
    match partial.len() {
        0 => Ok(Err(format!(
            "未找到匹配的观察钱包：{q}。\n请检查用户名或直接输入完整 0x 地址。"
        ))),
        1 => {
            let (a, name) = partial.remove(0);
            Ok(Ok(meant(a, name)))
        }
        n => {
            let mut msg =
                format!("「{q}」匹配到 {n} 个钱包，为防改错对象已拒绝操作，请改用完整 0x 地址：\n");
            for (a, name) in partial.iter().take(10) {
                let cs = crate::poly::typed(a, taken);
                let label = if name.is_empty() {
                    cs.clone()
                } else {
                    format!("{name}：{cs}")
                };
                msg.push_str(&format!("• {label}\n"));
            }
            Ok(Err(msg.trim_end().to_owned()))
        }
    }
}

/// Parses and previews `/wratio <target> <5%|default> [reevaluate]` for private-chat confirmation.
pub(super) fn preview_wallet_ratio(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    arg: &str,
    code: i64,
    time: i64,
) -> Result<(String, Option<Value>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.len() < 2 || parts.len() > 3 {
        return Ok((
            "用法：\n\
             • /wratio 地址或名称 — 查看该钱包当前比例\n\
             • /wratio 地址或名称 10% — 设置独立比例 10%\n\
             • /wratio 地址或名称 default — 恢复全局默认比例（仅清除比例，保留其余风控）\n\
             • /wratios — 查看全部跟单及自定义比例钱包"
                .into(),
            None,
        ));
    }
    let meant = match resolve_wallet_for_ratio(c, w, parts[0])? {
        Ok(found) => found,
        Err(msg) => return Ok((msg, None)),
    };
    let twin = meant.twin_line();
    let (addr, typed) = (meant.wallet, meant.typed);
    let val_low = parts[1].trim().to_ascii_lowercase();
    let is_reset = matches!(
        val_low.as_str(),
        "default"
            | "global"
            | "inherit"
            | "reset"
            | "clear"
            | "全局"
            | "默认"
            | "恢复全局"
            | "继承全局"
    );
    let next_ratio = if is_reset {
        None
    } else {
        match parse_ratio(parts[1]) {
            Ok(r) if r == ZERO => {
                return Ok((
                    "单钱包跟单比例不能为 0（不会自动切回固定金额）。\n如需恢复全局默认比例，请发送：/wratio <地址> default；如需停止跟随请使用 /unfollow。"
                        .into(),
                    None,
                ));
            }
            Ok(r) => Some(r),
            Err(msg) => {
                return Ok((
                    format!("{msg}\n示例：/wratio {typed} 10% 或 /wratio {typed} default"),
                    None,
                ));
            }
        }
    };
    let eff_mode = match parts.get(2).map(|s| s.trim().to_ascii_lowercase()) {
        None => "next_trade",
        Some(m) if matches!(m.as_str(), "next" | "next_trade" | "下一笔") => "next_trade",
        Some(m)
            if matches!(
                m.as_str(),
                "now" | "reevaluate" | "reevaluate_now" | "重评" | "立即重评"
            ) =>
        {
            "reevaluate_now"
        }
        Some(other) => {
            return Ok((
                format!(
                    "无法识别生效时机参数：{other}。可省略（默认下一笔合格交易），或填 reevaluate（仅重新评估快照，不自动买卖）。"
                ),
                None,
            ));
        }
    };
    let pv = match risk::preview_wallet_ratio_change(c, cfg, &addr, next_ratio, eff_mode, time) {
        Ok(v) => v,
        Err(e) => match e.downcast_ref::<Refused>() {
            Some(why) => return Ok((format!("不能修改：{}", why.0), None)),
            None => return Err(e),
        },
    };
    if pv["unchanged"].as_bool() == Some(true) && eff_mode != "reevaluate_now" {
        return Ok((
            format!(
                "没有改动：{} 当前已是 {}。",
                pv["name"].as_str().unwrap_or(&addr),
                pv["old_ratio_cn"].as_str().unwrap_or("—")
            ),
            None,
        ));
    }
    let mut text = format!(
        "请核对单钱包跟单比例修改：\n\
         钱包：{}（{}）\n\
         跟单比例：{} → {}\n\
         计算口径：{}\n\
         生效时机：{}",
        pv["name"].as_str().unwrap_or(&addr),
        pv["eip55"].as_str().unwrap_or(&addr),
        pv["old_ratio_cn"].as_str().unwrap_or("—"),
        pv["new_ratio_cn"].as_str().unwrap_or("—"),
        pv["sizing_mode_cn"].as_str().unwrap_or("—"),
        pv["effective_mode_cn"].as_str().unwrap_or("下一笔合格交易"),
    );
    if let Some(arr) = pv["positions"].as_array()
        && !arr.is_empty()
    {
        text.push_str(&format!(
            "\n当前活跃持仓：目标净持仓 {} 份 · 我方当前 {} 份\n\
             理论理想持仓：{} → {} 份（差额 {} 份，估算新增资金 {} U）",
            pv["total_target_qty"].as_str().unwrap_or("0"),
            pv["total_our_qty"].as_str().unwrap_or("0"),
            pv["total_old_desired_qty"].as_str().unwrap_or("0"),
            pv["total_new_desired_qty"].as_str().unwrap_or("0"),
            pv["total_possible_delta_shares"].as_str().unwrap_or("0"),
            pv["est_added_cash"].as_str().unwrap_or("0"),
        ));
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        text.push_str(&format!(
            "\n⚠️ 在途订单：待确认 {} 笔 · 状态未知 {} 笔（不会撤改已有订单）",
            pv["pending_orders_count"].as_u64().unwrap_or(0),
            pv["unknown_orders_count"].as_u64().unwrap_or(0),
        ));
    }
    if let Some(warns) = pv["risk_warnings"].as_array() {
        for w_item in warns {
            if let Some(s) = w_item.as_str() {
                text.push_str(&format!("\n注意：{s}"));
            }
        }
    }
    text.push_str(&twin);
    text.push_str(&format!(
        "\n\n60 秒内点“{WALLET_RATIO_CONFIRM_BUTTON} #{code}”保存（绝不自动买卖已有持仓），点“取消”放弃。"
    ));
    let plan = json!({
        "wallet": addr,
        "next_ratio": next_ratio,
        "effective_mode": eff_mode,
        "revision": pv["revision"].as_str().unwrap_or(""),
    });
    Ok((text, Some(plan)))
}

pub(super) fn preview_fixed(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let parts: Vec<&str> = arg.split_whitespace().collect();
    let current = Risk::load(c, cfg)?;
    if parts.is_empty() {
        return Ok((
            format!(
                "设置每单固定金额\n当前：{}（单笔上限 {} U）\n\n用法：\n\
• /fixed 20 — 切回每单固定 20 U（需不超过单笔上限）\n\
• /fixed 20 50 — 每单固定 20 U，同时设单笔上限为 50 U",
                if current.ratio > ZERO {
                    format!("按比例 × {}", risk::format_pct(current.ratio))
                } else {
                    format!("每单固定 {} U", short(current.fixed.min(current.max_order)))
                },
                short(current.max_order)
            ),
            None,
        ));
    }
    if parts.len() > 2 {
        return Ok((
            "参数太多。用法：/fixed 20（或 /fixed 20 50 同时设置单笔上限）".into(),
            None,
        ));
    }
    let Some(fixed) = parse_usdt(parts[0]) else {
        return Ok((
            format!("金额格式不对：{}，请填正数（如 20）", parts[0]),
            None,
        ));
    };
    let mut next = current.clone();
    next.ratio = ZERO;
    if next.sizing_mode == risk::SizingMode::TargetNetPosition {
        next.sizing_mode = risk::SizingMode::TargetCash;
    }
    next.fixed = fixed;
    if let Some(cap_str) = parts.get(1) {
        let Some(cap) = parse_usdt(cap_str) else {
            return Ok((
                format!("单笔上限格式不对：{cap_str}，请填正数（如 50）"),
                None,
            ));
        };
        next.max_order = cap;
    } else if fixed > next.max_order {
        return Ok((
            format!(
                "不能保存：每单金额 {} U 超过当前单笔上限 {} U。如需一起调高单笔上限，请发送：/fixed {} {}",
                short(fixed),
                short(next.max_order),
                short(fixed),
                short(fixed)
            ),
            None,
        ));
    }
    preview_risk_change(c, cfg, "修改每单固定金额", next, None, code)
}

pub(super) fn preview_instant(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let eff_trigger = current.effective_trigger(cfg);
    let eff_window_s = current.effective_window_ms(cfg) / 1000;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.instant_follow,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/instant on（开启即时跟单）或 /instant off（关闭，恢复 {eff_window_s} 秒满 {} U 门槛），直接发 /instant 可一键切换。",
                    short(eff_trigger)
                ),
                None,
            ));
        }
    };
    if target == current.instant_follow {
        let msg = if current.instant_follow {
            "即时跟单已经是开启状态（跳过金额门槛，仍受同向确认与风控限制）。如需恢复门槛模式，请发 /instant off。"
                .into()
        } else {
            format!(
                "即时跟单已经是关闭状态（当前为 {eff_window_s} 秒内主动买入满 {} U 才跟）。如需开启，请发 /instant on。",
                short(eff_trigger)
            )
        };
        return Ok((msg, None));
    }
    let mut next = current.clone();
    next.instant_follow = target;
    let eff_confirmations = current.effective_confirmations(cfg);
    let conf_clause = if eff_confirmations > 1 {
        format!("{eff_confirmations} 个账号同向确认、")
    } else {
        String::new()
    };
    let extra = if target {
        format!(
            "开启后：目标钱包主动买入不再要求 {eff_window_s} 秒内买满 {} U。\n（{conf_clause}被动挂单过滤、单笔/单场/日亏损上限、最高买价和同场去重等风控仍保持生效）",
            short(eff_trigger)
        )
    } else {
        format!(
            "关闭后：恢复按时间窗口与金额门槛触发（{eff_window_s} 秒内主动买入累计满 {} U 才跟单）。",
            short(eff_trigger)
        )
    };
    let title = if target {
        "开启即时跟单"
    } else {
        "关闭即时跟单"
    };
    preview_risk_change(c, cfg, title, next, Some(extra), code)
}

pub(super) fn preview_mode(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let eff_conf = current.effective_confirmations(cfg);
        let cur = match current.copy_mode {
            risk::CopyMode::Quorum => {
                format!("{}（需 {eff_conf} 个钱包同向）", current.copy_mode.cn())
            }
            _ => current.copy_mode.cn().to_owned(),
        };
        return Ok((
            format!(
                "当前跟单模式：{cur}\n\
可选模式：\n\
• /mode single — 单地址先到先跟（默认：同一市场只跟第一个满足条件的钱包）\n\
• /mode independent — 多地址独立跟单（每个钱包独立建仓、跟卖、反手与计盈亏，共用总余额与全局总上限，反向持仓仅提醒不干预）\n\
• /mode quorum 2 — 多钱包同向确认（至少 2–{} 个不同钱包买同一方向才开仓）",
                risk::MOST_CONFIRMATIONS
            ),
            None,
        ));
    }
    if parts.len() > 2 {
        return Ok((
            "参数太多。用法：/mode single | /mode independent | /mode quorum [2-10]".into(),
            None,
        ));
    }
    let mode = if parts[0].eq_ignore_ascii_case("toggle_independent") {
        if current.copy_mode == risk::CopyMode::Independent {
            risk::CopyMode::SingleLeader
        } else {
            risk::CopyMode::Independent
        }
    } else {
        let Some(mode) = risk::CopyMode::parse(parts[0]) else {
            return Ok((
                format!(
                    "未识别的模式：{}。可选：single（单地址）、independent（多地址独立）、quorum（多钱包同向确认）。",
                    parts[0]
                ),
                None,
            ));
        };
        mode
    };
    let mut next = current.clone();
    next.copy_mode = mode;
    let extra = match mode {
        risk::CopyMode::SingleLeader => {
            if parts.len() > 1 {
                return Ok(("single 模式不接受额外参数，请发 /mode single".into(), None));
            }
            next.confirmations = Some(1);
            "切换后：同一市场只跟随第一个满足条件的钱包，其他钱包的同场信号将被跳过（已有未平独立仓位仍可正常跟卖与结算）。".to_owned()
        }
        risk::CopyMode::Independent => {
            if parts.len() > 1 {
                return Ok((
                    "independent 模式不接受额外参数，请发 /mode independent".into(),
                    None,
                ));
            }
            next.confirmations = None;
            "切换后：每个跟单钱包拥有独立策略仓位、独立跟卖/反手、独立盈亏统计与单钱包风控；同时仍共用钱包可用余额、全局单场累计上限、全局同时持仓市场数和全局日亏损上限。\n同场出现相反方向持仓时将发送“反向持仓提醒”（仅提醒，不干预各钱包执行）。".to_owned()
        }
        risk::CopyMode::Quorum => {
            let n = if let Some(raw) = parts.get(1) {
                match raw.parse::<usize>() {
                    Ok(v) if (2..=risk::MOST_CONFIRMATIONS).contains(&v) => v,
                    _ => {
                        return Ok((
                            format!(
                                "同向确认数量必须是 2 到 {} 之间的整数（例如 /mode quorum 2）",
                                risk::MOST_CONFIRMATIONS
                            ),
                            None,
                        ));
                    }
                }
            } else {
                cfg.confirmations.max(2)
            };
            next.confirmations = Some(n);
            format!(
                "切换后：同一市场需要至少 {n} 个不同跟单钱包在同一方向买入才开仓；两钱包方向相反时不自动开仓。"
            )
        }
    };
    preview_risk_change(c, cfg, "切换跟单模式", next, Some(extra), code)
}

pub(super) fn preview_cap(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.max_balance_pct > ZERO {
            format!(
                "当前：单笔不超过可用余额 {}",
                risk::format_pct(current.max_balance_pct)
            )
        } else {
            "当前：关闭（仅按单笔上限约束）".into()
        };
        return Ok((
            format!("{cur}\n用法：/cap 10%（单笔最多用余额 10%）或 /cap off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "0%" | "off" | "关" | "关闭") {
        next.max_balance_pct = ZERO;
    } else {
        match parse_ratio(trimmed) {
            Ok(r) if r > ZERO => next.max_balance_pct = r,
            Ok(_) => next.max_balance_pct = ZERO,
            Err(msg) => return Ok((msg, None)),
        }
    }
    preview_risk_change(c, cfg, "修改单笔余额占比上限", next, None, code)
}

pub(super) fn preview_chase(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    if arg.trim().is_empty() {
        let chase = crate::check::price(current.fixed_chase(cfg));
        let mut reply = format!("当前：最多比对方均价贵 {chase}");
        if current.max_chase_pct > ZERO {
            reply.push_str(&format!(
                "，并且不超过均价的 +{}（相对追价上限，/chasepct）",
                risk::format_pct(current.max_chase_pct)
            ));
        }
        reply.push_str(&format!(
            "；最高买价 {}\n{}\n用法：/chase 0.05（填价格，不是百分比；0 就是不比对方贵）",
            crate::check::price(current.effective_max_price(cfg)),
            current.chase_examples(cfg)?
        ));
        return Ok((reply, None));
    }
    let mut next = current.clone();
    match parse_chase(arg) {
        Ok(chase) => next.chase = Some(chase),
        Err(msg) => return Ok((msg, None)),
    }
    preview_risk_change(c, cfg, "修改固定追价", next, None, code)
}

pub(super) fn preview_chase_pct(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.max_chase_pct > ZERO {
            format!(
                "当前：不超过目标均价 +{}",
                risk::format_pct(current.max_chase_pct)
            )
        } else {
            "当前：关闭（仅用固定追价）".into()
        };
        return Ok((
            format!("{cur}\n用法：/chasepct 20%（低价档最多追价 +20%）或 /chasepct off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "0%" | "off" | "关" | "关闭") {
        next.max_chase_pct = ZERO;
    } else {
        match parse_ratio(trimmed) {
            Ok(r) if r > ZERO => next.max_chase_pct = r,
            Ok(_) => next.max_chase_pct = ZERO,
            Err(msg) => return Ok((msg, None)),
        }
    }
    preview_risk_change(c, cfg, "修改相对追价上限", next, None, code)
}

pub(super) fn preview_shrink(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let cur = if current.dynamic_shrink {
            format!(
                "当前：开启（限价内至少凑齐 {} 才缩单一次买入）",
                risk::format_pct(current.effective_min_fill_ratio())
            )
        } else {
            "当前：关闭（必须全额凑齐预算）".into()
        };
        return Ok((
            format!(
                "{cur}\n用法：/shrink on [40%]（开启，最低比例 10%–100%，默认 95%）或 /shrink off（关闭）"
            ),
            None,
        ));
    }
    let mut next = current.clone();
    match parts[0].to_ascii_lowercase().as_str() {
        "off" | "0" | "false" | "关" | "关闭" => {
            next.dynamic_shrink = false;
            next.min_fill_ratio = ZERO;
        }
        "on" | "1" | "true" | "开" | "开启" => {
            next.dynamic_shrink = true;
            if let Some(r_str) = parts.get(1) {
                match parse_ratio(r_str) {
                    Ok(r) if r == ZERO => {
                        return Ok(("最低凑齐比例必须在 10%–100% 之间，不能填 0%".into(), None));
                    }
                    Ok(r) => next.min_fill_ratio = r,
                    Err(msg) => return Ok((msg, None)),
                }
            }
        }
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/shrink on 40% 或 /shrink off"),
                None,
            ));
        }
    }
    preview_risk_change(c, cfg, "修改动态缩单", next, None, code)
}

pub(super) fn preview_wait(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.limit_wait_ms > 0 {
            format!("当前：开启（最长等 {} 毫秒）", current.limit_wait_ms)
        } else {
            "当前：关闭（立即判定）".into()
        };
        return Ok((
            format!("{cur}\n用法：/wait 250（建议 100–500 ms，最大 2000）或 /wait off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "off" | "关" | "关闭") {
        next.limit_wait_ms = 0;
    } else {
        let digits = lower.trim_end_matches("ms").trim();
        let Ok(ms) = digits.parse::<u32>() else {
            return Ok((
                format!("时长格式不对：{trimmed}，请填毫秒数（如 250）或 off"),
                None,
            ));
        };
        next.limit_wait_ms = ms;
    }
    preview_risk_change(c, cfg, "修改限价回落短等", next, None, code)
}

pub(super) fn preview_add(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = match current.add_limit(None) {
            risk::AddLimit::Disabled => "当前：禁止同向加仓（仅开一次，防止重复建仓）".to_owned(),
            risk::AddLimit::Max(n) => {
                format!("当前：允许同一钱包同方向连续加仓最多 {n} 次")
            }
            risk::AddLimit::Unlimited => {
                "当前：同向加仓不限次数（按目标净持仓连续加仓，仍受单笔/单场/余额/日亏上限约束）"
                    .to_owned()
            }
        };
        return Ok((
            format!(
                "{cur}{}\n用法：/add 2（允许连续加仓 1–{} 次，仍受单场/余额/日亏上限约束）、/add off（禁止加仓）或 /add on（不限次数，只有按净持仓跟单时能用）",
                current.unlimited_note(&risk::wallet_rules(c)?),
                risk::MOST_ADDS
            ),
            None,
        ));
    }
    // Following by net position has a switch of its own for adding, and takes 0 for no limit.
    // Both are set, so that the command does what it says however a wallet is followed.
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    if matches!(lower.as_str(), "0" | "off" | "关" | "关闭" | "禁止") {
        next.max_adds = 0;
        next.net_continuous_add = false;
    } else if matches!(lower.as_str(), "on" | "开" | "开启" | "不限" | "不限次数") {
        next.max_adds = 0;
        next.net_continuous_add = true;
        if next.add_limit(None) != risk::AddLimit::Unlimited {
            return Ok((
                format!(
                    "只有按净持仓跟单时才能不限次数。现在请填次数，例如 /add 2（1–{} 次）。",
                    risk::MOST_ADDS
                ),
                None,
            ));
        }
    } else {
        let digits = lower.trim_end_matches('次').trim();
        let Ok(n) = digits.parse::<u32>() else {
            return Ok((
                format!(
                    "次数格式不对：{trimmed}，请填 0–{} 的整数、on 或 off",
                    risk::MOST_ADDS
                ),
                None,
            ));
        };
        // "0次" and "00" are no adds, as "0" is. With the switch left on, a count of 0 would
        // mean no limit at all to a wallet that is followed by net position.
        next.max_adds = n;
        next.net_continuous_add = n > 0;
    }
    preview_risk_change(c, cfg, "修改同向加仓上限", next, None, code)
}

pub(super) fn preview_requote(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let live = db::flag(c, "live")?;
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.requote_on_zero_fill {
            if live {
                "当前：开启（实盘模式仅执行只读影子重报实验，记录若重报是否可成交，绝不自动提交实盘订单或占用资金）".into()
            } else {
                format!(
                    "当前：开启（模拟模式确认 FOK 零成交作废后按盘口安全重报最多 1 次；当前短等 {} ms）",
                    current.limit_wait_ms
                )
            }
        } else {
            "当前：关闭（订单零成交作废后不再自动补单）".into()
        };
        return Ok((
            format!("{cur}\n用法：/requote on（开启）或 /requote off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "on" | "1" | "true" | "开" | "开启" => next.requote_on_zero_fill = true,
        "off" | "0" | "false" | "关" | "关闭" => next.requote_on_zero_fill = false,
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/requote on 或 /requote off"),
                None,
            ));
        }
    }
    let note = if next.requote_on_zero_fill && live {
        Some(
            "说明：实盘模式下仅作为只读影子实验运行，绝不会自动发送真实重报订单或预占资金"
                .to_owned(),
        )
    } else if next.requote_on_zero_fill && next.limit_wait_ms == 0 {
        Some(
            "提示：当前限价短等已关闭，请同时发送 /wait 500 开启短等窗口，模拟重报才会生效"
                .to_owned(),
        )
    } else {
        None
    };
    preview_risk_change(c, cfg, "修改零成交作废安全重报", next, note, code)
}

pub(super) fn preview_tickfix(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let trimmed = arg.trim();
    if trimmed.is_empty() {
        let cur = if current.exact_tick_recovery {
            "当前：开启（仅对单笔成交且可证明由 1-wei 整数截断导致的均价还原到精确档位；多笔混合成交与真实档间均价绝不上调）"
        } else {
            "当前：关闭（严格使用原始截断均价；若因 1-wei 精度卡在相邻档位，会在决策诊断中标出 PRICE_PRECISION_BOUNDARY）"
        };
        return Ok((
            format!("{cur}\n用法：/tickfix on（开启）或 /tickfix off（关闭）"),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = trimmed.to_ascii_lowercase();
    match lower.as_str() {
        "on" | "1" | "true" | "开" | "开启" => next.exact_tick_recovery = true,
        "off" | "0" | "false" | "关" | "关闭" => next.exact_tick_recovery = false,
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/tickfix on 或 /tickfix off"),
                None,
            ));
        }
    }
    let note = next.exact_tick_recovery.then(|| {
        "说明：仅当目标单笔成交满足 cash == floor(qty * tick_price)（误差 ≤ 1 wei）时才还原，绝不放宽真实限价或对多笔混合成交向上取整".to_owned()
    });
    preview_risk_change(c, cfg, "修改单笔精确跳档还原", next, note, code)
}

pub(super) fn preview_catchup(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let parts: Vec<&str> = arg.split_whitespace().collect();
    if parts.is_empty() {
        let cur = if current.catchup_enabled {
            format!(
                "当前：开启（有效期 {} 秒，单次补齐上限 {}）",
                crate::net_pos::effective_catchup_age_ms(&current) / 1000,
                if current.catchup_max_order > ZERO {
                    format!("{} U", short(current.catchup_max_order))
                } else {
                    "沿用单笔上限".to_owned()
                }
            )
        } else {
            "当前：关闭（漏买仅记录待补队列，不在下次买入时追加补齐）".to_owned()
        };
        return Ok((
            format!(
                "{cur}\n用法：\n\
• /catchup on — 开启漏单补齐（默认 30 秒，仅在下次合格买入信号时触发，绝不因盘口漂移或重启自动追买）\n\
• /catchup on 45 20 — 开启并设有效期 45 秒、单次补齐上限 20 U\n\
• /catchup off — 关闭漏单补齐"
            ),
            None,
        ));
    }
    if parts.len() > 3 {
        return Ok((
            "参数太多。用法：/catchup on|off [秒数] [上限U]".into(),
            None,
        ));
    }
    let mut next = current.clone();
    let lower = parts[0].to_ascii_lowercase();
    match lower.as_str() {
        "toggle" => {
            next.catchup_enabled = !current.catchup_enabled;
            if next.catchup_enabled && next.catchup_max_age_ms == 0 {
                next.catchup_max_age_ms = crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS;
            }
        }
        "on" | "1" | "true" | "开" | "开启" => {
            next.catchup_enabled = true;
            if let Some(sec_raw) = parts.get(1) {
                let digits = sec_raw
                    .to_ascii_lowercase()
                    .trim_end_matches('s')
                    .trim_end_matches('秒')
                    .to_owned();
                let Ok(secs) = digits.parse::<u32>() else {
                    return Ok((
                        format!("有效期格式不对：{sec_raw}，请填 1–300 之间的秒数"),
                        None,
                    ));
                };
                if !(1..=300).contains(&secs) {
                    return Ok(("补齐有效期须在 1 至 300 秒之间".into(), None));
                }
                next.catchup_max_age_ms = secs.saturating_mul(1000);
            } else if next.catchup_max_age_ms == 0 {
                next.catchup_max_age_ms = crate::net_pos::DEFAULT_CATCHUP_MAX_AGE_MS;
            }
            if let Some(cap_raw) = parts.get(2) {
                let cap_lc = cap_raw.to_ascii_lowercase();
                if matches!(cap_lc.as_str(), "0" | "off" | "none") {
                    next.catchup_max_order = ZERO;
                } else {
                    let Some(cap) = parse_usdt(cap_raw) else {
                        return Ok((
                            format!("补齐上限格式不对：{cap_raw}，请填正数（如 20）或 0"),
                            None,
                        ));
                    };
                    next.catchup_max_order = cap;
                }
            }
        }
        "off" | "0" | "false" | "关" | "关闭" => {
            next.catchup_enabled = false;
        }
        other => {
            return Ok((
                format!("无法识别：{other}\n用法：/catchup on [秒数] [上限U] 或 /catchup off"),
                None,
            ));
        }
    }
    let note = if next.catchup_enabled {
        let price_hint = if next.catchup_use_current_limit {
            "当前已开「补齐按当前价」，将按当前波次追价上限补齐"
        } else {
            "当前按旧碎片历史限价补齐；若大户拉盘涨价被卡，可再开启「补齐按当前价」（/catchup_price on）"
        };
        Some(format!(
            "说明：补齐仅在目标产生下一次合格买入信号时触发，严格受有效期、最高买价、追价上限与单笔/单场/余额/日亏上限约束（{price_hint}）；目标减仓时按比例缩减待补额度，目标清仓或市场结算时自动清空"
        ))
    } else {
        None
    };
    preview_risk_change(c, cfg, "修改净持仓漏单补齐", next, note, code)
}

pub(super) fn preview_catchup_price(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.catchup_use_current_limit,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/catchup_price on（按当前波次追价上限补齐）或 /catchup_price off（严格按旧碎片历史限价），直接发 /catchup_price 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.catchup_use_current_limit {
        let msg = if current.catchup_use_current_limit {
            "「补齐按当前价」已经是开启状态。如需恢复按旧碎片历史限价，请发 /catchup_price off。"
        } else {
            "「补齐按当前价」已经是关闭状态（严格按旧碎片历史限价）。如需开启，请发 /catchup_price on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.catchup_use_current_limit = target;
    let note = if target {
        let extra = if !next.catchup_enabled && !next.auto_sync_in_flight {
            "\n提示：当前「漏单补齐」和「确认后自动补单」均已关闭，开启其中至少一项后该选项才会生效。"
        } else {
            ""
        };
        format!(
            "开启后：漏单补齐与确认后自动补单不再被旧碎片历史限价卡死，改为按当前波次追价上限补齐（仍严格受最高买价、固定/相对追价上限、不拉高均价、单笔/单场/余额/日亏上限约束，绝不无限追价）。{extra}"
        )
    } else {
        "关闭后：恢复默认严格模式，仅当盘口卖价 ≤ 旧碎片记录的历史限价时才补齐。".to_owned()
    };
    let title = if target {
        "开启补齐按当前价"
    } else {
        "关闭补齐按当前价"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}

pub(super) fn preview_autosync(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.auto_sync_in_flight,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/autosync on（前笔确认后自动补齐在途漏单）或 /autosync off（关闭），直接发 /autosync 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.auto_sync_in_flight {
        let msg = if current.auto_sync_in_flight {
            "「确认后自动补单」已经是开启状态。如需关闭，请发 /autosync off。"
        } else {
            "「确认后自动补单」已经是关闭状态。如需开启，请发 /autosync on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.auto_sync_in_flight = target;
    let note = if target {
        "开启后：在「按目标实时净持仓」模式下，当你的前笔买单确认完成后，若确认在途期间目标继续加仓被拦住，机器人会自动补齐该部分差额（15 秒内有效，单笔一次性补齐不循环，且若目标已卖出则自动取消）。只补本来就会跟的买入：跟单门槛、同向确认、被动买入和追价，补之前按当时的设置再核对一遍。".to_owned()
    } else {
        "关闭后：前笔买单确认完成后不再自动补齐在途期间漏掉的买单差额（若开启了「漏单补齐」，仍可在目标下次新买入时合并补齐）。".to_owned()
    };
    let title = if target {
        "开启确认后自动补单"
    } else {
        "关闭确认后自动补单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}

pub(super) fn preview_maker(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.follow_maker_buys,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/maker on（跟被动挂单买入）或 /maker off（仅跟主动买入），直接发 /maker 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.follow_maker_buys {
        let msg = if current.follow_maker_buys {
            "「跟被动挂单」已经是开启状态（主动买与被动挂单成交均跟）。如需关闭，请发 /maker off。"
        } else {
            "「跟被动挂单」已经是关闭状态（仅跟目标主动买入）。如需开启，请发 /maker on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.follow_maker_buys = target;
    let note = if target {
        "开启后：目标钱包挂出的限价买单被别人吃掉（被动挂单 / maker 成交）也会触发跟单买入（仍严格受最高买价、追价上限、目标双边持仓拦截、净持仓比例与单笔/单场/余额/日亏上限约束）。注意：目标低价挂单被砸穿时盘口可能正反向急跌，建议开启后观察复盘表现。".to_owned()
    } else {
        "关闭后：恢复默认模式，仅跟随目标钱包主动吃单买入（taker），被动挂单成交自动跳过。"
            .to_owned()
    };
    let title = if target {
        "开启跟被动挂单"
    } else {
        "关闭跟被动挂单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// `/ioc [on|off]`: the order type of a live buy, with what changes written out before the
/// button saves it.
pub(super) fn preview_ioc(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.ioc_buys,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/ioc on（实盘买单能成交多少算多少）或 /ioc off（整单成交或整单取消），直接发 /ioc 可一键切换。"
                ),
                None,
            ));
        }
    };
    if target == current.ioc_buys {
        let msg = if current.ioc_buys {
            "实盘买单已经是 IOC（能成交多少算多少，剩下的取消）。要改回整单成交或整单取消，请发 /ioc off。"
        } else {
            "实盘买单已经是 FOK（不能全部成交就整单取消，默认）。要改成能成交多少算多少，请发 /ioc on。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ioc_buys = target;
    let note = if target {
        "开启后：实盘买单发出去时，限价以内的卖盘已经被别人吃掉一部分，就买到剩下的那部分，其余取消；现在是整单作废、一份也买不到。\n\
不变的：每一份的成交价仍不超过这一单签名的限价，花的钱不超过这一单的金额；卖单仍是整单成交或整单取消。\n\
要知道的：会出现比计划小的仓位，小到卖不掉的会一直持有到结算。没买到的部分不会自己补上，只有在“按目标实时净持仓比例”模式下开着漏单补齐（/catchup）时，才在有效期内按原限价随对方下一笔买入补。买到一部分后，同一场之后的买入算同向加仓，受加仓设置限制。部分成交是正常结果，不再因此暂停开仓。只影响之后新下的买单，模拟盘不受影响。"
            .to_owned()
    } else {
        "关闭后：实盘买单恢复默认的 FOK，不能全部成交就整单取消；已经发出的订单不受影响。部分成交重新按异常处理，会暂停开仓等人核对。"
            .to_owned()
    };
    let title = if target {
        "实盘买单改用 IOC（可部分成交）"
    } else {
        "实盘买单改回 FOK（整单成交或取消）"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// `/final [on|off]`: whether a block that the chain has made final counts sooner for the
/// bot's own orders and wallet, with what changes written out before the button saves it.
pub(super) fn preview_final(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim().to_ascii_lowercase().as_str() {
        "" => !current.final_sooner,
        "on" | "1" | "true" | "open" | "开" | "开启" => true,
        "off" | "0" | "false" | "close" | "关" | "关闭" => false,
        other => {
            return Ok((
                format!(
                    "无法识别：{other}\n用法：/final on（自己订单和钱包核对按链上最终确认算）或 /final off（按固定的确认区块数），直接发 /final 可一键切换。"
                ),
                None,
            ));
        }
    };
    let (blocks, least) = (cfg.blocks, risk::FINAL_DEPTH);
    if target == current.final_sooner {
        let msg = if current.final_sooner {
            "自己订单和执行钱包的核对已经按链上最终确认算。要改回固定的确认区块数，请发 /final off。"
        } else {
            "自己订单和执行钱包的核对已经按固定的确认区块数算（默认）。要改成按链上最终确认算，请发 /final on。"
        };
        return Ok((msg.into(), None));
    }
    if target && blocks <= least {
        let msg = format!(
            "现在的确认区块数已经是 {blocks} 个，按链上最终确认也不会更早（最少也要低于最新区块 {least} 个），不用打开。"
        );
        return Ok((msg, None));
    }
    let mut next = current.clone();
    next.final_sooner = target;
    let note = if target {
        format!(
            "开启后：自己订单的结果和执行钱包的核对，改按节点报告的“已最终确认”区块算，并且至少低于最新区块 {least} 个；现在是固定等 {blocks} 个区块。通常早 1 个区块知道上一笔买单的结果，下一笔买单也就能早这么多发出。\n\
不变的：跟单对象的成交记录、余额与资金监控、启动前检查仍按固定的 {blocks} 个确认区块。节点不报告最终确认、报告的区块不够新，或者节点正在限流时，照旧按 {blocks} 个区块算。\n\
要知道的：只在订单刚发出、或成交后等钱包核对的时候，每次核对多问节点 1 次，平时不多问，节点限流期间也不问。最坏的情况是节点把还没有最终确认的区块报成已最终确认，这时相当于只等 {least} 个区块，也就是实盘本来允许的最低确认数。模拟盘不受影响。"
        )
    } else {
        format!(
            "关闭后：自己订单的结果和执行钱包的核对恢复按固定的 {blocks} 个确认区块算，不再多问节点；已经确认的结果不受影响。"
        )
    };
    let title = if target {
        "开启确认加快（按链上最终确认）"
    } else {
        "关闭确认加快（按固定确认区块数）"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// `/ahead on|off`: whether the settlements that nodes push ahead of the chain are
/// recorded, with what that costs written out before the button saves it.
pub(super) fn preview_ahead(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let Some(target) = on_or_off(arg) else {
        let usage = "用法：/ahead on 打开记录，/ahead off 关掉，/ahead 看今天的记录。";
        return Ok((usage.into(), None));
    };
    let nodes = crate::ahead::nodes(c)?;
    if target && nodes.is_empty() {
        return Ok((
            no_ahead_nodes(current.ahead_watch || current.ahead_buys),
            None,
        ));
    }
    // The buying needs the watch: turning the watch off turns both off.
    let on = current.ahead_watch || current.ahead_buys;
    if target == on && (target || !current.ahead_watch) {
        let msg = if target {
            "提前看已经开着。发 /ahead 看记录，/ahead off 关掉。"
        } else {
            "提前看已经关着（默认）。发 /ahead on 打开。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ahead_watch = target;
    if !target {
        next.ahead_buys = false;
    }
    let days = crate::ahead::KEPT_DAYS;
    let note = if target {
        format!(
            "开启后：机器人连到专门为它配置的节点（AHEAD_WSS：{}），请节点把它收到的待打包交易推过来，从里面认出平台的结算交易，记下跟单对象的每笔成交提前多久能看到、那时的盘口和机器人收到成交时差多少。发 /ahead 看结果。\n\
不变的：只记录，不下单，不改变任何一笔跟单；跟单的判断、下单和风控和现在完全一样。记录用自己的连接，它出错只影响记录本身；BSC_WSS 里的节点不会被用来做这件事。\n\
要知道的：{} 不是每个节点都推送，/ahead 里能看到每个节点的情况。记录保留 {days} 天。",
            nodes.join("、"),
            crate::ahead::COSTS
        )
    } else {
        format!(
            "关闭后：断开记录用的连接，不再接收待打包交易。已有的记录保留到满 {days} 天，发 /ahead 仍然能看。{}",
            match current.ahead_buys {
                true => format!("\n{}", ahead_orders_left(c)?),
                false => String::new(),
            }
        )
    };
    let title = match (target, current.ahead_buys) {
        (true, _) => "开启提前看（只记录，不下单）",
        (false, true) => "关闭提前看和提前下单",
        (false, false) => "关闭提前看",
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// Why neither the watch nor the buying on it can be turned on. `on`: one is already.
pub(super) fn no_ahead_nodes(on: bool) -> String {
    match on {
        true => format!("开关已经开着，但{}。", crate::ahead::UNSET),
        false => format!(
            "不能打开：{}，之后再来打开。\n{}",
            crate::ahead::UNSET,
            crate::ahead::COSTS
        ),
    }
}
/// What becomes of the orders that were made ahead of the chain and have no result when
/// that is turned off.
pub(super) fn ahead_orders_left(c: &Connection) -> Result<String> {
    if !db::flag(c, "live")? {
        return Ok("已经下的模拟单照常出结果。".to_owned());
    }
    let now = match crate::ahead::open_orders(c)? {
        (0, 0) => "现在没有这样的单。".to_owned(),
        (unsent, sent) => {
            format!("现在还没发出的 {unsent} 笔，已经发出、在等结果的 {sent} 笔。")
        }
    };
    Ok(format!(
        "已经判断好、还没发给平台的提前单会作废，不花钱；已经发给平台的收不回来，照常等结果、记账。{now}"
    ))
}
/// `/aheadbuy on|off`: whether a buy of a followed account that a node pushes ahead of the
/// chain is bought with at once, with what that risks written out before the button saves it.
pub(super) fn preview_aheadbuy(
    c: &Connection,
    cfg: &Config,
    arg: &str,
    code: i64,
) -> Result<(String, Option<(Risk, Risk)>)> {
    let current = Risk::load(c, cfg)?;
    let target = match arg.trim() {
        "" => !current.ahead_buys,
        arg => match on_or_off(arg) {
            Some(target) => target,
            None => {
                let usage = "用法：/aheadbuy on 打开提前下单，/aheadbuy off 关掉；下了几笔、没下的原因发 /ahead 看。";
                return Ok((usage.into(), None));
            }
        },
    };
    let nodes = crate::ahead::nodes(c)?;
    if target && nodes.is_empty() {
        return Ok((no_ahead_nodes(current.ahead_buys), None));
    }
    if target == current.ahead_buys {
        let msg = if target {
            "提前下单已经开着。发 /ahead 看下了几笔，/aheadbuy off 关掉。"
        } else {
            "提前下单已经关着（默认）。发 /aheadbuy on 打开。"
        };
        return Ok((msg.into(), None));
    }
    let mut next = current.clone();
    next.ahead_buys = target;
    let note = if target {
        // The buying needs the watch, and the record is where its results are read.
        next.ahead_watch = true;
        let rules = risk::wallet_rules(c)?;
        let by_share = crate::net_pos::is_net_position_mode(&current, None).is_some()
            || rules
                .values()
                .any(|rule| crate::net_pos::is_net_position_mode(&current, Some(rule)).is_some());
        let mut lacks = vec![];
        if !current.instant_follow {
            lacks.push("即时跟单没开（发 /instant on）");
        }
        if current.effective_confirmations(cfg) > 1 {
            lacks.push("现在要多个账号同向确认才跟");
        }
        if !by_share {
            lacks.push("没有按净持仓比例跟的账号（发 /ratio 5% 这样设置）");
        }
        let now = match lacks.is_empty() {
            true => "现在的设置满足这些条件。".to_owned(),
            false => format!(
                "现在的设置下它不会下单：{}。可以先打开，条件满足后自动生效。",
                lacks.join("；")
            ),
        };
        let most = crate::ahead::UNSETTLED_MOST;
        format!(
            "开启后：节点提前推送了平台的结算交易、里面有跟单对象的买入时，不等这笔成交上链就按它下单，用的规则和限额与正常跟单完全一样（比例、单笔上限、每场上限、追价、最高买价、临近收盘等）。在我的抓包里，推送比成交日志早约 0.4 秒（中位数），你的服务器上早多少发 /ahead 看。\n\
只在这些条件下才下单：这个账号按净持仓比例跟；开着即时跟单；不需要多个账号同向确认；是平台的老合约市场；当时没有别的订单在等结果。{now}\n\
不变的：卖出仍然等成交上链才跟；等这笔成交真的上链时不会再买一次，只按比例补还差的份额；其他风控都不变。同时会打开“提前看”，用的是专门为它配置的节点（AHEAD_WSS：{}），不用 BSC_WSS 里的。{}\n\
要知道的风险：依据的是还没上链的交易，它可能最后没有上链，那时我们已经买了而对方并没有买，已买的不会自动卖出。跟单对象也可以故意让这类交易失败来诱导跟单。机器人只认平台自己的发送地址并在本地验证交易签名（实盘）；上一笔提前下的单还没见到对方的成交上链时，不再提前下第二笔，所以一次最多错一笔；当天有 {most} 笔这样没上链的就自动关掉这个开关并提醒你。提前下的单占着“在途订单”的位置，它没成交的话，真正上链的那笔只能之后补。这个功能没有在真实平台上试过。",
            nodes.join("、"),
            crate::ahead::COSTS
        )
    } else {
        format!(
            "关闭后：恢复等成交上链再下单。{}“提前看”的记录不受影响，要一起关掉请发 /ahead off。",
            ahead_orders_left(c)?
        )
    };
    let title = if target {
        "开启提前下单（对方的买入没上链就跟）"
    } else {
        "关闭提前下单"
    };
    preview_risk_change(c, cfg, title, next, Some(note), code)
}
/// The reply to addresses sent after /follow, /watch or /unfollow, and what its button saves:
/// nothing when there is nothing to save or when the confirmation text would be truncated.
/// The message has the number `code` and came at `time`. A ratio written after an address
/// to follow, as in `地址 备注 5%`, is saved with the list as that wallet's own.
pub(super) fn checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    mode: Mode,
    text: &str,
    (code, time): (i64, i64),
) -> Result<(String, Option<Value>)> {
    // Only following takes a ratio: an account that is only watched buys nothing.
    let (body, ratios) = if matches!(mode, Mode::Follow | Mode::Poly) {
        match split_ratios_by(addresses(text), address_on(mode.polymarket())) {
            Ok(split) => split,
            Err(why) => return Ok((format!("{why}\n没有保存任何改动。"), None)),
        }
    } else {
        (addresses(text).to_owned(), vec![])
    };
    let (items, bad) = if mode.polymarket() {
        crate::poly::parse(&body, mode == Mode::Poly)
    } else {
        follow::parse(&body, mode == Mode::Follow)
    };
    if items.len() > mode.most() {
        return Ok((
            format!(
                "一次最多 {} 个地址，这次有 {} 个，请分几次发送。没有保存任何改动。",
                mode.most(),
                items.len()
            ),
            None,
        ));
    }
    let p = if mode.funding() {
        crate::monitor::funders_preview(c, cfg, w, &items, mode.removes())?
    } else if mode.polymarket() {
        crate::poly::preview(c, cfg, &items, mode.removes(), time)?
    } else {
        follow::preview(c, cfg, w, &items, mode.removes())?
    };
    let mut reply = format!("{}前的核对：", mode.title());
    for line in &p.lines {
        reply.push('\n');
        reply.push_str(line);
    }
    // The ratios of the addresses that can be saved, each told with what it does.
    let (mut own, mut ratio_revision) = (vec![], String::new());
    let mut problems = p.problems.clone();
    if !ratios.is_empty() {
        let able = match mode.polymarket() {
            true => poly_savable(c, &p.save)?,
            false => follow::savable(c, cfg, w, &items)?,
        };
        for (address, ratio) in &ratios {
            let Some(name) = able.get(address) else {
                continue;
            };
            // An account on Polymarket has its settings under an id of its own.
            let wallet = wallet_id(mode.polymarket(), address);
            match ratio_line(c, cfg, &wallet, *ratio, name, time)? {
                Ok((line, revision)) => {
                    reply.push('\n');
                    reply.push_str(&line);
                    if let Some(revision) = revision {
                        own.push((wallet, *ratio));
                        ratio_revision = revision;
                    }
                }
                Err(why) => problems.push(why),
            }
        }
    }
    if matches!(mode, Mode::Follow | Mode::Poly) {
        let unasked = |item: &&Item| !ratios.iter().any(|(wallet, _)| *wallet == item.address);
        for hint in items.iter().filter(unasked).filter_map(number_note_hint) {
            reply.push('\n');
            reply.push_str(&hint);
        }
    }
    if !bad.is_empty() {
        reply.push_str(&format!("\n不是完整的地址，已跳过：{}", bad.join("、")));
    }
    if !mode.polymarket() && crate::poly::has_link(text) {
        reply.push_str("\nPolymarket 的账号用 /poly 跟单，用 /polywatch 只观察。");
    }
    if !problems.is_empty() {
        reply.push_str(&format!("\n不能保存：{}", problems.join("；")));
        return Ok((reply, None));
    }
    if p.save.is_empty() && own.is_empty() {
        reply.push_str("\n没有需要保存的改动。");
        return Ok((reply, None));
    }
    if mode.funding() {
        reply.push_str(&format!("\n保存后盯 {} 个你添加的资金钱包", p.count));
    } else if mode.polymarket() {
        reply.push_str(&format!(
            "\n保存后跟单 {} 个 Poly 账号。{}",
            p.count,
            crate::poly::terms(
                cfg,
                db::flag(c, "live")?,
                mode == Mode::Poly,
                mode.removes()
            )
        ));
    } else {
        reply.push_str(&format!("\n保存后跟单 {} 个账号", p.count));
    }
    reply.push_str(match mode {
        Mode::Poly | Mode::PolyWatch | Mode::Unpoly => "",
        Mode::Follow if db::flag(c, "live")? => "，满足跟单条件时用执行钱包的真钱下单。",
        Mode::Follow => "。",
        Mode::Watch => "。只观察的账号不跟单，只提醒资金往来和余额。",
        Mode::Unfollow => "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。",
        Mode::Fund => {
            "。从保存起，它给新地址转 Gas 或 USDT 会提醒，并继续盯收款地址；它转给已知账号也会提醒。之前的转账不补查。"
        }
        Mode::Unfund => "。因它而在复核的地址会一并移除。",
    });
    if mode == Mode::Fund {
        // What is found through the wallet is followed without asking where that is switched
        // on. The save is held to the switch as it is told here.
        reply.push_str(if follow::auto(c)? {
            "\n自动跟单开着：这样发现的新号核实后会自动加入跟单，因 Gas 关联的先按单笔 5 U。"
        } else {
            "\n自动跟单关着：这样发现的新号只提醒，不会自己跟单。"
        });
    }
    reply.push_str(&format!(
        "\n60 秒内点“{} #{code}”保存，点“取消”放弃。",
        mode.confirm_button()
    ));
    // Never let a user confirm addresses that Telegram would truncate off the message.
    if reply.encode_utf16().count() + CONFIRM_HEADER_MARGIN > MESSAGE_UNITS {
        return Ok((
            format!(
                "这次待核对的 {} 个地址清单超过 Telegram 单条消息上限，无法完整显示全部内容，因此没有进入确认，也没有保存任何改动。请分批发送（建议每次 20 个以内）。",
                items.len()
            ),
            None,
        ));
    }
    let plan = json!({
        "items": p.save,
        "revision": p.revision,
        "ratios": own,
        "ratio_revision": ratio_revision,
    });
    Ok((reply, Some(plan)))
}
/// How an address is read out of a word, which depends on the site it is on.
pub(super) fn address_on(poly: bool) -> fn(&str) -> Option<String> {
    match poly {
        true => crate::poly::extract,
        false => crate::units::extract_wallet_address,
    }
}
/// The accounts on Polymarket that can have a ratio once `save` is saved, each with the name
/// it has then: what is saved, and what was on the list before.
pub(super) fn poly_savable(
    c: &Connection,
    save: &[Item],
) -> Result<std::collections::BTreeMap<String, String>> {
    let mut all = crate::poly::called(c)?;
    for item in save {
        let name = all.entry(item.address.clone()).or_default();
        if !item.name.trim().is_empty() {
            *name = item.name.trim().to_owned();
        }
    }
    Ok(all)
}
/// The ratios written after addresses in a request to follow, as in `0x… 备注 5%`, taken out
/// of its text: the text without them, and the ratio asked for each address. A ratio belongs
/// to the one address on its line.
pub(super) fn split_ratios(
    text: &str,
) -> std::result::Result<(String, Vec<(String, Amount)>), String> {
    split_ratios_by(text, crate::units::extract_wallet_address)
}
/// The same with `address_in` to read the address of a word.
pub(super) fn split_ratios_by(
    text: &str,
    address_in: fn(&str) -> Option<String>,
) -> std::result::Result<(String, Vec<(String, Amount)>), String> {
    let number = |n: &str| {
        n.chars().any(|ch| ch.is_ascii_digit())
            && n.chars().all(|ch| ch.is_ascii_digit() || ch == '.')
    };
    let percent = |word: &str| -> Option<String> {
        let n = word.strip_suffix('%').or_else(|| word.strip_suffix('％'));
        n.map(str::to_owned)
    };
    let is_ratio = |word: &str| percent(word).is_some_and(|n| number(&n));
    // With a sign in front it is a slip, and would else be kept as a note without a word.
    let unsigned = |n: &str| {
        n.strip_prefix(['-', '－', '−', '–', '—', '+', '＋'])
            .map(str::to_owned)
    };
    let is_signed = |word: &str| {
        let n = percent(word).and_then(|n| unsigned(&n));
        n.is_some_and(|n| number(&n))
    };
    let mut kept = String::new();
    let mut ratios: Vec<(String, Amount)> = vec![];
    for line in text.lines() {
        // The words as a change of the list reads them, with `5 %` read as `5%`.
        let mut words: Vec<String> = vec![];
        for word in line
            .split(|ch: char| ch.is_whitespace() || matches!(ch, ',' | '，' | ';' | '；'))
            .filter(|word| !word.is_empty())
        {
            match words.last_mut() {
                Some(last)
                    if matches!(word, "%" | "％")
                        && number(unsigned(last).as_deref().unwrap_or(last)) =>
                {
                    last.push('%');
                }
                _ => words.push(word.to_owned()),
            }
        }
        if let Some(word) = words.iter().find(|word| is_signed(word)) {
            return Err(format!("跟单比例不能带正负号：{word}。请写成百分比，如 5%"));
        }
        let asked: Vec<&String> = words.iter().filter(|word| is_ratio(word)).collect();
        if asked.is_empty() {
            kept.push_str(line);
            kept.push('\n');
            continue;
        }
        let shown = crate::units::clip(line.trim(), 64);
        if asked.len() > 1 {
            return Err(format!(
                "一行只能写一个比例，这一行写了 {} 个：{shown}",
                asked.len()
            ));
        }
        let ratio = parse_ratio(asked[0])?;
        if ratio == ZERO {
            return Err("跟单比例不能为 0。不想跟它，就不要加入跟单，或发 /watch 只观察。".into());
        }
        let found: Vec<String> = words.iter().filter_map(|word| address_in(word)).collect();
        let [address] = found.as_slice() else {
            return Err(if found.is_empty() {
                format!("比例要和地址写在同一行，这一行没有完整的地址：{shown}")
            } else {
                format!(
                    "带比例的一行只能写一个地址，这一行有 {} 个。请一行一个地址，各写各的比例。",
                    found.len()
                )
            });
        };
        match ratios.iter().find(|(known, _)| known == address) {
            Some((_, other)) if *other != ratio => {
                return Err(format!("{address} 写了两个不同的比例，请只留一个。"));
            }
            Some(_) => {}
            None => ratios.push((address.clone(), ratio)),
        }
        let rest: Vec<&str> = words
            .iter()
            .filter(|word| !is_ratio(word))
            .map(String::as_str)
            .collect();
        kept.push_str(&rest.join(" "));
        kept.push('\n');
    }
    Ok((kept, ratios))
}
/// A note that is only a number, where a ratio may have been meant: `/follow 0x… 5` keeps
/// "5" as the note of the account, as it always did. The line says how a ratio is written.
pub(super) fn number_note_hint(item: &Item) -> Option<String> {
    let note = item.name.trim();
    parse_ratio(&format!("{note}%"))
        .ok()
        .filter(|r| *r > ZERO)?;
    Some(format!(
        "注意：{} 后面的“{note}”被当作备注，不是跟单比例。要把它的比例设成 {note}%，请写成 {note}%。",
        item.address
    ))
}
/// What giving `wallet` its own ratio would do, for the check before a save: the line that
/// says it, and the revision it was worked out against where there is something to save.
/// A refusal comes back as its reason. `name` is the one the account has once it is saved.
pub(super) fn ratio_line(
    c: &Connection,
    cfg: &Config,
    wallet: &str,
    ratio: Amount,
    name: &str,
    time: i64,
) -> Result<std::result::Result<(String, Option<String>), String>> {
    let pv =
        match risk::preview_wallet_ratio_change(c, cfg, wallet, Some(ratio), "next_trade", time) {
            Ok(pv) => pv,
            Err(e) => match e.downcast_ref::<Refused>() {
                Some(why) => return Ok(Err(format!("{wallet} 的比例不能设：{}", why.0))),
                None => return Err(e),
            },
        };
    let text = |key: &str| pv[key].as_str().unwrap_or("—").to_owned();
    let who = if name.is_empty() {
        text("name")
    } else {
        name.to_owned()
    };
    if pv["unchanged"].as_bool() == Some(true) {
        return Ok(Ok((
            format!("跟单比例（{who}）：已是 {}，没有改动", text("old_ratio_cn")),
            None,
        )));
    }
    let most = |key: &str| {
        serde_json::from_value::<Amount>(pv[key].clone()).map_or_else(|_| "—".to_owned(), short)
    };
    let mut line = format!(
        "跟单比例（{who}）：{} → {}，{}，单笔最多 {} U，单场最多 {} U",
        text("old_ratio_cn"),
        text("new_ratio_cn"),
        text("sizing_mode_cn"),
        most("max_order"),
        most("max_market"),
    );
    if pv["raised"].as_bool() == Some(true) {
        line.push_str("。比原来高，之后每笔买得更多");
    }
    if pv["has_unresolved_orders"].as_bool() == Some(true) {
        line.push_str("。已经发出的订单不会撤改");
    }
    if pv["positions"]
        .as_array()
        .is_some_and(|rows| !rows.is_empty())
    {
        line.push_str("。已有持仓不会因此自动买卖，下一笔合格交易起按新比例");
    }
    Ok(Ok((line, Some(text("revision")))))
}
/// Runs a save made of several parts so that a refusal part-way leaves none of them saved.
/// Each part checks again that nothing changed since the person was shown the change.
pub(super) fn all_or_nothing<T>(c: &Connection, save: impl FnOnce() -> Result<T>) -> Result<T> {
    c.execute_batch("SAVEPOINT chat_change")?;
    match save() {
        Ok(saved) => {
            c.execute_batch("RELEASE chat_change")?;
            Ok(saved)
        }
        Err(e) => {
            c.execute_batch("ROLLBACK TO chat_change; RELEASE chat_change")?;
            Err(e)
        }
    }
}
/// Saves a change of the follow list as it was checked, with the ratios written after its
/// addresses, and says what is followed now. `emptied` is 清空跟单 and /only, which also
/// take the accounts on Polymarket off the list and switch automatic following off. Run
/// inside `all_or_nothing`: it saves in parts.
pub(super) fn list_saved(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    plan: &Value,
    emptied: bool,
    (user, time): (i64, i64),
) -> Result<String> {
    let items: Vec<Item> = serde_json::from_value(plan["items"].clone())?;
    let revision = plan["revision"].as_str().unwrap_or_default();
    let by = By::Telegram(user);
    let ratios = ratios_planned(c, cfg, plan)?;
    if !items.is_empty() {
        follow::change_checked(c, cfg, w, &items, by, time, revision)?;
    } else if follow::revision(c, cfg, w)? != revision {
        bail!(Refused(
            "跟单名单刚才已在其他窗口或设备修改，请重新发送".into()
        ));
    }
    let mut told = vec![];
    if emptied {
        let poly: Vec<Item> = serde_json::from_value(plan["poly"].clone())?;
        let poly_revision = plan["poly_revision"].as_str().unwrap_or_default();
        if !poly.is_empty() {
            crate::poly::change(c, cfg, &poly, false, by, time, poly_revision)?;
            told.push(format!(
                "Poly 名单里跟单的 {} 个账号已改为只观察。",
                poly.len()
            ));
        } else if crate::poly::revision(&crate::poly::accounts(c)?)? != poly_revision {
            bail!(Refused("Poly 名单刚被改过，请重新发送".into()));
        }
        // Left on, the list would fill again by itself. The check said which it was.
        let auto = follow::auto(c)?;
        if plan["auto"].as_bool() != Some(auto) {
            bail!(Refused(
                "自动跟单的开关刚被改过，核对时说的已经不对，请重新发送".into()
            ));
        }
        if auto {
            follow::set_auto_by(c, false, by, true, time)?;
            told.push("新关联账号自动跟单已一并关闭。".to_owned());
        }
    }
    let count = follow::list(c, cfg, w)?.len();
    let mut reply = format!("已保存，下一笔决策起生效。现在跟单 {count} 个账号。");
    reply.push_str(&ratios_saved(c, cfg, &ratios, (user, time))?);
    for line in told {
        reply.push('\n');
        reply.push_str(&line);
    }
    if emptied && count == 0 {
        reply.push_str("\n要重新跟单：点“添加跟单”，或发 /follow 地址 5%。");
    }
    Ok(reply)
}
/// The ratios a checked change gives its accounts. They were worked out against the settings
/// it names: a change of those since is refused before anything is saved.
fn ratios_planned(c: &Connection, cfg: &Config, plan: &Value) -> Result<Vec<(String, Amount)>> {
    let ratios: Vec<(String, Amount)> = match &plan["ratios"] {
        Value::Null => vec![],
        listed => serde_json::from_value(listed.clone())?,
    };
    if !ratios.is_empty()
        && plan["ratio_revision"].as_str() != Some(risk::wallet_ratio_revision(c, cfg)?.as_str())
    {
        bail!(Refused("跟单比例或风控设置刚被改过，请重新发送".into()));
    }
    Ok(ratios)
}
/// Saves them, and says what each account has now.
fn ratios_saved(
    c: &Connection,
    cfg: &Config,
    ratios: &[(String, Amount)],
    (user, time): (i64, i64),
) -> Result<String> {
    let mut said = String::new();
    for (wallet, ratio) in ratios {
        // Each save moves the revision. The one the person saw was checked before.
        let now = risk::wallet_ratio_revision(c, cfg)?;
        let by = format!("Telegram 用户 {user}");
        let (_, pv) = risk::set_wallet_ratio_checked(
            c,
            cfg,
            wallet,
            Some(*ratio),
            "next_trade",
            &now,
            &by,
            time,
        )?;
        let text = |key: &str| pv[key].as_str().unwrap_or("—");
        said.push_str(&format!(
            "\n跟单比例（{}）：{}，{}",
            text("name"),
            text("new_ratio_cn"),
            text("sizing_mode_cn")
        ));
    }
    Ok(said)
}
/// Saves a change of the list of accounts on Polymarket as it was checked, with the ratios
/// written after its addresses, and says what is on it now. Run inside `all_or_nothing`.
pub(super) fn poly_saved(
    c: &Connection,
    cfg: &Config,
    plan: &Value,
    remove: bool,
    (user, time): (i64, i64),
) -> Result<String> {
    let items: Vec<Item> = serde_json::from_value(plan["items"].clone())?;
    let revision = plan["revision"].as_str().unwrap_or_default();
    let ratios = ratios_planned(c, cfg, plan)?;
    if !items.is_empty() {
        let by = By::Telegram(user);
        crate::poly::change(c, cfg, &items, remove, by, time, revision)?;
    } else if crate::poly::revision(&crate::poly::accounts(c)?)? != revision {
        bail!(Refused("Poly 名单刚被改过，请重新发送".into()));
    }
    let list = crate::poly::accounts(c)?;
    let copied = list.values().filter(|x| x.follow).count();
    Ok(format!(
        "已保存。现在跟单 {copied} 个 Poly 账号，只观察 {} 个。{}",
        list.len() - copied,
        ratios_saved(c, cfg, &ratios, (user, time))?
    ))
}
/// What else goes when the follow list is emptied: the accounts followed on Polymarket,
/// which make the bot buy here as well, and automatic following, which would fill the list
/// again by itself.
pub(super) struct Along {
    pub(super) lines: Vec<String>,
    /// The accounts on Polymarket that are only watched from then on.
    pub(super) poly: Vec<Item>,
    pub(super) revision: String,
    pub(super) auto: bool,
}
pub(super) fn along(c: &Connection, cfg: &Config, time: i64) -> Result<Along> {
    let listed = crate::poly::accounts(c)?;
    let mut all = Along {
        lines: vec![],
        poly: vec![],
        revision: crate::poly::revision(&listed)?,
        auto: follow::auto(c)?,
    };
    let copied = listed
        .iter()
        .filter(|(_, account)| account.follow)
        .map(|(address, _)| Item {
            address: address.clone(),
            follow: false,
            name: String::new(),
        })
        .collect::<Vec<_>>();
    if !copied.is_empty() {
        let p = crate::poly::preview(c, cfg, &copied, false, time)?;
        if p.problems.is_empty() {
            all.lines.push("Poly 名单里跟单的账号：".into());
            all.lines.extend(p.lines);
            all.poly = p.save;
        } else {
            all.lines
                .push(format!("Poly 名单没有改动：{}", p.problems.join("；")));
        }
    }
    if all.auto {
        all.lines.push(
            "新关联账号自动跟单现在开着，保存后一并关闭，不然新发现的账号会自己加进名单。要重新打开，用总控台（/switches）或网页控制台“集群”页。"
                .into(),
        );
    }
    Ok(all)
}
pub(super) const ONLY_USAGE: &str = "用法：/only 地址 备注 5%（备注和比例可以不写）。
只能写一个地址：保存后只跟它，其余账号全部取消跟单，改为只观察。写了比例就同时设成它的单独比例。
要清空整个名单，发 /clear。";
/// The reply to 清空跟单, /clear or /only, and what its button saves: nothing where there
/// is nothing to save. `only` is what was sent after /only: one address, with a note and a
/// ratio if wanted, which is then followed alone. Emptying the list also takes the accounts
/// on Polymarket off it and switches automatic following off, or it would fill again by
/// itself. The accounts stay watched, each with its own ratio and limits, as after /unfollow.
pub(super) fn clear_checked(
    c: &Connection,
    cfg: &Config,
    w: &Watchlist,
    only: Option<&str>,
    (code, time): (i64, i64),
) -> Result<(String, Option<Value>)> {
    let mut keep: Option<(Item, Option<Amount>)> = None;
    if let Some(text) = only {
        if crate::poly::has_link(text) {
            return Ok((
                "/only 只管 Predict 的账号，Polymarket 的账号用 /poly 跟单。没有保存任何改动。"
                    .into(),
                None,
            ));
        }
        let (body, ratios) = match split_ratios(text) {
            Ok(split) => split,
            Err(why) => return Ok((format!("{why}\n没有保存任何改动。"), None)),
        };
        let (mut items, bad) = follow::parse(&body, true);
        if items.len() != 1 || !bad.is_empty() {
            return Ok((ONLY_USAGE.into(), None));
        }
        keep = Some((items.remove(0), ratios.first().map(|(_, ratio)| *ratio)));
    }
    let e = follow::preview_emptied(c, cfg, w, keep.as_ref().map(|(item, _)| item))?;
    let mut reply = String::from(if keep.is_some() {
        "只跟一个账号前的核对："
    } else {
        "清空跟单名单前的核对："
    });
    let mut problems = e.problems.clone();
    if let Some(line) = &e.kept {
        reply.push('\n');
        reply.push_str(line);
    }
    // The ratio of the one that is kept: the one written after it, or the one in force.
    let (mut own, mut ratio_revision) = (vec![], String::new());
    if let (Some((wallet, name)), Some((item, ratio))) = (&e.kept_address, &keep) {
        match ratio {
            Some(ratio) => match ratio_line(c, cfg, wallet, *ratio, name, time)? {
                Ok((line, revision)) => {
                    reply.push('\n');
                    reply.push_str(&line);
                    if let Some(revision) = revision {
                        own.push((wallet.clone(), *ratio));
                        ratio_revision = revision;
                    }
                }
                Err(why) => problems.push(why),
            },
            None => {
                let rules = risk::wallet_rules(c)?;
                let info = Risk::load(c, cfg)?.effective_ratio_info(rules.get(wallet.as_str()));
                reply.push_str(&format!(
                    "\n它的跟单比例：{}。要单独设，在地址后面写上，如 /only 地址 5%",
                    info.with_basis_cn()
                ));
                if let Some(hint) = number_note_hint(item) {
                    reply.push('\n');
                    reply.push_str(&hint);
                }
            }
        }
    }
    if !e.off.is_empty() {
        reply.push_str(&if keep.is_some() {
            format!("\n其余 {} 个账号取消跟单，继续观察：", e.off.len())
        } else {
            format!("\n这 {} 个账号全部取消跟单，继续观察：", e.off.len())
        });
        for who in &e.off {
            reply.push('\n');
            reply.push_str(who);
        }
    } else if keep.is_none() {
        reply.push_str("\n跟单名单现在是空的。");
    }
    for line in &e.stay {
        reply.push_str(&format!("\n不能取消跟单：{line}"));
    }
    let Along {
        lines,
        poly,
        revision: poly_revision,
        auto,
    } = along(c, cfg, time)?;
    for line in &lines {
        reply.push('\n');
        reply.push_str(line);
    }
    if !problems.is_empty() {
        reply.push_str(&format!("\n不能保存：{}", problems.join("；")));
        return Ok((reply, None));
    }
    if e.save.is_empty() && poly.is_empty() && own.is_empty() && !auto {
        reply.push_str(if keep.is_some() {
            "\n没有需要保存的改动：现在已经只跟它一个。"
        } else {
            "\n没有需要保存的改动：现在没有在跟单的账号。"
        });
        return Ok((reply, None));
    }
    reply.push_str(&format!("\n保存后跟单 {} 个账号", e.count));
    reply.push_str(match (keep.is_some(), db::flag(c, "live")?) {
        (true, true) => {
            "，满足跟单条件时用执行钱包的真钱下单。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。"
        }
        (true, false) => "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。",
        (false, _) => {
            "。取消跟单的账号不再开新仓，已有持仓仍跟随它减仓。它们继续观察，各自的比例和风控设置保留，重新跟单时照旧生效。"
        }
    });
    let button = if keep.is_some() {
        ONLY_CONFIRM_BUTTON
    } else {
        CLEAR_CONFIRM_BUTTON
    };
    reply.push_str(&format!(
        "\n60 秒内点“{button} #{code}”保存，点“取消”放弃。"
    ));
    let plan = json!({
        "items": e.save,
        "revision": e.revision,
        "ratios": own,
        "ratio_revision": ratio_revision,
        "poly": poly,
        "poly_revision": poly_revision,
        "auto": auto,
    });
    Ok((reply, Some(plan)))
}
