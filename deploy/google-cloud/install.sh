#!/usr/bin/env bash
# Executed on the VM after the upload has been verified by the SSH user.
set -euo pipefail
umask 027
die() { echo "$*" >&2; exit 1; }
[[ $EUID -eq 0 && $(uname -m) == x86_64 ]] || die '需要 root 和 Linux x86_64'
[[ -d /run/systemd/system ]] || die '服务器需使用 systemd'
[[ -f /etc/debian_version ]] || die '请使用 Debian 12/13 或 Ubuntu 24.04'
root=/opt/predict-paper
etc=/etc/predict-paper
unit=/etc/systemd/system/predict-paper.service
control=/usr/local/sbin/predictctl
account=predict-paper
exec 9>/run/lock/predict-paper-install.lock
flock -n 9 || die '已有安装任务'
cd "$(dirname "$0")"
if [[ -e $unit || -L $unit ]]; then
  if [[ -L $unit ]] || ! cmp -s "$unit" "$root/current/predict-paper.service"; then die "拒绝覆盖定制服务 $unit"; fi
fi
if [[ -e $control || -L $control ]]; then
  [[ $(readlink "$control") == "$root/current/predictctl" ]] || die "拒绝覆盖现有文件 $control"
fi
old=$(readlink "$root/current" || true)
if [[ -n $old ]]; then
  [[ $old == "$root"/releases/* && -x $old/predict-cluster ]] || die '现有发布路径异常'
elif [[ -e $root/current ]]; then
  die '拒绝覆盖已有目录'
fi
case ${1:-install} in
  install)
    sha256sum --quiet --check SHA256SUMS
    version=$(sha256sum SHA256SUMS | cut -c 1-24)
    next="$root/releases/$version"
    if ! id "$account" >/dev/null 2>&1; then
      useradd --system --user-group --home-dir /var/lib/predict-paper --no-create-home --shell /usr/sbin/nologin "$account"
    fi
    [[ $(id -u "$account") != 0 && $(id -gn "$account") == "$account" ]] || die '服务用户冲突'
    [[ $(getent passwd "$account" | cut -d: -f6-7) == '/var/lib/predict-paper:/usr/sbin/nologin' ]] || die '服务用户不匹配'
    install -d -m 0755 "$root" "$root/releases" "$next" "$next/fixtures"
    if [[ $next != "$old" ]]; then
      install -m 0755 predict-cluster predictctl install.sh "$next/"
      install -m 0644 predict-paper.service config.json markets.json watchlist.json simulation.json bot.env.example SHA256SUMS "$next/"
      install -m 0644 fixtures/* "$next/fixtures/"
    fi
    install -d -m 0750 -o root -g "$account" "$etc"
    for file in config.json markets.json; do
      [[ -f $etc/$file ]] || install -m 0640 -g "$account" "$next/$file" "$etc/$file"
    done
    [[ -f $etc/bot.env ]] || install -m 0600 bot.env.example "$etc/bot.env"
    ;;
  rollback)
    next=$(readlink "$root/previous" || true)
    [[ $next == "$root"/releases/* && -x $next/predict-cluster && $next != "$old" ]] || die '没有可回滚的版本'
    ;;
  *) die '操作无效' ;;
esac
cd "$next"
sha256sum --quiet --check SHA256SUMS
# Self-tests are isolated from local secrets and use an in-memory database.
runuser -u "$account" -- env -i MODE=paper FEED=offline TELEGRAM_SEND=no ./predict-cluster replay >/dev/null
runuser -u "$account" -- env -i MODE=paper FEED=offline TELEGRAM_SEND=no ./predict-cluster \
  --config "$etc/config.json" tg-test >/dev/null
switch_to() {
  ln -sfn "$1" "$root/.activate"
  mv -Tf "$root/.activate" "$root/current"
  install -m 0644 "$root/current/predict-paper.service" "$unit"
  [[ -L $control ]] || ln -s "$root/current/predictctl" "$control"
  systemctl daemon-reload
  systemctl enable predict-paper.service
}
healthy() {
  for _ in {1..20}; do
    if systemctl is-active --quiet predict-paper.service && "$control" health 2>/dev/null; then
      "$control" status && return 0
    fi
    sleep 1
  done
  return 1
}
if [[ -n $old ]]; then systemctl stop predict-paper.service; fi
switch_to "$next"
if systemctl start predict-paper.service && healthy; then
  if [[ -n $old && $next != "$old" ]]; then ln -sfn "$old" "$root/previous"; fi
  # Keep current, previous, and the newest 5 release directories so disk use stays bounded.
  cur_real=$(readlink -f "$root/current" || true)
  prev_real=$(readlink -f "$root/previous" || true)
  kept=0
  while IFS= read -r rel; do
    [[ -n $rel ]] || continue
    rel_real=$(readlink -f "$rel" || true)
    if [[ $rel_real == "$cur_real" || $rel_real == "$prev_real" ]]; then continue; fi
    kept=$((kept + 1))
    if [[ $kept -gt 5 ]]; then rm -rf -- "$rel"; fi
  done < <(find "$root/releases" -mindepth 1 -maxdepth 1 -type d -printf '%T@ %p\n' | sort -rn | cut -d' ' -f2-)
  echo "已验证模拟服务，版本 ${next##*/}"
  exit 0
fi
systemctl stop predict-paper.service
if [[ -n $old && $next != "$old" ]]; then
  switch_to "$old"
  systemctl reset-failed predict-paper.service || true
  if ! systemctl start predict-paper.service || ! healthy; then die '新旧版本均未通过健康检查，请检查本机配置与日志'; fi
  die '新版本未通过健康检查，程序已退回上一版本，保留当前数据库与配置'
fi
die '服务未通过健康检查，已停止。请检查 sudo predictctl logs'
