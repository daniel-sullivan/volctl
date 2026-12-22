#!/bin/sh
# Install or update: host/install.sh SSH-TARGET 'POOL [POOL...]' TARGET-ADDR ['POOL=ENV ...']
#   e.g. host/install.sh user@HOST tank HOST_IP
# Needs sudo on the target; then label its node yatabe.network/volctl-agent=true.
# Non-systemd hosts (e.g. OpenWrt): install /usr/sbin/volctl by hand, run `volctl reconcile` at boot and `volctl reap` from cron every minute.
set -eu
t=${1:?ssh target}; pool=${2:?pool}; addr=${3:?target address}
encrypted=${4:-}
case "$encrypted" in *[!a-zA-Z0-9._=\ -]*) echo "invalid encrypted pool mapping" >&2; exit 1;; esac
d=$(dirname "$0")
tmp=$(ssh "$t" mktemp -d)
scp -q "$d/volctl" "$d/volctl-ceph" "$d/volctl-ceph-backup" "$d/volctl-crypto" "$d"/systemd/volctl-* "$t:$tmp/"
ssh "$t" "set -e; cd $tmp
sudo install -m 755 volctl /usr/sbin/
sudo install -m 644 volctl-ceph volctl-ceph-backup /usr/sbin/
sudo install -D -m 644 volctl-crypto /usr/local/libexec/volctl/volctl-crypto
sudo install -m 644 volctl-reconcile.service volctl-reap.service volctl-reap.timer /etc/systemd/system/
printf 'VOLCTL_POOLS="%s"\nVOLCTL_ADDR=%s\nVOLCTL_ENCRYPTED_POOLS="%s"\n' '$pool' '$addr' '$encrypted' | sudo tee /etc/volctl.conf >/dev/null
echo nvmet-tcp | sudo tee /etc/modules-load.d/nvmet-tcp.conf >/dev/null
sudo modprobe nvmet-tcp
sudo systemctl daemon-reload
sudo systemctl enable --now volctl-reconcile.service volctl-reap.timer >/dev/null
cd /; rm -rf $tmp; sudo volctl list >/dev/null && echo 'volctl installed: pool $pool, target $addr:4420'"
