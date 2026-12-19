#!/bin/sh
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM
printf '%s\n' 'VOLCTL_POOLS=private-pool' > "$tmp/private config"
if output=$(VOLCTL_CONFIG_FILE="$tmp/private config" VOLCTL_SELECT=missing "$(dirname "$0")/volctl" list 2>&1); then
	echo 'unserved pool was accepted' >&2
	exit 1
fi
case "$output" in
	*'not served here (have: private-pool)'*) ;;
	*) echo "unexpected output: $output" >&2; exit 1 ;;
esac
echo 'config file selection passed'
