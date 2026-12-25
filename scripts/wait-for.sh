#!/bin/sh
# Repeats a command until it succeeds, for at most 60 seconds.
# Usage: wait-for.sh COMMAND [ARGUMENT...]
set -eu

tries=60
until "$@" >/dev/null 2>&1; do
	tries=$((tries - 1))
	if [ "$tries" -le 0 ]; then
		echo "no success within 60 seconds: $*" >&2
		exit 1
	fi
	sleep 1
done
