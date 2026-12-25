#!/bin/sh
# Keeps the test coverage from falling. The floor is the number in .coverage-floor.
# Usage: coverage-floor.sh check PROFILE       fails when the profile is below the floor
#        coverage-floor.sh not-lowered COMMIT  fails when the floor is lower than in the commit
set -eu

number() {
	case "$1" in
	'' | *[!0-9.]* | *.*.* | .* | *.)
		echo "coverage: not a number: '$1'" >&2
		exit 2
		;;
	esac
}

# at_least A B succeeds when A >= B
at_least() {
	awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 >= b + 0) }'
}

floor=$(cat .coverage-floor)
number "$floor"

case "${1:-}" in
check)
	total=$(go tool cover -func="$2" | awk '$1 == "total:" { sub("%", "", $3); print $3 }')
	number "$total"
	if ! at_least "$total" "$floor"; then
		echo "coverage: ${total}% is below the floor of ${floor}%" >&2
		exit 1
	fi
	echo "coverage: ${total}% (floor ${floor}%)"
	;;
not-lowered)
	base=${2:-}
	case "$base" in
	'' | 0000000000000000000000000000000000000000)
		echo "coverage: no earlier commit to compare with"
		exit 0
		;;
	esac
	git cat-file -e "$base^{commit}" 2>/dev/null || git fetch --quiet --depth=1 origin "$base"
	if ! git cat-file -e "$base:.coverage-floor" 2>/dev/null; then
		echo "coverage: the earlier commit has no floor"
		exit 0
	fi
	old=$(git show "$base:.coverage-floor")
	number "$old"
	if ! at_least "$floor" "$old"; then
		echo "coverage: the floor went from ${old}% to ${floor}%, it must not fall" >&2
		exit 1
	fi
	echo "coverage: floor ${floor}% (before ${old}%)"
	;;
*)
	echo "usage: coverage-floor.sh check PROFILE | not-lowered COMMIT" >&2
	exit 2
	;;
esac
