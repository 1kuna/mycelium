#!/bin/bash
# Run as the console account after unloading the SMB recovery LaunchAgent.
set -euo pipefail

if [[ $# != 1 || $1 != /* || ! -f $1 || -L $1 ]]; then
    echo 'usage: upgrade-macos-nas-remount.sh /absolute/path/to/unloaded-remount.plist' >&2
    exit 64
fi

plist=$1
helper=$(/usr/bin/plutil -extract ProgramArguments.0 raw -expect string -o - "$plist")
directory=$(/usr/bin/plutil -extract ProgramArguments.4 raw -expect string -o - "$plist")
previous=$(/usr/bin/plutil -extract ProgramArguments.5 raw -expect string -o - "$plist")
if [[ $directory != /* || $helper != "$directory/remount" || ! -f $helper || ! -x $helper || -L $helper || -z $previous ]]; then
    echo 'Installed SMB recovery helper or pin is missing or unexpected.' >&2
    exit 78
fi

source_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
candidate=''
next_plist=''
staged_helper=''
cleanup() {
    if [[ -n $candidate ]]; then rm -f -- "$candidate"; fi
    if [[ -n $next_plist ]]; then rm -f -- "$next_plist"; fi
    if [[ -n $staged_helper ]]; then rm -f -- "$staged_helper"; fi
}
trap cleanup EXIT

# Compile outside the configured recovery directory until its pin is verified.
candidate=$(mktemp "${TMPDIR:-/tmp}/myce-remount-upgrade.XXXXXXXX")
/usr/bin/xcrun clang -fobjc-arc -Wall -Wextra -Werror -framework Foundation -framework NetFS \
    "$source_dir/macos-nas-remount.m" -o "$candidate"
if ! identity=$("$candidate" --pin "$directory" "$previous"); then
    echo 'Cannot verify the installed SMB recovery pin. Inspect the original directory and hold records before reinstalling.' >&2
    exit 80
fi

next_plist=$(mktemp "$plist.upgrade.XXXXXXXX")
cp -p -- "$plist" "$next_plist"
# On an array, plutil -replace inserts a second value.
/usr/bin/plutil -remove ProgramArguments.5 "$next_plist"
/usr/bin/plutil -insert ProgramArguments.5 -string "$identity" "$next_plist"
/usr/bin/plutil -lint -s "$next_plist"

# Publish the helper first. It accepts the exact legacy pin if publication
# stops before the plist rename. Both final renames stay on their own volume.
staged_helper=$(mktemp "$directory/.remount-upgrade.XXXXXXXX")
install -m 0700 "$candidate" "$staged_helper"
mv -f -- "$staged_helper" "$helper"
mv -f -- "$next_plist" "$plist"
