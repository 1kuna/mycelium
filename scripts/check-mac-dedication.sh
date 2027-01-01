#!/bin/bash
# Run from the signed-in admin account on a disposable, already joined Mac.
# Use a signed build of this branch, an isolated queue and the locked job pool.
# Start with FileVault off and leave the worker stopped until you inspect the results.
set -euo pipefail
[[ $(uname -s) == Darwin && $# == 0 ]] || {
  printf '%s\n' 'Usage on macOS: bash scripts/check-mac-dedication.sh' >&2
  exit 2
}
umask 077
support='/Library/Application Support/Mycelium'
worker="$HOME/.local/share/mycelium/worker/myce"
[[ -x "$worker" ]] || { printf '%s\n' 'Install and join the disposable worker first.' >&2; exit 2; }
printf '%s\n' 'Remote Login, Screen Sharing, and Xcode license acceptance can remain changed after undo.'
worker_id=$(/usr/bin/plutil -extract host raw -o - "${worker%/*}/config.json")
if ! "$worker" host status "$worker_id" --wait --timeout 1s >/dev/null || /usr/bin/pgrep -x Runner.Worker >/dev/null; then
  printf '%s\n' 'Wait for the Mac to report that its jobs have finished, then try again.' >&2
  exit 2
fi
sudo -v
if sudo test -e "$support/dedicated.json"; then
  printf '%s\n' 'Use a Mac with no dedication or pending undo.' >&2
  exit 2
fi
if [[ $(sudo /usr/bin/fdesetup isactive) != false ]]; then
  printf '%s\n' 'Use a disposable Mac with FileVault already off.' >&2
  exit 2
fi

report=$(mktemp -d "${TMPDIR:-/tmp}/myce-dedication.XXXXXX")
printf 'Private snapshots will be saved in %s\n' "$report"
worker_service="gui/$(id -u)/local.mycelium.worker"
helper_service=system/local.mycelium.machine

recover() {
  local status=$?
  if (( status != 0 )); then
    printf '\nIf setup started, wait for jobs to finish, then stop the helper and the worker before retrying undo.\n' >&2
    printf '  sudo launchctl bootout %s\n  launchctl bootout %s\n  myce dedicate --undo\n' "$helper_service" "$worker_service" >&2
    printf 'If undo reports a saved login password, turn off automatic login and require a password after the screen locks, then retry undo before restarting.\n' >&2
    printf 'Use the private before snapshot to restore any remaining settings in System Settings: %s/before\n' "$report" >&2
  fi
}
trap recover EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

snapshot() {
  local file=$1 device mount wifi artifact
  device=$(df -P "$worker" | awk 'END {print $1}')
  {
    pmset -g custom
    printf 'FileVault active: '; sudo /usr/bin/fdesetup isactive || [[ $? == 1 ]]
    wifi=$(networksetup -listallhardwareports | awk '/Hardware Port: Wi-Fi$/ {getline; print $2}')
    if [[ -n "$wifi" ]]; then networksetup -getairportpower "$wifi"; fi
    sysadminctl -screenLock status 2>&1 | sed 's/^.*sysadminctl\[[^]]*\] //'
    printf 'Automatic login: '; sudo defaults read /Library/Preferences/com.apple.loginwindow autoLoginUser 2>/dev/null || printf 'unset\n'
    printf 'Saved login file: '; if sudo test -e /etc/kcpassword; then printf 'present\n'; else printf 'absent\n'; fi
    printf 'Worker screen saver: '; defaults -currentHost read com.apple.screensaver idleTime 2>/dev/null || printf 'unset\n'
    printf 'Login screen saver: '; sudo defaults read /Library/Preferences/com.apple.screensaver loginWindowIdleTime 2>/dev/null || printf 'unset\n'
    printf 'Inactivity logout: '; sudo defaults read /Library/Preferences/.GlobalPreferences com.apple.autologout.AutoLogOutDelay 2>/dev/null || printf 'unset\n'
    printf 'Install macOS updates: '; sudo defaults read /Library/Preferences/com.apple.SoftwareUpdate AutomaticallyInstallMacOSUpdates 2>/dev/null || printf 'unset\n'
    sudo /usr/sbin/systemsetup -getrestartfreeze
    sudo /usr/sbin/systemsetup -getremotelogin
    if sudo launchctl print system/com.apple.screensharing >/dev/null 2>&1; then printf 'Screen Sharing: loaded\n'; else printf 'Screen Sharing: unloaded\n'; fi
    mount=$(/usr/sbin/diskutil info -plist "$device" | /usr/bin/plutil -extract MountPoint raw -o - -)
    sudo /usr/bin/mdutil -s "$mount"
    printf 'Audio in the signed-in session: '; "$worker" __machine sound-status
    printf 'Audio as undo reads it: '; sudo "$worker" __machine sound-status
    for artifact in "$support/job-helper" /etc/sudoers.d/90-mycelium-dedicated; do
      if sudo test -e "$artifact"; then printf '%s: present\n' "$artifact"; else printf '%s: absent\n' "$artifact"; fi
    done
    printf 'Local Network preferences checksum: '
    sudo shasum /Library/Preferences/com.apple.network.local-network.plist 2>/dev/null | awk '{print $1}' || printf 'absent\n'
  } > "$file"
}

snapshot "$report/before"
printf 'If setup reboots, sign back in and wait for jobs to finish, then run:\n'
printf '  sudo launchctl bootout %s\n  launchctl bootout %s\n  myce dedicate --undo\n' "$helper_service" "$worker_service"
"$worker" dedicate
sudo "$support/job-helper" __machine reconcile
snapshot "$report/dedicated"
"$worker" host status "$worker_id" --wait --timeout 1s >/dev/null
sudo launchctl bootout "$helper_service"
launchctl bootout "$worker_service"
"$worker" dedicate --undo
snapshot "$report/after"

printf '\nSettings still different from the original snapshot\n'
diff -u "$report/before" "$report/after" || [[ $? == 1 ]]
printf '\nThe worker is stopped. Inspect the snapshots before starting it again.\n'
