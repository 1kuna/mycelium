# macOS SMB remount helper

A per-user LaunchAgent that remounts a lost SMB share every minute, using the
login saved in the user's keychain. It is installed separately from the worker.
Never put a password in the URL, plist, shell history or environment.

## Install

1. As the worker's console user, record the exact mount path and kernel SMB
   source with `/sbin/mount -t smbfs` while the share is mounted. If it isn't,
   have the owner mount it once in Finder first. Keep these values private.
   Use the share's default path directly under `/Volumes`, with no symlinks.
2. Build and pin the helper:

   ```sh
   mountpoint='/Volumes/SHARE'
   smb_source='//USER@NAS/SHARE'
   smb_url="smb:$smb_source"
   recovery_dir="$HOME/Library/Application Support/Mycelium/NAS Recovery"
   label='local.mycelium.nas-remount'
   plist="$HOME/Library/LaunchAgents/$label.plist"
   domain="gui/$(id -u)"
   umask 077
   install -d -m 0700 "$recovery_dir"
   recovery_dir=$(cd -P "$recovery_dir" && pwd -P)
   mkdir -p "$HOME/Library/LaunchAgents"
   helper="$recovery_dir/remount"
   xcrun clang -fobjc-arc -Wall -Wextra -Werror \
     -framework Foundation -framework NetFS deploy/macos-nas-remount.m -o "$helper"
   state_identity=$("$helper" --pin "$recovery_dir")
   "$helper" --check "$smb_url" "$mountpoint" "$smb_source" "$recovery_dir" "$state_identity"
   ```

3. `--check` must return 0 (mounted) or 69 (absent and recoverable). If the
   share is absent, check the NAS account-lockout policy, run one supervised
   recovery by dropping `--check`, and require `--check` to return 0 before
   going on.
4. Create and load the agent:

   ```sh
   plutil -create xml1 "$plist"
   plutil -insert Label -string "$label" "$plist"
   plutil -insert ProgramArguments -array "$plist"
   plutil -insert ProgramArguments.0 -string "$helper" "$plist"
   plutil -insert ProgramArguments.1 -string "$smb_url" "$plist"
   plutil -insert ProgramArguments.2 -string "$mountpoint" "$plist"
   plutil -insert ProgramArguments.3 -string "$smb_source" "$plist"
   plutil -insert ProgramArguments.4 -string "$recovery_dir" "$plist"
   plutil -insert ProgramArguments.5 -string "$state_identity" "$plist"
   plutil -insert LimitLoadToSessionType -string Aqua "$plist"
   plutil -insert RunAtLoad -bool YES "$plist"
   plutil -insert StartInterval -integer 60 "$plist"
   plutil -lint "$plist"
   launchctl bootstrap "$domain" "$plist"
   ```

To upgrade, unload the agent (below), then from the new checkout run
`deploy/upgrade-macos-nas-remount.sh "$plist"` and bootstrap it again.

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Mounted at the configured path, no hold. |
| 64 | Invalid arguments. |
| 68 | The NAS name did not resolve; no login was tried. Retried every minute. |
| 69 | `--check`: absent and eligible for recovery. |
| 71 | Mount table unreadable. |
| 73 | Attempt state unreadable or unwritable. |
| 75 | A mount attempt did not finish; retried automatically, at most twice per 15 minutes. |
| 77 | The NAS rejected the saved login; an operator must fix it and clear the hold. |
| 78 | URL, target or inventory check refused recovery. |
| 79 | A mount landed at the wrong path or source; inspect it. |
| 80 | Recovery directory missing or its pinned identity, owner or mode changed. |

The helper starts at login, often before Wi-Fi, so it waits for the NAS name
before it logs in. Only a login the NAS rejected writes `auth-hold` (77), so a
wrong password can't lock the account. An unreachable NAS, an unknown result or
a helper stopped partway is retried. A wrong mount writes `refused-mount` (79).
On a dedicated Mac, `myce status` says when the share isn't mounted and why.

## Clear a hold or remove

1. `launchctl bootout "$domain/$label"`, then confirm with
   `launchctl print "$domain/$label"` that it is gone and no helper is running.
2. Inspect the mount table and fix the cause (credential, conflicting mount,
   recovery directory).
3. Remove `auth-hold` or `refused-mount` from the recovery directory.
   Rerun `--check` with the plist's arguments, then bootstrap
   the plist again.

To remove the helper, unload it and delete the plist; leave the recovery
directory for inspection.
