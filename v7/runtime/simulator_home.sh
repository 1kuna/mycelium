# Run once in the disposable account, before any job command.
set -eu
dir=$1
domain=user/$UID
/bin/mkdir -p "$dir/Library/Logs"
/bin/launchctl bootstrap "$domain" "$dir/home.plist"
while status=$(/bin/launchctl print "$domain/mycelium.simulator"); do
    case "$status" in
        *"last exit code = 0"*) exit 0 ;;
        *"last exit code = "[0-9]*|*"last terminating signal ="*) echo "$status" >&2; exit 1 ;;
    esac
    /bin/sleep 0.025
done
exit 1
