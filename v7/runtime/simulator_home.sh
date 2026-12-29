# Run once in the disposable account, before any job command.
set -eu
dir=$1
domain=user/$UID
# Exit codes name the failed step without exposing launchd's environment.
/bin/mkdir -p "$dir/Library/Logs" || exit 2
/bin/launchctl bootstrap "$domain" "$dir/home.plist" || exit 3
while status=$(/bin/launchctl print "$domain/mycelium.simulator"); do
    case "$status" in
        *"last exit code = 0"*) exit 0 ;;
        *"last exit code = "[0-9]*|*"last terminating signal ="*) exit 5 ;;
    esac
    /bin/sleep 0.025
done
exit 4
