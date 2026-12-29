# Run once in the disposable account, before any job command.
set -eu
dir=$1
domain=user/$UID
# Exit codes name the failed step without exposing launchd's environment.
/bin/mkdir -p "$dir/Library/Logs" || exit 2
/bin/launchctl bootstrap "$domain" "$dir/home.plist" || exit 3
while :; do
    status=$(/bin/launchctl print "$domain/mycelium.simulator") || exit 4
    case "$status" in
        *"last exit code = 0"*) break ;;
        *"last exit code = "[0-9]*|*"last terminating signal ="*) exit 5 ;;
    esac
    /bin/sleep 0.025
done

# launchd applies the environment to future launches only. macOS can
# start this service before any job command. Retire the instance registered
# after setenv completed, so any replacement will get the new home.
service=$domain/com.apple.CoreSimulator.CoreSimulatorService
service_pid() {
    local status pid_line
    if ! status=$(/bin/launchctl print "$service" 2>&1); then
        [[ $status == *"Could not find service"* ]] && return 0
        return 1
    fi
    pid_line=$'\n''[[:blank:]]+pid = ([0-9]+)'$'\n'
    if [[ $status =~ $pid_line ]]; then
        echo "${BASH_REMATCH[1]}"
    fi
}
old_pid=$(service_pid) || exit 6
[[ -n $old_pid ]] || exit 0
if ! /bin/launchctl kill SIGTERM "$service"; then
    pid=$(service_pid) || exit 6
    [[ $pid != "$old_pid" ]] || exit 7
fi
while :; do
    pid=$(service_pid) || exit 6
    [[ $pid == "$old_pid" ]] || break
    /bin/sleep 0.025
done
