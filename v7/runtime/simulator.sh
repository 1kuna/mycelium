#!/bin/bash
# Only on the PATH of an Xcode job, inside its disposable account.
set -eu
dir=${0%/*}
tool=${0##*/}
case "$tool" in
    xcrun)
        [[ ${1-} == simctl && ${2-} != --set ]] || exec /usr/bin/xcrun "$@"
        ;;
    xcodebuild)
        targets=()
        prev=
        for arg in "$@"; do
            case "$arg" in
                -DVTSimulatorSetLocation=*) exec /usr/bin/xcodebuild "$@" ;;
            esac
            if [[ $prev == -destination && ,$arg, == *",platform=iOS Simulator,"* ]]; then
                targets+=("$arg")
            fi
            prev=$arg
        done
        [[ ${#targets[@]} != 0 ]] || exec /usr/bin/xcodebuild "$@"
        ;;
esac

# The service needs a writable home, but simctl still uses the account
# record for its default device set. Always give both tools the same set.
domain=user/$UID
setdir=$dir/devices
if [[ ! -f $dir/ready ]]; then
    /bin/mkdir -p "$dir/Library/Logs" "$setdir"
    /bin/launchctl bootstrap "$domain" "$dir/home.plist" ||
        /bin/launchctl print "$domain/mycelium.simulator" >/dev/null
    while status=$(/bin/launchctl print "$domain/mycelium.simulator"); do
        case "$status" in
            *"last exit code = 0"*) /usr/bin/touch "$dir/ready"; break ;;
            *"last exit code = "[0-9]*|*"last terminating signal ="*) echo "$status" >&2; exit 1 ;;
        esac
        /bin/sleep 0.2
    done
    [[ -f $dir/ready ]] || exit 1
fi
if [[ $tool == xcrun ]]; then
    shift
    exec /usr/bin/xcrun simctl --set "$setdir" "$@"
fi

# A custom set starts empty. Preserve devices the job created itself.
for target in "${targets[@]}"; do
    name= os=
    IFS=, read -ra fields <<< "$target"
    for field in "${fields[@]}"; do
        case "$field" in
            name=*) name=${field#name=} ;;
            OS=*) os=${field#OS=} ;;
        esac
    done
    [[ -n $name ]] || continue
    sim=(/usr/bin/xcrun simctl --set "$setdir")
    devices=$("${sim[@]}" list devices available)
    if [[ $devices != *"    $name ("* ]]; then
        if [[ -n $os && $os != latest ]]; then
            "${sim[@]}" create "$name" "$name" "com.apple.CoreSimulator.SimRuntime.iOS-${os//./-}" >/dev/null
        else
            "${sim[@]}" create "$name" "$name" >/dev/null
        fi
    fi
done
exec /usr/bin/xcodebuild "$@" "-DVTSimulatorSetLocation=$setdir"
