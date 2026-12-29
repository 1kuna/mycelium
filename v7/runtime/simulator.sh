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
            if [[ $prev == -destination && ,${arg#generic/}, == *",platform=iOS Simulator,"* ]]; then
                targets+=("$arg")
            fi
            prev=$arg
        done
        [[ ${#targets[@]} != 0 ]] || exec /usr/bin/xcodebuild "$@"
        ;;
esac

# The launchd environment is ready before this script runs, but simctl still
# uses the account record for its default set. Give both tools the same set.
setdir=$dir/devices
/bin/mkdir -p "$setdir"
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
