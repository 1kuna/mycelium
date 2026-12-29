#!/bin/bash
# Only on the PATH of an Xcode job, inside its disposable account.
set -eu
dir=${0%/*}
tool=${0##*/}

# Apple's xcrun can still resolve the bundled stub even when xcodebuild
# resolves the selected Metal compiler. Handle Metal through the shared copy
# and leave the rest of xcrun's tools and options with Apple.
run_metal() {
    [[ -n ${MYCE_METAL_COMPILER-} ]] || return 0
    local index binary
    for ((index=1; index <= $#; index++)); do
        case ${!index} in
            --sdk) index=$((index + 1)) ;;
            --find|-f|--run|-r|--no-cache|-n|--verbose|-v|--log|-l) ;;
            metal|metallib)
                binary=${MYCE_METAL_COMPILER%/*}/${!index}
                [[ -x $binary ]] || return 0
                exec /usr/bin/xcrun "${@:1:index-1}" "$binary" "${@:index+1}"
                ;;
            *) return 0 ;;
        esac
    done
}

case "$tool" in
    xcrun)
        run_metal "$@"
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
