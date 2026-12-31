#!/bin/bash
# Only on the PATH of an Xcode job, inside its disposable account.
set -eu
dir=${0%/*}
tool=${0##*/}

# Apple's xcrun can still resolve the bundled stub even when xcodebuild
# resolves the selected Metal compiler. Handle Metal through the shared copy
# and leave the rest of xcrun's tools and options with Apple.
run_metal() {
    [[ -n ${MYCE_METAL_COMPILER-} && -n ${MYCE_METAL_TOOLCHAIN-} ]] || return 0
    local index binary selected=${TOOLCHAINS-}
    for ((index=1; index <= $#; index++)); do
        case ${!index} in
            --sdk|-sdk) index=$((index + 1)) ;;
            --toolchain|-toolchain)
                index=$((index + 1))
                selected=${!index-}
                ;;
            --find|-find|-f|--run|-run|-r|--no-cache|-no-cache|-n|--kill-cache|-kill-cache|-k|--verbose|-verbose|-v|--log|-log|-l) ;;
            --)
                index=$((index + 1))
                break
                ;;
            *) break ;;
        esac
    done
    case ${!index-} in
        metal|metallib)
            [[ $selected == "$MYCE_METAL_TOOLCHAIN" ]] || return 0
            binary=${MYCE_METAL_COMPILER%/*}/${!index}
            [[ -x $binary ]] || return 0
            exec /usr/bin/xcrun "${@:1:index-1}" "$binary" "${@:index+1}"
            ;;
    esac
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

create_device() {
    local name=$1 output status
    if output=$("${sim[@]}" create "$@" 2>&1 >/dev/null); then
        if [[ -n $output ]]; then printf '%s\n' "$output" >&2; fi
        return 0
    else
        status=$?
    fi
    # A registered runtime can lose its mount. Ask CoreSimulator to scan its
    # local images only for the missing-runtime error, then try once more.
    if [[ $status == 145 ]] &&
        /usr/bin/grep -Fxq "Could not find an available runtime for device type '$name'" <<< "$output" &&
        /usr/bin/xcrun simctl runtime scan-and-mount >/dev/null; then
        "${sim[@]}" create "$@" >/dev/null
        return
    fi
    if [[ -n $output ]]; then printf '%s\n' "$output" >&2; fi
    return "$status"
}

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
            create_device "$name" "$name" "com.apple.CoreSimulator.SimRuntime.iOS-${os//./-}"
        else
            create_device "$name" "$name"
        fi
    fi
done
exec /usr/bin/xcodebuild "$@" "-DVTSimulatorSetLocation=$setdir"
