#!/bin/bash
# Invoked by sudo for setup and undo. The timer executes only a root-owned copy.
set -Eeuo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin
umask 022
state=/var/lib/myce-dedicate
units=/etc/systemd/system
apt=/etc/apt/apt.conf.d/99zz-myce-dedicate
policy='APT::Periodic::Unattended-Upgrade "0";
Unattended-Upgrade::Automatic-Reboot "false";'
targets=(sleep.target suspend.target hibernate.target hybrid-sleep.target suspend-then-hibernate.target)
boot=$(cat /proc/sys/kernel/random/boot_id)
id=$(cat /etc/machine-id)
fail() { echo "$*" >&2; exit 1; }
[[ $EUID == 0 && -n $id ]] || fail "Need root and a machine ID"
exec 9>/run/myce-dedicate.lock
flock -n 9 || fail "Another check is running"

# Replace a file without following a symlink or exposing partial contents.
publish() {
    local tmp
    tmp=$(mktemp "$1.XXXXXX")
    cat >"$tmp"
    chmod 0644 "$tmp"
    mv -fT "$tmp" "$1"
}
headless() {
    local sessions session remote devices
    sessions=$(loginctl list-sessions --no-legend)
    while read -r session _; do
        [[ -n $session ]] || continue
        remote=$(loginctl show-session "$session" -p Remote --value)
        [[ $remote == yes ]] || fail "A local session is present"
    done <<<"$sessions"
    [[ $(systemctl show display-manager.service -p ActiveState --value) == inactive ]] || fail "Display manager present"
    devices=$(lsblk -nr -o TYPE)
    [[ -n $devices && $devices != *crypt* ]] || fail "Cannot rule out a boot password"
}
ssh_ready() {
    if systemctl is-enabled --quiet ssh.socket && systemctl is-active --quiet ssh.socket; then return 0; fi
    systemctl is-enabled --quiet ssh.service && systemctl is-active --quiet ssh.service
}
worker_ready() {
    local uid
    uid=$(id -u "$owner") || return 1
    [[ $(loginctl show-user "$owner" -p Linger --value) == yes ]] &&
        runuser -u "$owner" -- env XDG_RUNTIME_DIR="/run/user/$uid" /usr/bin/systemctl --user is-enabled --quiet myce-worker.service &&
        runuser -u "$owner" -- env XDG_RUNTIME_DIR="/run/user/$uid" /usr/bin/systemctl --user is-active --quiet myce-worker.service
}
# A trial never reaches multi-user.target. No worker, production or queue
# service may start on the candidate. GRUB consumes next_entry before Linux.
trial=/boot/grub/custom.cfg
# Clean up only our own entry, after GRUB consumed it or an explicit undo.
finish_trial() {
    local env
    [[ -e $state/menu ]] || return 0
    env=$(grub-editenv list)
    if grep -qx 'next_entry=myce-trial' <<<"$env"; then
        [[ $1 == undo ]] || return 0
        grub-editenv - unset next_entry
    fi
    if [[ -e $trial ]]; then
        cmp -s "$state/menu" "$trial" || fail "GRUB trial menu changed; inspect it before cleanup"
        rm -f "$trial"
    fi
    rm -f "$units/myce-trial.service" "$state"/{candidate,devices,observed,menu}
    systemctl daemon-reload
}
inventory() {
    local dev driver
    for dev in /sys/bus/pci/devices/*; do
        [[ $(cat "$dev/class") == 0x03* ]] || continue
        driver=$(readlink "$dev/driver") || return 1
        echo "${dev##*/} ${driver##*/}"
    done
    if command -v nvidia-smi >/dev/null; then
        nvidia-smi --query-gpu=uuid --format=csv,noheader || return 1
    fi
}
stage() {
    local kernel=$1 cfg=/boot/grub/grub.cfg entry env
    [[ $kernel =~ ^[a-zA-Z0-9._+-]+$ && -f /boot/vmlinuz-$kernel && -f /boot/initrd.img-$kernel ]] || fail "Missing kernel or initrd"
    [[ $(findmnt -n -o FSTYPE -T /boot/grub) == ext4 ]] || fail "Requires qualified writable GRUB environment on ext4"
    [[ ! -e $trial && ! -L $trial && ! -e $units/myce-trial.service ]] || fail "Trial or custom GRUB menu already present"
    grep -q 'source .*custom.cfg' "$cfg" || fail "GRUB custom menu unavailable"
    env=$(grub-editenv list)
    if grep -Eq "^(next_entry|prev_entry)=." <<<"$env"; then fail "Another boot is pending"; fi
    # Refuse a moving default. The agent pins and tests the current kernel
    # before staging any packages.
    grep -Fq 'set default="${saved_entry}"' "$cfg" &&
        grep -F "saved_entry=gnulinux-advanced-" <<<"$env" | grep -Fq ">gnulinux-$(uname -r)-advanced-" || fail "Pin the current kernel as the saved GRUB default first"
    entry=$(awk -v k="$kernel" '
        $1=="menuentry" && index($0,"gnulinux-" k "-advanced-") {found=1; print "menuentry myce-trial {"; next}
        found && $1=="linux" {print $0 " panic=10 systemd.unit=myce-trial.service systemd.mask=user@.service"; linuxlines++; next}
        found && $1=="initrd" {initrds++}
        found {print}
        found && $1=="}" {end=1; exit}
        END {if (!end || linuxlines!=1 || initrds!=1) exit 1}
    ' "$cfg") || fail "Cannot identify a single normal GRUB kernel entry"
    grub-script-check <<<"$entry"
    umask 077
    inventory >"$state/devices"
    publish "$state/menu" <<<"$entry"
    chmod 0600 "$state/menu"
    publish "$state/result" <<<"kernel trial incomplete: inspect the previous boot"
    echo "$kernel" >"$state/candidate"
    publish "$units/myce-trial.service" <<UNIT
[Unit]
Description=Check a one-time Linux kernel without starting work
ConditionKernelCommandLine=systemd.unit=myce-trial.service
SuccessAction=reboot
Wants=network-online.target
After=network-online.target
RequiresMountsFor=$state /boot/grub
[Service]
Type=oneshot
ExecStart=/bin/bash $state/helper probe
UNIT
    publish "$trial" <<<"$entry"
    chmod 0600 "$trial"
    sync -f "$state"
    sync -f "$trial"
    grub-reboot myce-trial
    echo "Trial staged. Recheck the drain before reboot. The next normal boot uses the saved kernel."
}
probe() {
    local env
    env=$(grub-editenv list)
    grep -qw "systemd.unit=myce-trial.service" /proc/cmdline || fail "Outside trial boot"
    [[ -e $state/candidate ]] || fail "Trial already attempted"
    if grep -Eq "^next_entry=." <<<"$env"; then fail "One-time boot not consumed"; fi
    umask 077
    publish "$state/result" <<<"kernel trial failed: inspect journalctl -b -1 -u myce-trial"
    if [[ $(uname -r) == "$(cat "$state/candidate")" ]] &&
        ip route show default | grep -q . &&
        inventory >"$state/observed" && cmp -s "$state/devices" "$state/observed"; then
        publish "$state/result" <<<"kernel trial passed local checks; verify remote access and compute before promotion"
    fi
    cat "$state/result"
    rm -f "$state/candidate"
    sync -f "$state"

}
# A clean shutdown retires the marker. An unexpected boot leaves the
# previous boot ID intact until an administrator explicitly re-arms it.
arm() {
    if [[ -e $state/armed && $(cat "$state/armed") != "$boot" ]]; then
        problems+=("unclean boot: review journalctl -b -1 then rerun myce dedicate")
        return
    fi
    if [[ ! -e $state/armed ]]; then
        publish "$state/armed" <<<"$boot"
        sync -f "$state"
    fi
    if [[ $(sysctl -n kernel.panic) != 10 ]]; then
        sysctl -q -w kernel.panic=10
        [[ $(sysctl -n kernel.panic) == 10 ]] || fail "Cannot enable panic recovery"
    fi
}
check() {
    local target wd
    finish_trial check
    problems=()
    headless
    arm
    for target in "${targets[@]}"; do
        if [[ $(systemctl is-enabled "$target") != masked ]]; then
            systemctl mask "$target"
            [[ $(systemctl is-enabled "$target") == masked ]] || fail "Cannot mask $target"
        fi
    done
    if ! cmp -s "$apt" - <<<"$policy"; then publish "$apt" <<<"$policy"; fi
    [[ $(apt-config shell A APT::Periodic::Unattended-Upgrade B Unattended-Upgrade::Automatic-Reboot) == "A='0'
B='false'" ]] || problems+=("conflicting automatic APT policy")
    if [[ -f $state/result ]]; then problems+=("$(cat "$state/result")"); fi
    ssh_ready || problems+=("SSH boot service needs repair")
    worker_ready || problems+=("check worker service and user lingering")
    wd=$(systemctl show -p RuntimeWatchdogUSec --value)
    if [[ -z $wd || $wd == 0 || ! -e /sys/class/watchdog/watchdog0/state ||
          $(cat /sys/class/watchdog/watchdog0/identity) == "Software Watchdog" ||
          $(cat /sys/class/watchdog/watchdog0/state) != active ]]; then
        problems+=("hardware watchdog unverified: qualify under load before enabling")
    fi
    [[ ! -e /run/reboot-required ]] || problems+=("restart pending: drain before maintenance")
    if [[ ${#problems[@]} == 0 ]]; then echo current; else printf '%s\n' "${problems[@]}"; fi | publish "$state/status"
    cat "$state/status"
}
if [[ $1 == install ]]; then
    headless
    owner=${SUDO_USER:?Run as the worker account through sudo}
    ssh_ready && worker_ready || fail "Enable SSH, user lingering and the worker service first"
    if [[ ! -e $state/original ]]; then
        for path in "$apt" "$units"/myce-{care.timer,care.service,panic.service}; do
            [[ ! -e $path && ! -L $path ]] || fail "Already exists: $path"
        done
        install -d -m 0755 "$state"
        panic=$(sysctl -n kernel.panic)
        original=("$id $owner $panic")
        for target in "${targets[@]}"; do
            case $(systemctl is-enabled "$target") in
                masked) ;;
                static) original+=("$target") ;;
                *) fail "Unexpected state for $target" ;;
            esac
        done
        printf '%s\n' "${original[@]}" | publish "$state/original"
        sync -f "$state"
    fi
fi
[[ -f $state/original ]] || fail "No dedication record"
read -r machine owner panic <"$state/original"
[[ $machine == "$id" ]] || fail "Different machine"
case $1 in
    stage)
        [[ $owner == "$SUDO_USER" ]] || fail "Wrong worker account"
        cmp -s "$state/helper" - <<<"$BASH_EXECUTION_STRING" || fail "Rerun myce dedicate to refresh the helper"
        headless
        stage "$2" ;;
    probe) probe ;;
    install)
        [[ $owner == "$SUDO_USER" ]] || fail "Another worker owns this installation"
        if [[ ! -e $state/menu ]]; then rm -f "$state/result"; fi
        publish "$state/helper" <<<"$BASH_EXECUTION_STRING"
        publish "$units/myce-panic.service" <<UNIT
[Unit]
Description=Arm one panic restart per clean boot
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash $state/helper start
ExecStop=/bin/bash $state/helper stop
[Install]
WantedBy=multi-user.target
UNIT
        publish "$units/myce-care.service" <<UNIT
[Unit]
Description=Check dedicated worker settings
After=myce-panic.service network.target
[Service]
Type=oneshot
ExecStart=/bin/bash $state/helper check
[Install]
WantedBy=multi-user.target
UNIT
        publish "$units/myce-care.timer" <<'UNIT'
[Timer]
OnActiveSec=5min
OnUnitActiveSec=5min
[Install]
WantedBy=timers.target
UNIT
        systemctl daemon-reload
        systemctl enable myce-panic.service myce-care.timer myce-care.service
        publish "$state/armed" <<<"$boot"
        sync -f "$state"
        flock -u 9
        systemctl start myce-panic.service myce-care.timer
        systemctl start myce-care.service
        cat "$state/status"
        echo "Verify firmware starts on AC return. Schedule drained system, GPU and firmware updates."
        ;;
    start) problems=(); arm ;;
    stop)
        if [[ -e $state/armed && $(cat "$state/armed") == "$boot" ]]; then
            sysctl -q -w "kernel.panic=$panic"
            rm -f "$state/armed"
        fi ;;
    check)
        trap 'if [[ $? != 0 ]]; then echo "machine check failed: inspect journalctl -u myce-care" | publish "$state/status"; fi' EXIT
        check ;;
    undo)
        finish_trial undo
        systemctl disable myce-care.timer myce-panic.service myce-care.service
        systemctl stop myce-care.timer
        flock -u 9
        systemctl stop myce-panic.service
        flock -n 9 || fail "Check running, retry undo"
        while read -r target; do systemctl unmask "$target"; done < <(tail -n +2 "$state/original")
        rm -f "$apt" "$units"/myce-{care.timer,care.service,panic.service}
        systemctl daemon-reload
        rm -f "$state"/{helper,armed,status,original,result,devices}
        rmdir "$state" ;;
    *) fail "Unknown action" ;;
esac
