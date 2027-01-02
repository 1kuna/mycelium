#!/bin/bash
# Run once as root with a verified release binary. Repeating the same command
# reuses the existing records, including after an interrupted import.
set -euo pipefail

fail() { echo "mycelium job pool: $*" >&2; exit 1; }

[[ "$(uname -s)" == Darwin && "$EUID" == 0 ]] || fail "run as root on macOS"
requirement='anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists and identifier "io.github.1kuna.mycelium"'
support='/Library/Application Support/Mycelium'
roster="$support/job-pool"

verify_release() {
    /usr/bin/codesign --verify --strict "-R=$requirement" "$1"
}

# Hold the same flock as the Go rotation helper across the check and rename.
publish_verified_helper() {
    /usr/bin/perl -MJSON::PP -MFcntl=:flock,:DEFAULT -e '
        my ($support, $helper) = @ARGV;
        my $ledger = "$support/job-retirements";
        sysopen(my $lock, "$ledger.lock", O_RDWR | O_CREAT, 0600) or die "open rotation lock: $!\n";
        flock($lock, LOCK_EX | LOCK_NB) or die "macOS job rotation is running. Drain the worker and retry with its current helper.\n";
        if (-e $ledger) {
            open(my $fh, "<", $ledger) or die "read macOS job rotation: $!\n";
            local $/;
            my $state = decode_json(<$fh>);
            die "macOS job rotation is pending. Drain the worker and let its current helper finish the rotation before replacing it.\n"
                if defined $state->{Pending};
        }
        rename($helper, "$support/job-helper") or die "publish macOS job helper: $!\n";
    ' "$support" "$1"
}

if [[ "$#" -eq 2 && "$1" == --publish-verified-helper ]]; then
    verify_release "$2"
    publish_verified_helper "$2"
    exit 0
fi

# Keep the host's existing scheduler permissions for every other user.
deny_scheduled_work() {
    local kind=$1 name=$2 allow="/var/at/$1.allow" deny="/var/at/$1.deny" status
    [[ ! -L "$allow" && ! -L "$deny" ]] || fail "unexpected $kind policy symlink"
    if [[ -e "$allow" ]]; then
        [[ -f "$allow" ]] || fail "unexpected $kind allow file"
        status=0
        /usr/bin/grep -Fqx "$name" "$allow" || status=$?
        [[ "$status" -eq 1 ]] || fail "cannot exclude $name from the $kind allow list"
    elif [[ "$kind" == cron || -e "$deny" ]]; then
        if [[ -e "$deny" ]]; then
            [[ -f "$deny" ]] || fail "unexpected $kind deny file"
            # at ignores an unterminated final entry even if grep matches it.
            if [[ "$kind" == at && -s "$deny" ]]; then
                status=$(/usr/bin/tail -c 1 "$deny" | /usr/bin/wc -l)
                [[ "$status" -eq 1 ]] || fail "unterminated at deny entry"
            fi
            status=0
            /usr/bin/grep -Fqx "$name" "$deny" || status=$?
            [[ "$status" -le 1 ]] || fail "cannot read the $kind deny list"
            [[ "$status" -ne 0 ]] || return 0
        fi
        printf '\n%s\n' "$name" >> "$deny"
    fi
}

# The worker's LaunchAgent cannot access /var/at without a privacy prompt.
# Pre-deny two alternating names per roster position from the administrator's
# installer. The root helper reads only this list during rotations.
provision_scheduler_policy() (
    local slots=$1 policy name slot suffix
    [[ "$slots" =~ ^[1-9][0-9]*$ ]] || fail "invalid scheduler policy slot count"
    if [[ -e "$support/job-retirements" && "$(/usr/bin/plutil -type Pending "$support/job-retirements")" != '(any)' ]]; then
        fail "macOS job rotation is pending. Drain the worker and let its current helper finish the rotation before replacing it."
    fi
    policy=$(/usr/bin/mktemp "$support/.job-scheduler-policy.XXXXXX")
    trap '/bin/rm -f -- "$policy"' EXIT
    for ((slot=1; slot<=slots; slot++)); do
        for suffix in a b; do
            printf '_myce_job_rotate_%s_%s\n' "$slot" "$suffix" >> "$policy"
        done
    done
    while IFS= read -r name; do
        [[ ! -e "/var/at/tabs/$name" ]] || fail "$name still has a crontab"
        deny_scheduled_work cron "$name"
        deny_scheduled_work at "$name"
    done < "$policy"
    /usr/sbin/chown root:wheel "$policy"
    /bin/chmod 0644 "$policy"
    /bin/mv -f "$policy" "$support/job-scheduler-policy"
)

# Existing supervisors can use either helper during a rolling release.
# Refresh the scheduler policy and binary without changing accounts, leases
# or processes.
if [[ "$#" -eq 2 && "$1" == --refresh-helper ]]; then
    [[ -d "$support" && ! -L "$support" && -O "$support" && -f "$roster" ]] ||
        fail "plain-job pool is not provisioned"
    (( (8#$(/usr/bin/stat -f %Lp "$support") & 022) == 0 )) ||
        fail "plain-job pool directory is writable by other users"
    helper=$(/usr/bin/mktemp "$support/.job-helper.XXXXXX")
    trap '/bin/rm -f -- "$helper"' EXIT
    /usr/bin/install -o root -g wheel -m 0755 "$2" "$helper"
    verify_release "$helper"
    provision_scheduler_policy "$(/usr/bin/wc -l < "$roster" | /usr/bin/tr -d '[:space:]')"
    publish_verified_helper "$helper"
    exit 0
fi

[[ "$#" -eq 3 ]] || fail "pass RELEASE_BINARY WORKER_USER SLOT_COUNT or --refresh-helper RELEASE_BINARY"
release=$1 worker=$2 slots=$3
[[ "$slots" =~ ^[1-9][0-9]*$ ]] || fail "invalid slot count"
[[ "$(id -u "$worker")" != 0 ]] || fail "the worker runs as a non-root user"
verify_release "$release"
group=_mycelium_jobs
/usr/bin/install -d -o root -g wheel -m 0755 "$support"
if ! /usr/bin/dscl . -read "/Groups/$group" PrimaryGroupID >/dev/null 2>&1; then
    /usr/sbin/dseditgroup -o create "$group"
fi
gid=$(/usr/bin/dscl . -read "/Groups/$group" PrimaryGroupID | /usr/bin/awk '{print $2}')

# Prepare the roster in the same directory so publication is atomic.
staged=$(/usr/bin/mktemp "$support/.job-pool.XXXXXX")
import=$(/usr/bin/mktemp /private/var/tmp/myce-job-import.XXXXXX)
helper=$(/usr/bin/mktemp "$support/.job-helper.XXXXXX")
trap '/bin/rm -f -- "$staged" "$import" "$helper"' EXIT
/usr/bin/install -o root -g wheel -m 0755 "$release" "$helper"
existing_roster=false
if [[ -e "$roster" ]]; then
    existing_roster=true
    [[ "$(/usr/bin/wc -l < "$roster")" -eq "$slots" ]] ||
        fail "drain the worker before changing the roster size"
    /bin/cat "$roster" > "$staged"
else
    [[ ! -e "$support/job-retirements" ]] || fail "restore the roster that belongs to the retirement ledger"
    if [[ -e "$support/job-leases" || -L "$support/job-leases" ]]; then
        [[ -d "$support/job-leases" && ! -L "$support/job-leases" ]] || fail "invalid job lease directory"
        prior_lease=$(/usr/bin/find "$support/job-leases" -mindepth 1 -maxdepth 1 -print -quit)
        [[ -z "$prior_lease" ]] || fail "restore the roster that belongs to the installed lease state"
    fi
    for ((i=1; i<=slots; i++)); do
        name="_myce_job_slot_$i"
        if ! /usr/bin/dscl . -read "/Users/$name" UniqueID >/dev/null 2>&1; then
            random=$(/usr/bin/openssl rand -hex 4)
            uid=$(( (16#$random & ((1<<30)-1)) | (1<<30) ))
            {
                echo '0x0A 0x5C 0x3A 0x2C dsRecTypeStandard:Users 8 dsAttrTypeStandard:RecordName dsAttrTypeStandard:Password dsAttrTypeStandard:UniqueID dsAttrTypeStandard:PrimaryGroupID dsAttrTypeStandard:RealName dsAttrTypeStandard:NFSHomeDirectory dsAttrTypeStandard:UserShell dsAttrTypeNative:IsHidden'
                printf '%s:*:%s:%s:%s:/var/empty:/usr/bin/false:1\n' "$name" "$uid" "$gid" "$name"
            } > "$import"
            /usr/bin/dsimport "$import" /Local/Default I
            [[ "$(/usr/bin/id -u "$name")" == "$uid" ]] || fail "imported UID differs"
        fi
        /usr/bin/id -u "$name" >> "$staged"
    done
fi
[[ "$(/usr/bin/sort -u "$staged" | /usr/bin/wc -l)" -eq "$slots" ]] ||
    fail "duplicate UID in the job roster"

while IFS= read -r uid; do
    name=$(/usr/bin/id -un "$uid")
    [[ "$name" =~ ^_myce_job_(slot_[1-9][0-9]*|rotate_[1-9][0-9]*_[ab])$ && "$(/usr/bin/id -g "$name")" == "$gid" ]] ||
        fail "UID $uid does not belong to the job group"
    root="/Users/$name"
    [[ "$(/usr/bin/dscl . -read "$root" NFSHomeDirectory)" == 'NFSHomeDirectory: /var/empty' &&
       "$(/usr/bin/dscl . -read "$root" UserShell)" == 'UserShell: /usr/bin/false' ]] ||
        fail "$name must be a locked job account"
    authority=$(/usr/bin/dscl . -read "$root" AuthenticationAuthority 2>&1)
    if [[ "$authority" != 'No such key: AuthenticationAuthority' ]] ||
        /usr/bin/id -Gn "$name" | /usr/bin/tr ' ' '\n' | /usr/bin/grep -qx admin; then
        fail "$name has login or administrator access"
    fi
    if /bin/ps -axo ruid= | /usr/bin/awk -v uid="$uid" '$1 == uid { found=1 } END { exit !found }'; then
        fail "job account $name still has processes"
    fi
    [[ ! -e "/var/at/tabs/$name" ]] || fail "$name still has a crontab"
    [[ -z "$(/usr/bin/find -x /var/at/jobs -maxdepth 1 -user "$name" -print -quit)" ]] ||
        fail "$name still has at jobs"
    deny_scheduled_work cron "$name"
    deny_scheduled_work at "$name"
done < "$staged"
provision_scheduler_policy "$slots"

/usr/bin/install -d -o "$worker" -g wheel -m 0700 "$support/job-leases"
/usr/sbin/chown root:wheel "$staged"
/bin/chmod 0644 "$staged"
publish_verified_helper "$helper"
# An installed helper can rotate a slot while a repeat install is running.
# Never replace that roster with the older snapshot used above for validation.
if ! $existing_roster; then
    # These locked accounts have never been leased. Publish their first roster
    # without running retirement, which requires existing slot custody.
    /bin/mv -f "$staged" "$roster"
fi
echo "Provisioned $slots locked plain-job accounts."
