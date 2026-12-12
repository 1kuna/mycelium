# Sourced after selecting the shared Go caches. Nested dev workers hide
# installed state under HOME, which can also contain the outer job's
# toolchain and fixture directories. Give each test run its own home.
scratch=$(mktemp -d "${TMPDIR:-/tmp}/myce-gate.XXXXXXXX")
trap 'rm -rf -- "$scratch"' EXIT

isolate_test_home() {
  local shared_modules
  shared_modules=$(go env GOMODCACHE)
  mkdir -p "$scratch"/{home,tmp,gopath}
  export HOME="$scratch/home" USERPROFILE="$scratch/home" TMPDIR="$scratch/tmp"
  export XDG_CONFIG_HOME="$HOME/.config" XDG_CACHE_HOME="$HOME/.cache" XDG_DATA_HOME="$HOME/.local/share"
  export GOMODCACHE="$shared_modules" GOPATH="$scratch/gopath"
}
