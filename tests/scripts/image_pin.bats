#!/usr/bin/env bats
#
# The installers run the bridge with host networking, NET_ADMIN and the host's keypair, so what
# image they run must not be decided by whoever can move a registry tag. connect.sh pulls and runs
# a digest committed in the script; every installer runs a tag by the digest its pull reported.

load _helpers

setup() {
  STUB_BIN="$BATS_TEST_TMPDIR/bin"
  DOCKER_LOG="$BATS_TEST_TMPDIR/docker.log"
  KEYFILE="$BATS_TEST_TMPDIR/id.json"
  export DOCKER_LOG
  : >"$DOCKER_LOG"
  printf '[%s]' "$(seq -s, 64 | sed 's/[0-9]*/0/g')" >"$KEYFILE"
  make_stubs "$STUB_BIN"
}

A_DIGEST="sha256:$(printf 'a%.0s' $(seq 64))"
B_DIGEST="sha256:$(printf 'b%.0s' $(seq 64))"

# run_installer <script>: run it offline; its stderr+stdout land in $BATS_TEST_TMPDIR/<script>.out.
run_installer() {
  local out="$BATS_TEST_TMPDIR/$1.out"
  : >"$DOCKER_LOG"
  ( common_env; export DZ_INSTALL_CLI=0; bash "$SCRIPTS_DIR/$1.sh" ) >"$out" 2>&1 \
    || { echo "# $1 exited $?"; sed 's/^/#   /' "$out"; return 1; }
}

pulled() { sed -n 's/^docker pull //p' "$DOCKER_LOG"; }
ran()    { grep '^docker run ' "$DOCKER_LOG" | awk '{ print $NF }'; }
pinned() { sed -n 's/^DZ_IMAGE_PINNED="\(.*\)"$/\1/p' "$SCRIPTS_DIR/connect.sh"; }

@test "connect.sh pins a well-formed mainnet-beta digest" {
  [[ "$(pinned)" =~ ^ghcr\.io/malbeclabs/doublezero-edge-connect@sha256:[0-9a-f]{64}$ ]] \
    || { echo "# DZ_IMAGE_PINNED is '$(pinned)'"; false; }
}

@test "connect.sh pulls and runs its pinned digest, never a tag" {
  unset DZ_IMAGE
  # A digest reference is run as given, whatever the pull prints.
  export DZ_TEST_PULL_DIGEST="$B_DIGEST"
  run_installer connect
  [ "$(pulled)" = "$(pinned)" ] || { echo "# pulled '$(pulled)', want '$(pinned)'"; false; }
  [ "$(ran)" = "$(pinned)" ] || { echo "# ran '$(ran)', want '$(pinned)'"; false; }
  ! grep -q 'DZ_IMAGE' "$BATS_TEST_TMPDIR/connect.out" || { echo "# warned about an override nobody set"; false; }
}

@test "a tag default runs by the digest its pull reported (testnet, devnet)" {
  for s in connect-testnet connect-devnet; do
    local env="${s#connect-}"
    export DZ_TEST_PULL_DIGEST="$A_DIGEST"
    run_installer "$s"
    [ "$(pulled)" = "ghcr.io/malbeclabs/doublezero-edge-connect-${env}:latest" ] \
      || { echo "# $s pulled '$(pulled)'"; false; }
    [ "$(ran)" = "ghcr.io/malbeclabs/doublezero-edge-connect-${env}@$A_DIGEST" ] \
      || { echo "# $s ran '$(ran)'"; false; }
  done
}

@test "a DZ_IMAGE tag override runs by its digest, and connect.sh says it is unchecked" {
  # A registry with a port, and a shorthand Docker Hub name, which Docker reports under a longer one.
  for ref in "localhost:5000/edge:dev localhost:5000/edge" "alpine:3.22 alpine" "localhost:5000/edge localhost:5000/edge"; do
    set -- $ref
    for s in "${SCRIPTS[@]}"; do
      export DZ_IMAGE="$1" DZ_TEST_PULL_DIGEST="$A_DIGEST"
      run_installer "$s"
      [ "$(ran)" = "$2@$A_DIGEST" ] || { echo "# $s with $1 ran '$(ran)'"; false; }
    done
    grep -q 'is a tag, not a digest' "$BATS_TEST_TMPDIR/connect.out" \
      || { echo "# connect.sh did not warn that $1 is unchecked"; false; }
  done
}

@test "a pull that reports no digest runs the image by name, with a warning (all scripts)" {
  for s in "${SCRIPTS[@]}"; do
    export DZ_IMAGE="edge-connect:dev"
    unset DZ_TEST_PULL_DIGEST
    run_installer "$s"
    [ "$(ran)" = "edge-connect:dev" ] || { echo "# $s ran '$(ran)'"; false; }
    grep -q 'reported no digest' "$BATS_TEST_TMPDIR/$s.out" \
      || { echo "# $s did not warn"; sed 's/^/#   /' "$BATS_TEST_TMPDIR/$s.out"; false; }
  done
}

@test "connect.sh runs a local image by name when the pull fails" {
  export DZ_IMAGE="edge-connect:dev" DZ_TEST_PULL_FAILS=1
  run_installer connect
  [ "$(ran)" = "edge-connect:dev" ] || { echo "# ran '$(ran)'"; false; }
  grep -q 'using the local image' "$BATS_TEST_TMPDIR/connect.out" || { echo "# no fallback warning"; false; }
}

@test "testnet and devnet stop before any container when the pull fails" {
  for s in connect-testnet connect-devnet; do
    export DZ_TEST_PULL_FAILS=1
    : >"$DOCKER_LOG"
    ( common_env; export DZ_INSTALL_CLI=0; bash "$SCRIPTS_DIR/$s.sh" ) >"$BATS_TEST_TMPDIR/$s.out" 2>&1 \
      && { echo "# $s succeeded with a failed pull"; false; }
    ! grep -q '^docker run ' "$DOCKER_LOG" || { echo "# $s ran a container"; false; }
    grep -q 'Could not pull' "$BATS_TEST_TMPDIR/$s.out" || { echo "# $s gave no reason"; false; }
  done
}

@test "a DZ_IMAGE digest override is run as given, and connect.sh says so (all scripts)" {
  for s in "${SCRIPTS[@]}"; do
    export DZ_IMAGE="ghcr.io/malbeclabs/doublezero-edge-connect@$B_DIGEST" DZ_TEST_PULL_DIGEST="$A_DIGEST"
    run_installer "$s"
    [ "$(pulled)" = "$DZ_IMAGE" ] && [ "$(ran)" = "$DZ_IMAGE" ] \
      || { echo "# $s pulled '$(pulled)', ran '$(ran)'"; false; }
  done
  grep -q "overrides this installer's image" "$BATS_TEST_TMPDIR/connect.out" \
    || { echo "# connect.sh did not warn about the override"; false; }
}
