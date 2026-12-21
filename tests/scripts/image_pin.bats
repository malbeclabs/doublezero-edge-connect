#!/usr/bin/env bats
#
# The installers run the bridge with host networking, NET_ADMIN and the host's keypair, so what
# image they run must not be decided by whoever can move a registry tag. connect.sh pulls and runs
# a digest committed in the script; every installer runs a tag by the digest it resolved to.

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

pulled() { sed -n 's/^docker pull -q //p' "$DOCKER_LOG"; }
ran()    { grep '^docker run ' "$DOCKER_LOG" | awk '{ print $NF }'; }

@test "connect.sh pins a well-formed mainnet-beta digest" {
  local pinned
  pinned="$(sed -n 's/^DZ_IMAGE_PINNED="\(.*\)"$/\1/p' "$SCRIPTS_DIR/connect.sh")"
  [[ "$pinned" =~ ^ghcr\.io/malbeclabs/doublezero-edge-connect@sha256:[0-9a-f]{64}$ ]] \
    || { echo "# DZ_IMAGE_PINNED is '$pinned'"; false; }
}

@test "connect.sh pulls and runs its pinned digest, never a tag" {
  local pinned
  pinned="$(sed -n 's/^DZ_IMAGE_PINNED="\(.*\)"$/\1/p' "$SCRIPTS_DIR/connect.sh")"
  unset DZ_IMAGE
  # A moved tag must not matter: even if the host reports digests for other images, the pin wins.
  export DZ_TEST_REPO_DIGESTS="ghcr.io/malbeclabs/doublezero-edge-connect@$B_DIGEST"
  run_installer connect
  [ "$(pulled)" = "$pinned" ] || { echo "# pulled '$(pulled)', want '$pinned'"; false; }
  [ "$(ran)" = "$pinned" ] || { echo "# ran '$(ran)', want '$pinned'"; false; }
  ! grep -q 'DZ_IMAGE' "$BATS_TEST_TMPDIR/connect.out" || { echo "# warned about an override nobody set"; false; }
}

@test "a tag default runs by the digest it resolved to (testnet, devnet)" {
  for s in connect-testnet connect-devnet; do
    local env="${s#connect-}" want
    want="ghcr.io/malbeclabs/doublezero-edge-connect-${env}@$A_DIGEST"
    # Another repo's digest comes first: only the pulled repo's own counts.
    export DZ_TEST_REPO_DIGESTS="ghcr.io/malbeclabs/other@$B_DIGEST"$'\n'"$want"
    run_installer "$s"
    [ "$(pulled)" = "ghcr.io/malbeclabs/doublezero-edge-connect-${env}:latest" ] \
      || { echo "# $s pulled '$(pulled)'"; false; }
    [ "$(ran)" = "$want" ] || { echo "# $s ran '$(ran)', want '$want'"; false; }
  done
}

@test "a DZ_IMAGE tag override runs by its digest, and connect.sh says it is unchecked" {
  for s in "${SCRIPTS[@]}"; do
    export DZ_IMAGE="localhost:5000/edge:dev"
    export DZ_TEST_REPO_DIGESTS="localhost:5000/edge@$A_DIGEST"
    run_installer "$s"
    [ "$(ran)" = "localhost:5000/edge@$A_DIGEST" ] || { echo "# $s ran '$(ran)'"; false; }
  done
  grep -q 'is a tag, not a digest' "$BATS_TEST_TMPDIR/connect.out" \
    || { echo "# connect.sh did not warn the override is unchecked"; false; }
}

@test "an image with no registry digest runs by name, with a warning (all scripts)" {
  for s in "${SCRIPTS[@]}"; do
    export DZ_IMAGE="edge-connect:dev"
    unset DZ_TEST_REPO_DIGESTS
    run_installer "$s"
    [ "$(ran)" = "edge-connect:dev" ] || { echo "# $s ran '$(ran)'"; false; }
    grep -q 'no registry digest' "$BATS_TEST_TMPDIR/$s.out" \
      || { echo "# $s did not warn"; sed 's/^/#   /' "$BATS_TEST_TMPDIR/$s.out"; false; }
  done
}

@test "a DZ_IMAGE digest override is run as given (all scripts)" {
  for s in "${SCRIPTS[@]}"; do
    export DZ_IMAGE="ghcr.io/malbeclabs/doublezero-edge-connect@$B_DIGEST"
    unset DZ_TEST_REPO_DIGESTS
    run_installer "$s"
    [ "$(pulled)" = "$DZ_IMAGE" ] && [ "$(ran)" = "$DZ_IMAGE" ] \
      || { echo "# $s pulled '$(pulled)', ran '$(ran)'"; false; }
  done
}
