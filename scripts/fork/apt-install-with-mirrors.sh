#!/usr/bin/env bash
# Installs Ubuntu packages with apt, trying a list of mirrors in turn, so that an outage of
# one mirror (even one that lasts an hour) does not fail a build. The same file is kept on
# the branches fork/ci-multiarch-image (image build) and fork/ci-validation (validation
# workflows), which must each work alone: keep both copies identical.
#
# Usage (as root):
#   apt-install-with-mirrors.sh [--rounds N] [--check COMMAND] PACKAGE...
#   apt-install-with-mirrors.sh --print-mirrors     (prints the mirrors that would be tried)
#
#   --rounds N       walk the whole mirror list up to N times (default 1), pausing
#                    APT_MIRROR_ROUND_PAUSE seconds (default 60) between rounds.
#   --check COMMAND  run with `bash -c` after a successful install; when it fails, the mirror
#                    counts as failed (reachable but stale) and the next one is tried. The
#                    mirror being tried is in $APT_MIRROR.
#
# Environment:
#   APT_MIRRORS           mirrors to try, in order, separated by spaces, commas or newlines.
#                         Each one is the root of a tree that serves every pocket (release,
#                         -updates, -security), e.g. http://azure.archive.ubuntu.com/ubuntu.
#                         Default: the list below for the architecture of dpkg.
#   APT_MIRROR_TIMEOUT    network timeout of apt in seconds (default 10).
#   APT_MIRROR_RETRIES    retries of apt per file and mirror (default 1).
#
# The sources of the system are not modified: each mirror gets its own deb822 file, which
# apt reads in place of /etc/apt/sources.list and /etc/apt/sources.list.d (other
# repositories configured on the machine are therefore ignored by this install).
#
# Integrity does not depend on the mirror: apt checks the signature of `InRelease` against
# the Ubuntu archive keyring and the hash of every index and package. Never add
# `--allow-unauthenticated` or `[trusted=yes]` here.
#
# Plain http on purpose: the base image has no CA certificates before this install, and the
# signatures above already protect the content.
set -euo pipefail

# Default lists, measured from GitHub-hosted runners (ubuntu-24.04 and ubuntu-24.04-arm) on
# 2026-12-01: each mirror served the release, -updates and -security pockets for its
# architecture in every probe; the first four of each list were up to date with the official
# archive, the others at most two hours behind. The azure.* names come first: they are the
# ones that the runner images use. archive.ubuntu.com, security.ubuntu.com and
# us.archive.ubuntu.com failed most probes that day, so the official archive comes last.
DEFAULT_MIRRORS_AMD64="
  http://azure.archive.ubuntu.com/ubuntu
  http://mirror.math.princeton.edu/pub/ubuntu
  http://mirrors.rit.edu/ubuntu
  http://mirrors.xmission.com/ubuntu
  http://de.archive.ubuntu.com/ubuntu
  http://archive.ubuntu.com/ubuntu
"
# Other architectures (arm64) live in the ports tree, which few mirrors carry. The names
# azure.ports, us.ports and de.ports.ubuntu.com resolved to the same Canonical servers, so
# only one of them is listed; ports.ubuntu.com is served by another network.
DEFAULT_MIRRORS_PORTS="
  http://azure.ports.ubuntu.com/ubuntu-ports
  http://ports.ubuntu.com/ubuntu-ports
  http://mirror.us.leaseweb.net/ubuntu-ports
  http://ftp.fau.de/ubuntu-ports
  http://mirrors.mit.edu/ubuntu-ports
  http://mirrors.dotsrc.org/ubuntu-ports
"

log() { echo "apt-mirrors: $*" >&2; }
die() { log "error: $*"; exit 1; }

rounds=1
check=
print_only=
while [[ $# -gt 0 ]]; do
  case "$1" in
    --rounds) rounds=${2:?--rounds needs a value}; shift 2 ;;
    --check) check=${2:?--check needs a command}; shift 2 ;;
    --print-mirrors) print_only=1; shift ;;
    --) shift; break ;;
    -*) die "unknown option $1" ;;
    *) break ;;
  esac
done
arch=$(dpkg --print-architecture)
if [[ -n "${APT_MIRRORS:-}" ]]; then
  list=$APT_MIRRORS
elif [[ "$arch" = amd64 || "$arch" = i386 ]]; then
  list=$DEFAULT_MIRRORS_AMD64
else
  list=$DEFAULT_MIRRORS_PORTS
fi
read -r -a mirrors <<< "$(echo "$list" | tr ',\n' '  ')"
[[ ${#mirrors[@]} -gt 0 ]] || die "empty mirror list"
if [[ -n "$print_only" ]]; then
  printf '%s\n' "${mirrors[@]}"
  exit 0
fi

[[ $# -gt 0 ]] || die "no package given"
[[ $(id -u) = 0 ]] || die "must run as root"
[[ "$rounds" =~ ^[1-9][0-9]*$ ]] || die "--rounds must be a positive integer"
# shellcheck source=/dev/null
. /etc/os-release
codename=${VERSION_CODENAME:?no VERSION_CODENAME in /etc/os-release}
keyring=/usr/share/keyrings/ubuntu-archive-keyring.gpg
[[ -r "$keyring" ]] || die "missing $keyring"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/sources.list.d"

apt_opts=(
  -o "Dir::Etc::SourceList=/dev/null"
  -o "Dir::Etc::SourceParts=$work/sources.list.d"
  # Keep the lists of the repositories that this install ignores.
  -o "APT::Get::List-Cleanup=false"
  -o "Acquire::http::Timeout=${APT_MIRROR_TIMEOUT:-10}"
  -o "Acquire::https::Timeout=${APT_MIRROR_TIMEOUT:-10}"
  -o "Acquire::Retries=${APT_MIRROR_RETRIES:-1}"
)

# Removes the lists that a failed mirror may have left behind.
clean_lists() {
  local prefix
  prefix=$(echo "${1#*://}" | sed 's#/*$##; s#/#_#g')
  rm -f /var/lib/apt/lists/"${prefix}"_* /var/lib/apt/lists/partial/"${prefix}"_*
}

try_mirror() {
  local mirror=$1 out
  shift
  cat > "$work/sources.list.d/ubuntu.sources" <<EOF
Types: deb
URIs: $mirror
Suites: $codename $codename-updates $codename-security
Components: main restricted universe multiverse
Signed-By: $keyring
EOF
  log "trying $mirror ($arch, $codename)"
  # By default `apt-get update` exits with 0 when an index cannot be fetched: `--error-on=any`
  # and the check of the output make any failed fetch a failure.
  if ! out=$(apt-get "${apt_opts[@]}" update --error-on=any 2>&1); then
    echo "$out" | grep -E '^(Err|W|E):' >&2 || true
    log "update failed on $mirror"
    return 1
  fi
  if echo "$out" | grep -qE '^(Err:|W: Failed|W: Some index|E: )'; then
    echo "$out" | grep -E '^(Err|W|E):' >&2 || true
    log "update incomplete on $mirror"
    return 1
  fi
  if ! DEBIAN_FRONTEND=noninteractive apt-get "${apt_opts[@]}" -y install --no-install-recommends "$@"; then
    log "install failed from $mirror"
    return 1
  fi
  if [[ -n "$check" ]] && ! APT_MIRROR=$mirror bash -c "$check"; then
    log "check failed after the install from $mirror (stale mirror?)"
    return 1
  fi
}

tried=()
for ((round = 1; round <= rounds; round++)); do
  for mirror in "${mirrors[@]}"; do
    start=$SECONDS
    if try_mirror "$mirror" "$@"; then
      log "installed from $mirror in $((SECONDS - start)) s"
      exit 0
    fi
    log "gave up on $mirror after $((SECONDS - start)) s"
    ((round > 1)) || tried+=("$mirror")
    clean_lists "$mirror"
  done
  if ((round < rounds)); then
    log "every mirror failed in round $round of $rounds, next round in ${APT_MIRROR_ROUND_PAUSE:-60} s"
    sleep "${APT_MIRROR_ROUND_PAUSE:-60}"
  fi
done
die "could not install '$*' for $arch: every mirror failed ($rounds round(s)): ${tried[*]}"
