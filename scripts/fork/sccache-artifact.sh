#!/usr/bin/env bash
# Carries the local disk cache of sccache from one workflow run to the next as an artifact.
#
# The cache of GitHub Actions (`actions/cache`, or the `gha` backend of sccache) is scoped to a
# branch: a run reads only what was saved on its own branch or on the default branch. The fork
# runs its workflows on a new branch each time (`validate/<name>`, `check/<name>`, the branch of
# each image), so such a cache would start cold on every run and would fill the 10 GB of the
# repository with one copy per branch. An artifact can be read by any later run of the
# repository, whatever its branch, and does not count against that limit.
#
# Usage:
#   sccache-artifact.sh setup                     sets SCCACHE_DIR (under RUNNER_TEMP) and
#                                                 RUSTC_WRAPPER for the next steps of the job
#   sccache-artifact.sh restore <name> [<name>..] extracts into SCCACHE_DIR the newest
#                                                 artifact of the first name that has one; never
#                                                 fails: a missing cache only means a cold build
#   sccache-artifact.sh pack <tar file>           stops the sccache server (it flushes its
#                                                 writes and prints its statistics) and packs
#                                                 SCCACHE_DIR into one file for upload-artifact
#
# Environment: GH_TOKEN (a token that can read the artifacts of the repository: the job needs
# `actions: read`), GITHUB_REPOSITORY, GITHUB_API_URL, SCCACHE_DIR.
set -uo pipefail

api() {
  curl -fsSL --retry 3 -H "Authorization: Bearer $GH_TOKEN" \
    -H "Accept: application/vnd.github+json" "${GITHUB_API_URL:-https://api.github.com}/repos/$GITHUB_REPOSITORY/$1"
}

cmd_setup() {
  local dir="${RUNNER_TEMP:-/tmp}/sccache"
  mkdir -p "$dir"
  {
    echo "SCCACHE_DIR=$dir"
    echo "RUSTC_WRAPPER=sccache"
  } >>"${GITHUB_ENV:-/dev/null}"
  echo "SCCACHE_DIR=$dir"
}

cmd_restore() {
  local name found="" start=$SECONDS zip
  : "${SCCACHE_DIR:?}"
  mkdir -p "$SCCACHE_DIR"
  for name in "$@"; do
    # Newest first; expired artifacts can no longer be downloaded.
    found=$(api "actions/artifacts?name=$name&per_page=20" | python3 -I -c '
import json, sys
# Only artifacts uploaded by runs of a branch of this repository: in a public repository, a pull
# request from a fork runs its own workflow files and could upload an artifact of the same name
# holding forged compiler outputs.
arts = [
    a for a in json.load(sys.stdin).get("artifacts", [])
    if not a["expired"]
    and (a.get("workflow_run") or {}).get("head_repository_id") is not None
    and a["workflow_run"]["head_repository_id"] == a["workflow_run"].get("repository_id")
]
arts.sort(key=lambda a: a["created_at"], reverse=True)
if arts:
    a = arts[0]
    run = a.get("workflow_run") or {}
    print(a["id"], a["size_in_bytes"], run.get("id"), run.get("head_branch"), (run.get("head_sha") or "")[:10], a["created_at"])
') || found=""
    [[ -n "$found" ]] && break
    echo "no artifact named $name"
  done
  if [[ -z "$found" ]]; then
    echo "::notice::no sccache artifact found: cold build"
    return 0
  fi
  read -r id size run branch sha created <<<"$found"
  echo "restoring $name: artifact $id, $((size / 1048576)) MiB, run $run on $branch ($sha), $created"
  zip="${RUNNER_TEMP:-/tmp}/sccache-restore.zip"
  if ! api "actions/artifacts/$id/zip" >"$zip"; then
    echo "::warning::download of the sccache artifact failed: cold build"
    rm -f "$zip"
    return 0
  fi
  if ! unzip -p "$zip" sccache.tar | tar -x -C "$SCCACHE_DIR"; then
    echo "::warning::extraction of the sccache artifact failed: cold build"
    rm -rf "$zip" "${SCCACHE_DIR:?}"/*
    return 0
  fi
  rm -f "$zip"
  echo "restored $(du -sh "$SCCACHE_DIR" | cut -f1) in $((SECONDS - start)) s"
}

cmd_pack() {
  local out=${1:?tar file}
  : "${SCCACHE_DIR:?}"
  sccache --stop-server || true
  tar -cf "$out" -C "$SCCACHE_DIR" .
  echo "packed $(du -sh "$out" | cut -f1) into $out"
}

case "${1:-}" in
  setup) cmd_setup ;;
  restore) shift; cmd_restore "$@" ;;
  pack) shift; cmd_pack "$@" ;;
  *) sed -n '2,24p' "$0"; exit 2 ;;
esac
