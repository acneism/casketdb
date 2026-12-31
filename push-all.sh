#!/usr/bin/env bash
set -euo pipefail

if [[ $# -gt 1 || ( $# -eq 1 && $1 != --dry-run ) ]]; then
  echo 'Usage: bash push-all.sh [--dry-run]' >&2
  exit 2
fi

cd -- "$(dirname -- "$0")"
if ! ref=$(git symbolic-ref --quiet HEAD); then
  echo 'Check out a branch before pushing.' >&2
  exit 1
fi
commit=$(git rev-parse --verify "$ref^{commit}")
remotes=(origin tangled bitbucket)
for remote in "${remotes[@]}"; do
  git remote get-url --push "$remote" >/dev/null
done

push_one() {
  local remote=$1
  shift
  git push --no-follow-tags "$@" "$remote" "$commit:$ref" 2>&1 | sed "s/^/[$remote] /"
}

printf '%s %s %s\n' "${1:-push}" "${ref#refs/heads/}" "$commit"
pids=()
for remote in "${remotes[@]}"; do
  push_one "$remote" "$@" &
  pids+=("$!")
done

status=0
for i in "${!remotes[@]}"; do
  if wait "${pids[i]}"; then
    printf '[%s] OK\n' "${remotes[i]}"
  else
    printf '[%s] FAILED\n' "${remotes[i]}" >&2
    status=1
  fi
done
exit "$status"
