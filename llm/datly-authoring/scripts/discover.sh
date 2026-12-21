#!/usr/bin/env bash
set -euo pipefail

repo="${1:-${DATLY_V1_REPO:-}}"
requested_ref="${2:-${DATLY_V1_REF:-}}"

if [[ -z "$repo" ]]; then
  gopath="$(go env GOPATH 2>/dev/null || true)"
  if [[ -n "$gopath" ]]; then
    candidate="${gopath%%:*}/src/github.com/viant/datly"
    if [[ -d "$candidate/.git" ]]; then
      repo="$candidate"
    fi
  fi
fi

if [[ -z "$repo" || ! -d "$repo/.git" ]]; then
  echo "Datly repository not found; pass its path or set DATLY_V1_REPO" >&2
  exit 1
fi

required=(
  "spec/component.go"
  "bootstrap/artifact.go"
  "transcribe/compiler.go"
  "application/generation.go"
  "llm/datly-reader/SKILL.md"
  "llm/datly-writer/SKILL.md"
  "llm/datly-custom-component/SKILL.md"
)

tree_has_v1() {
  local ref="$1"
  local path
  for path in "${required[@]}"; do
    if [[ "$ref" == "WORKTREE" ]]; then
      [[ -f "$repo/$path" ]] || return 1
    else
      git -C "$repo" cat-file -e "$ref:$path" 2>/dev/null || return 1
    fi
  done
}

ref="$requested_ref"
if [[ -z "$ref" || "$ref" == WORKTREE ]]; then
  branch="$(git -C "$repo" branch --show-current 2>/dev/null || true)"
  if [[ "$branch" == main || "$branch" == v1 ]]; then
    if tree_has_v1 WORKTREE; then
      ref=WORKTREE
    elif [[ "$ref" == WORKTREE ]]; then
      echo "worktree is not a complete Datly 1.0 tree" >&2
      exit 1
    fi
  elif [[ "$ref" == WORKTREE ]]; then
    echo "WORKTREE requires the main or v1 branch" >&2
    exit 1
  fi
  if [[ -z "$ref" ]]; then
    for candidate in origin/main main origin/v1 v1; do
      if tree_has_v1 "$candidate"; then
        ref="$candidate"
        break
      fi
    done
    if [[ -z "$ref" ]]; then
      echo "No complete Datly 1.0 tree found on main or v1 (local or origin)" >&2
      exit 1
    fi
  fi
else
  tree_has_v1 "$ref" || { echo "$ref is not a complete Datly 1.0 tree" >&2; exit 1; }
fi

echo "DATLY_V1_REPO=$repo"
echo "DATLY_V1_REF=$ref"
for skill in datly-reader datly-writer datly-custom-component; do
  echo "DATLY_V1_SKILL=llm/$skill/SKILL.md"
done
