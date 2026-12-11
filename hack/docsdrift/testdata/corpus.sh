#!/usr/bin/env bash
set -euo pipefail
tool=$1
work=$2
make_repo() {
  local dir=$1
  rm -rf "$dir"
  mkdir -p "$dir/internal/a" "$dir/docs"
  git -C "$dir" init -q
  printf 'package a\n' > "$dir/internal/a/a.go"
  printf 'package a\n' > "$dir/internal/a/old.go"
  printf '# internal/a\n\nSee `old.go` and internal/a/a.go.\n' > "$dir/docs/a.md"
  printf '# untouched\n\nmentions internal/gone/x.go from long ago\n' > "$dir/docs/b.md"
  git -C "$dir" add -A
  git -C "$dir" -c user.name=c -c user.email=c@c commit -qm base
}
make_repo "$work/good"
sed -i '' 's/`old.go`/`a.go`/' "$work/good/docs/a.md"
git -C "$work/good" rm -q internal/a/old.go
git -C "$work/good" -c user.name=c -c user.email=c@c commit -qam head
make_repo "$work/bad"
git -C "$work/bad" rm -q internal/a/old.go
git -C "$work/bad" -c user.name=c -c user.email=c@c commit -qm head
status=0
"$tool" -repo "$work/good" -base HEAD~1 -head HEAD || status=$?
echo "good=$status"
status=0
"$tool" -repo "$work/bad" -base HEAD~1 -head HEAD || status=$?
echo "bad=$status"
