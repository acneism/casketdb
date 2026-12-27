#!/usr/bin/env bash
set -euo pipefail

export CGO_ENABLED=0 LC_ALL=C
revision=$(git rev-parse HEAD)
short=${revision:0:12}
version=$(awk -F'"' '/^[[:space:]]*Version[[:space:]]*=/ {print $2}' internal/server/server.go)
test -n "$version"
version+="+nightly.$short"
module=$(go list -m)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "${1:?supply a new output directory}"
out=$(cd "$1" && pwd)

go mod download
go mod verify
mkdir -p "$work/licenses/go"
cp "$(go env GOROOT)/LICENSE" "$work/licenses/go/"
go list -deps -f '{{if and .Module (not .Module.Main)}}{{.Module.Path}} {{.Module.Dir}}{{end}}' ./cmd/casketdb | sort -u > "$work/deps"
while read -r dep dir; do
  mkdir -p "$work/licenses/$dep"
  cp -R "$dir"/LICENSE* "$work/licenses/$dep/"
  if [[ -f "$dir/NOTICE" ]]; then
    cp "$dir/NOTICE" "$work/licenses/$dep/"
  fi
done < "$work/deps"
# Go's module cache can leave nested license directories read-only in every copy.
chmod -R u+w "$work/licenses"

for os in windows linux darwin; do
  for arch in amd64 arm64; do
    name="casketdb-nightly-$short-${os/darwin/macos}-$arch"
    binary=casketdb
    if [[ "$os" == windows ]]; then binary+=.exe; fi
    echo "Building $name"
    mkdir "$work/$name"
    GOOS="$os" GOARCH="$arch" go build -mod=readonly -trimpath -buildvcs=true \
      -ldflags "-s -w -X $module/internal/server.Version=$version" \
      -o "$work/$name/$binary" ./cmd/casketdb
    cp -R LICENSE NOTICE "$work/licenses" "$work/$name/"
    printf 'CasketDB %s\nCommit: %s\nTarget: %s/%s\n' "$version" "$revision" "$os" "$arch" > "$work/$name/BUILD.txt"
    if [[ "$os" == windows ]]; then
      (cd "$work" && zip -q -X -r "$out/$name.zip" "$name")
    else
      tar -cf "$work/$name.tar" -C "$work" --exclude="$name/$binary" "$name"
      tar --mode=0755 -rf "$work/$name.tar" -C "$work" "$name/$binary"
      gzip -n -c "$work/$name.tar" > "$out/$name.tar.gz"
    fi
  done
done

(cd "$out" && sha256sum -b *.tar.gz *.zip > SHA256SUMS)
