#!/usr/bin/env bash
# check.sh: gofmt, go vet, the unit tests (a short simulation with the race
# detector, the whole one without), the tests over real Yggdrasil nodes and
# the builds for the other systems, side by side.
set -u
cd "$(dirname "$0")/.."
export PATH=/opt/homebrew/bin:$PATH
[ -z "$(gofmt -l .)" ] || { echo "gofmt: $(gofmt -l .)"; exit 1; }
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
go test -race -c -o "$out/race" . && go test -c -o "$out/test" . || exit 1
names=() pids=()
part() { # name, then the command
	names+=("$1")
	(s=$SECONDS; "${@:2}" >"$out/$1.log" 2>&1; r=$?; echo "$1: $((SECONDS - s)) s"; exit $r) &
	pids+=($!)
}
part vet go vet ./...
part race-simulation "$out/race" -test.short -test.run '^TestAnyOrder$' -test.timeout 10m
part race-unit-1 "$out/race" -test.short -test.run '^Test[A-J]' -test.skip '^TestAnyOrder$' -test.timeout 10m
part race-unit-2 "$out/race" -test.short -test.run '^Test[^A-J]' -test.timeout 10m
part simulation "$out/test" -test.run '^TestAnyOrder$' -test.timeout 10m
part unit "$out/test" -test.skip '^TestAnyOrder$' -test.timeout 10m
part kv go test ./kv
part kv-race go test -race -short ./kv ./sourcetest
part text go test -race -short ./text
part text-long go test ./text
part folder go test ./folder
part folder-race go test -race -short ./folder
part cases go test -skip 'Conflict|Answers|DeletedAndChanged' ./cases
part cases-conflicts go test -run 'Conflict|Answers|DeletedAndChanged' ./cases
part cases-race go test -race -run 'Live|CutOff$/folder-database|TestConflictResolver/both/changed_on|Document|ThreeAtOnce' ./cases
part disk go test -race ./internal/...
part watch bash -c 'cd folder/watch && go vet . && go test -race . && for o in linux windows; do GOOS=$o go build . || exit 1; done'
part yggdrasil go -C yggtest test -count=1 ./...
part builds bash -c 'for t in darwin/arm64 linux/amd64 linux/arm windows/amd64 android/arm64 plan9/amd64; do
	CGO_ENABLED=0 GOOS=${t%/*} GOARCH=${t#*/} go build ./... || { echo "$t"; exit 1; }; done
	sdk=$(xcrun --sdk iphoneos --show-sdk-path 2>/dev/null) || exit 0 # no Xcode here
	CC="$(xcrun --sdk iphoneos -f clang) -arch arm64 -isysroot $sdk" CGO_ENABLED=1 GOOS=ios GOARCH=arm64 go build . || { echo ios; exit 1; }'
failed=0
for i in "${!pids[@]}"; do
	wait "${pids[$i]}" || { echo "✗ ${names[$i]}:"; grep -vE '^\s+/|^\s+--- PASS' "$out/${names[$i]}.log" | head -40; failed=1; }
done
[ $failed -eq 0 ] && echo "ok: fmt, vet, tests, race, yggdrasil; darwin, ios, linux, windows, android, plan9"
exit $failed
