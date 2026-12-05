#!/usr/bin/env bash
# Writes one set of receipts for the Rust port into a directory, and fails unless every part of it passed:
#
#   scripts/rust_receipts.sh rust/receipts/<name>
#   scripts/rust_receipts.sh --self-test      checks only how the script treats its directory and its files
#   scripts/rust_receipts.sh --claim-probe [rounds]
#                                             only the claim of the directory: eight callers at once, 3000 rounds
#                                             unless another number is given, with the system's mkdir and with one
#                                             that reports success for a directory that is already there
#
# The directory must not exist yet: the script makes it and claims it, and so one run has it to itself. If anything
# is there, an empty directory included, the script writes nothing and exits with status 3.
#
# claimed                     one line, created with the directory: the file whose exclusive creation gives the
#                             directory to one run
# environment.txt             what the receipts were made from and with: the commit and its tree, whether the working
#                             tree was clean, whether Cargo.lock is the committed one, the machine, Go, Rust, and the
#                             version and source of the subtle crate. A line that begins NOT_RUN names something this
#                             machine is not
# rust-check.txt              cargo fmt --check, cargo clippy -D warnings and cargo test, all with --locked
# private-calls.txt           why each example that must not compile does not (scripts/rust_private_calls.py)
# crc32c-backend.txt          which CRC-32C implementation the rows went through (sse4.2, armv8-crc or table)
# differential-selftest.txt   the differential runner against its stand-in drivers
# write-deadline.txt          the self-test's lines for a driver that stops reading its input
# differential-go-go.txt      the Go driver against itself with the seam fixed, six runs, each with its status
# differential-go-rust.txt    the Go driver against the Rust driver, every trace
# conformance.txt             the conformance cases against both engines, each opening the other's stores
# tools-compare.txt           dost-repair and dost-storage of both engines on the same command lines and the same
#                             directories: exit status, both streams and the files left (scripts/cli_compare.py)
# drivers.txt                 the SHA-256 and the size of the two drivers and the four tools the comparisons ran.
#                             They are the files this run built: Go's are built into the run's own directory,
#                             Rust's are copied there from the paths cargo reports for them, and all are hashed
#                             again at the end
# still-clean.txt             checked after every other part: that the commit, its tree and Cargo.lock are what they
#                             were at the start, that the drivers still have their hashes, and that no tracked file
#                             changed and no new file appeared
# status.txt                  one line for each part: its exit status, and PASS or FAIL
#
# Every part runs whatever the parts before it did, standard error is kept beside standard output, and the script
# exits 0 only if every line of status.txt says PASS, the working tree was clean before the build and after it, no
# NOT_RUN line was written, and every file above was written whole and reads back as it was written. The digest
# of each file is taken when it is published, and at the end each file is read once more and must have that
# digest. A file that cannot be written, cannot be read back at the end, does not end with the line the script
# gave it, or is not then what was published, fails the run with status 3, whatever the parts themselves did. The
# outcome is decided from that one checked read.
# A pairing of the two engines that differs is a FAIL: while rows of the port are missing, the script fails, and
# status.txt and the two files say where.
set -u
set -o pipefail
root=$(cd "$(dirname "$0")/.." && pwd -P)
cd "$root"
out=${1:?give the directory to write the receipts into, or --self-test}
export PYTHONDONTWRITEBYTECODE=1

# claim <path>: succeeds for one caller only, the one whose receipts the directory will hold, and never for a path
# where something already is. What decides is not mkdir: a mkdir that reports success to two callers at once, as
# some do, would give two runs one directory. Any number of callers may make the directory; the claim is the file
# `claimed` inside it, which the shell creates under `set -C`, that is with O_CREAT and O_EXCL in one open, so the
# system gives it to exactly one. The file stays: a caller that saw no directory before the winner made it may come
# to the file at any later time, and must find it.
claim() {
 if [ -e "$1" ] || [ -L "$1" ]; then return 1; fi
 mkdir -p -- "$1" 2>/dev/null
 [ -d "$1" ] || return 1
 ( set -C; echo "claimed by one run of scripts/rust_receipts.sh" > "$1/claimed" ) 2>/dev/null
}
# claim_probe <rounds> <place>: in each round eight callers claim one new directory together. Prints how many
# rounds had more than one winner and how many had none, and fails unless both are 0.
claim_probe() {
 local rounds=$1 place=$2 round run won many=0 none=0
 for ((round = 1; round <= rounds; round++)); do
  mkdir -p "$place/won"
  for run in 1 2 3 4 5 6 7 8; do
   { claim "$place/raced" && : > "$place/won/$run"; } &
  done
  wait
  won=$(ls "$place/won" | wc -l | tr -d ' ')
  if [ "$won" -gt 1 ]; then many=$((many + 1)); elif [ "$won" = 0 ]; then none=$((none + 1)); fi
  rm -rf "$place/raced" "$place/won"
 done
 echo "rounds=$rounds more-than-one-winner=$many no-winner=$none"
 [ "$many" = 0 ] && [ "$none" = 0 ]
}
# The system's mkdir, by its path, and a stand-in for a mkdir that is not exclusive: one that answers as `mkdir -p`
# does, with success, whoever made the directory. The claim must not rest on mkdir at all, and the probe is run
# with both. The stand-in calls the program by its path and not through `command`: in a group that runs in the
# background, as each of the probe's callers does, the bash 3.2 of macOS replaces the caller with the program that
# `command` names, and nothing after it runs. Every caller then ended inside its mkdir and no round had a winner.
system_mkdir=$(type -P mkdir)
lenient_mkdir() {
 [ -x "$system_mkdir" ] || return 1
 mkdir() { "$system_mkdir" -p "$@"; }
}
if [ "$out" != --self-test ] && [ "$out" != --claim-probe ] && ! claim "$out"; then
 echo "rust_receipts.sh: $out cannot be made anew; nothing was written" >&2
 exit 3
fi

# What the receipts are bound to, read before anything is written, and read again by `still_clean` at the end.
identity() {
 local commit tree lock
 commit=$(git rev-parse HEAD) && tree=$(git rev-parse 'HEAD^{tree}') && lock=$(cksum < rust/Cargo.lock) || return 1
 echo "$commit $tree $lock"
}
# changed <directory>: the paths of the checkout that differ from the commit, leaving out the directory when it is
# inside the checkout. Outside it there is nothing to leave out, and git refuses a path that is not its own. The
# directory is left out by its name as it is spelled: a `*`, a `?` or a `[` in the name stands for itself, and
# does not leave out a path beside the directory that it would match as a pattern.
changed() {
 local inside
 inside=$(cd -- "$1" 2>/dev/null && pwd -P) || inside=$1
 case "$inside/" in
 "$root"/*) git status --porcelain -- . ":(exclude,literal)${inside#"$root"/}" ;;
 *) git status --porcelain ;;
 esac
}
# differing <directory>: how many paths those are. The directory is the run's own, which the claim has made and
# written `claimed` into before anything is read: counted, it would make every run inside the checkout one from a
# working tree that is not clean. Any other path that differs counts.
differing() {
 local paths
 paths=$(changed "$1") || return 1
 if [ -z "$paths" ]; then echo 0; else echo "$paths" | wc -l | tr -d ' '; fi
}
sha256() {
 local sum
 if command -v sha256sum >/dev/null 2>&1; then sum=$(sha256sum "$1") || return 1; else sum=$(shasum -a 256 "$1") || return 1; fi
 echo "${sum%% *}"
}
began=$(identity) || { echo "rust_receipts.sh: the commit, its tree or Cargo.lock cannot be read" >&2; exit 3; }
commit=${began%% *}
tree=$(git rev-parse 'HEAD^{tree}')
dirty=$(differing "$out") || { echo "rust_receipts.sh: the working tree cannot be read" >&2; exit 3; }
locked=$(git show HEAD:rust/Cargo.lock | cksum)
present=$(cksum < rust/Cargo.lock)
# A failure to write or to read back what was written. It is kept in a variable, not in a file: the directory may be
# what failed.
broken=
io() { broken="$broken
  $*"; echo "rust_receipts.sh: $*" >&2; }
work=$(mktemp -d) || { echo "rust_receipts.sh: no temporary directory" >&2; exit 3; }
trap 'rm -rf "$work"' EXIT
# put <file> <source>: writes the source into the directory under that name, by way of a file beside it, and reads
# it back. The last line of every file is "end of <file>", so a file that was cut short shows. The digest of what
# was published is kept in the run's own directory, for the check at the end. It is never the last command of a
# pipeline: what it records must stay in this shell.
put() {
 local file=$1 sum
 rm -f "$work/published/$file"
 { cat "$2" && echo "end of $file"; } > "$work/put" || { io "cannot stage $file"; return 1; }
 cp "$work/put" "$out/$file.part" && mv "$out/$file.part" "$out/$file" || { io "cannot write $out/$file"; return 1; }
 cmp -s "$work/put" "$out/$file" || { io "$out/$file does not read back as it was written"; return 1; }
 sum=$(sha256 "$work/put") && mkdir -p "$work/published" && echo "$sum" > "$work/published/$file" \
  || { io "cannot keep the digest of $file"; return 1; }
}
# as_published <file> <copy>: whether the copy has the digest the file had when it was published.
as_published() {
 local sum
 [ -s "$work/published/$1" ] || return 1
 sum=$(sha256 "$2") || return 1
 [ "$sum" = "$(cat "$work/published/$1")" ]
}
if [ "$out" = --claim-probe ]; then
 rounds=${2:-3000}; failed=0
 echo "the system's mkdir: $system_mkdir"
 claim_probe "$rounds" "$work/probe" || failed=1
 lenient_mkdir || { echo "the system's mkdir was not found"; exit 1; }
 echo "a mkdir that reports success for a directory that is there:"
 claim_probe "$rounds" "$work/probe" || failed=1
 exit $failed
fi
if [ "$out" = --self-test ]; then
 # The script's own handling of a directory that holds something, of a file it cannot write and of one that is cut
 # short, without running any part.
 out="$work/receipts"; mkdir "$out"; failed=0
 expect() { if [ "$2" = "$3" ]; then echo "ok    $1"; else echo "FAIL  $1: got $2, want $3"; failed=1; fi; }
 claim "$work/under/new"; expect "a directory that is not there yet can be claimed" "$?" 0
 claim "$work/under/new" 2>/dev/null; expect "it cannot be claimed a second time" "$?" 1
 expect "the claimed directory holds the claim and nothing else" "$(ls -A "$work/under/new")" claimed
 mkdir "$work/there"; claim "$work/there" 2>/dev/null; expect "a directory that is there is not claimed" "$?" 1
 expect "and nothing is put into it" "$(ls -A "$work/there" | wc -l | tr -d ' ')" 0
 : > "$work/file"; claim "$work/file" 2>/dev/null; expect "nor is a file" "$?" 1
 ln -s nowhere "$work/link"; claim "$work/link" 2>/dev/null; expect "nor a link that leads nowhere" "$?" 1
 expect "of eight that claim one directory together, one has it, in each of 200 rounds" \
  "$(claim_probe 200 "$work/probe")" "rounds=200 more-than-one-winner=0 no-winner=0"
 # The same when mkdir itself tells every caller that it made the directory: the claim does not rest on it. First
 # the stand-in is shown to be one: the system's mkdir refuses a directory that is there, the stand-in reports
 # success for it, and a caller in the background goes on after the stand-in, as the probe's callers must.
 "$system_mkdir" "$work/there" 2>/dev/null; expect "the system's mkdir refuses a directory that is there" "$?" 1
 (lenient_mkdir && mkdir "$work/there") 2>/dev/null; expect "the stand-in reports success for it" "$?" 0
 expect "and a caller in the background goes on after the stand-in" \
  "$(lenient_mkdir; { mkdir "$work/there" && echo went on; } & wait)" "went on"
 expect "of eight that claim one directory together with the stand-in, one has it, in each of 200 rounds" \
  "$(lenient_mkdir; claim_probe 200 "$work/probe")" "rounds=200 more-than-one-winner=0 no-winner=0"
 # The next three run the script as a caller does: it must refuse, and leave what is there as it was.
 mkdir "$work/empty"
 bash scripts/rust_receipts.sh "$work/empty" >/dev/null 2>&1; expect "an empty directory that is there is refused" "$?" 3
 expect "nothing is written into it" "$(ls -A "$work/empty")" ""
 mkdir "$work/held"; echo mine > "$work/held/.writable"
 bash scripts/rust_receipts.sh "$work/held" >/dev/null 2>&1; expect "a directory that holds a file is refused" "$?" 3
 expect "the file in it stays as it was" "$(cat "$work/held/.writable")" mine
 expect "nothing is added beside it" "$(ls -A "$work/held")" .writable
 echo mine > "$work/plain"
 bash scripts/rust_receipts.sh "$work/plain" >/dev/null 2>&1; expect "a file given as the directory is refused" "$?" 3
 expect "that file stays as it was" "$(cat "$work/plain")" mine
 echo text > "$work/text"
 put good.txt "$work/text" 2>/dev/null; expect "a file that can be written" "$?" 0
 expect "it ends with its own last line" "$(tail -n 1 "$out/good.txt")" "end of good.txt"
 expect "nothing is recorded as broken" "${#broken}" 0
 mkdir "$out/taken.txt"   # a directory where the file should go
 put taken.txt "$work/text" 2>/dev/null; expect "a file that cannot be written" "$?" 1
 [ -n "$broken" ]; expect "that is recorded as broken" "$?" 0
 broken=
 kept=$out; out="$out/gone"; put any.txt "$work/text" 2>/dev/null; expect "a directory that is not there" "$?" 1
 [ -n "$broken" ]; expect "that is recorded as broken too" "$?" 0
 out=$kept
 put none.txt "$work/no-such-source" 2>/dev/null; expect "a source that cannot be read" "$?" 1
 as_published good.txt "$out/good.txt"; expect "a file that is what was published" "$?" 0
 printf 'TEXT\nend of good.txt\n' > "$out/good.txt"
 [ "$(tail -n 1 "$out/good.txt")" = "end of good.txt" ]; expect "a file changed after it was published can still end with its last line" "$?" 0
 as_published good.txt "$out/good.txt"; expect "and it is not what was published" "$?" 1
 as_published never.txt "$out/good.txt"; expect "nor is a file that was never published" "$?" 1
 as_published taken.txt "$work/text"; expect "nor one whose publication failed" "$?" 1
 printf 'cut' > "$out/good.txt"
 [ "$(tail -n 1 "$out/good.txt" 2>/dev/null)" = "end of good.txt" ]; expect "a file cut short does not end with its last line" "$?" 1
 # The check of the working tree, for a directory inside the checkout and for one outside it.
 changed "$work/receipts" >/dev/null 2>&1; expect "a directory outside the checkout: the whole checkout is checked" "$?" 0
 inside="$root/rust/receipts/self-test.$$"
 before=$(differing "$inside")
 if claim "$inside"; then
  # What a run reads at its start, with its directory claimed and inside the checkout.
  expect "a claimed directory inside the checkout does not count as a path that differs" "$(differing "$inside")" "$before"
  : > "$inside.beside"
  expect "a new file beside it does" "$(differing "$inside")" "$((before + 1))"
  rm -f "$inside.beside"
  expect "and no longer when it is gone" "$(differing "$inside")" "$before"
  : > "$inside/x"
  expect "a directory inside the checkout shows when it is not left out" "$(git status --porcelain | grep -c "self-test.$$")" 1
  changed "$inside" >/dev/null 2>&1; expect "a directory inside the checkout: the check runs" "$?" 0
  expect "and what the directory holds is left out" "$(changed "$inside" | grep -c "self-test.$$")" 0
  rm -rf "$inside"   # made by the claim just above
 else
  expect "a directory inside the checkout can be made for the test" 1 0
 fi
 # A directory whose name is a pattern: it leaves out itself, and not the file beside it that the pattern matches.
 starred="$root/rust/receipts/self-test.$$.*"
 before=$(differing "$starred")
 if claim "$starred"; then
  expect "a claimed directory whose name is a pattern does not count" "$(differing "$starred")" "$before"
  : > "$root/rust/receipts/self-test.$$.beside"
  expect "a file beside it that the pattern matches does" "$(differing "$starred")" "$((before + 1))"
  expect "and it is the one that shows" "$(changed "$starred" | grep -c "self-test.$$.beside")" 1
  rm -f "$root/rust/receipts/self-test.$$.beside"
  rm -rf "$starred"   # made by the claim just above; quoted, the name is not a pattern to the shell
 else
  expect "a directory whose name is a pattern can be made for the test" 1 0
 fi
 # A driver that cannot be hashed is a failure, not an empty hash.
 sha256 "$work/no-such-driver" >/dev/null 2>&1; expect "a file that cannot be hashed" "$?" 1
 expect "a file that can" "$(sha256 "$work/text")" "$(printf 'text\n' | { if command -v sha256sum >/dev/null 2>&1; then sha256sum; else shasum -a 256; fi; } | cut -d' ' -f1)"
 expect "the identity of the source reads the same twice" "$(identity)" "$began"
 exit $failed
fi
: > "$out/.writable" && rm "$out/.writable" || { echo "rust_receipts.sh: nothing can be written into $out" >&2; exit 3; }
# What is kept holds no path of this machine: the checkout's goes, and the run's own directory is written "<run>".
clean() { sed -e 's/[[:space:]]*$//' -e "s#$work#<run>#g" -e "s#$root/##g" -e "s#$root##g"; }

pinned=$(sed -n 's/^toolchain //p' go.mod)
have=$(go env GOVERSION)
# The version of the subtle crate and where the build takes it from: "registry", or "path" for a local stand-in.
subtle=$(cd rust && cargo metadata --format-version 1 --locked 2>/dev/null | python3 -c '
import json, sys
for p in json.load(sys.stdin)["packages"]:
    if p["name"] == "subtle":
        print(p["version"], "registry" if (p["source"] or "").startswith("registry") else "path")' || true)
subtle_version=${subtle%% *}
{
 echo "commit: $commit"
 echo "tree: $tree"
 if [ "$dirty" = 0 ]; then echo "working tree: clean"; else echo "NOT_RUN: a clean working tree. $dirty paths differ from the commit."; fi
 if [ "$locked" = "$present" ]; then echo "Cargo.lock: the committed one; every cargo command ran with --locked"
 else echo "NOT_RUN: the committed Cargo.lock. The one these builds were locked to differs from it."; fi
 echo "machine: $(uname -s) $(uname -m), $(getconf _NPROCESSORS_ONLN) processors"
 echo "rust: $(cd rust && rustc --version); $(cd rust && cargo --version)"
 echo "go: $have (go.mod pins $pinned)"
 [ "$have" = "$pinned" ] || echo "NOT_RUN: the pinned Go. These receipts were made with $have."
 case "$subtle" in
 *' registry') echo "subtle: $subtle_version, the locked crate from the registry" ;;
 *' path') echo "NOT_RUN: the locked subtle crate. This build used a stand-in for $subtle_version from a local path, on a machine with no registry." ;;
 *) echo "NOT_RUN: the locked subtle crate. Where this build took it from could not be read." ;;
 esac
 [ "$(uname -m)" = aarch64 ] || [ "$(uname -m)" = arm64 ] || echo "NOT_RUN: ARM64. This machine is $(uname -m)."
} | clean > "$work/environment" || io "cannot stage environment.txt"
put environment.txt "$work/environment"

: > "$work/status" || io "cannot stage status.txt"
# part <name> <file> <command...>: runs the command, keeps both of its streams in the file, records its status. The
# command's status is taken from the command alone; writing its output is checked apart from it.
part() {
 local name=$1 file=$2 status=0
 shift 2
 "$@" > "$work/part" 2>&1 || status=$?
 { echo "\$ $*"; cat "$work/part"; echo "exit status $status"; } | clean > "$work/cleaned" || io "cannot stage $file"
 put "$file" "$work/cleaned" || status="$status, and its output could not be kept"
 if [ "$status" = 0 ]; then echo "PASS  $status  $name" >> "$work/status"; else echo "FAIL  $status  $name" >> "$work/status"; fi
}

# The drivers are this run's own: the Go driver is built into the run's directory, and the Rust driver is copied
# there from the path cargo reports for the binary it has just built, wherever its output is configured to go.
go_driver="$work/drivers/dost-conform-go"
rust_driver="$work/drivers/dost-conform-rust"
# The two offline tools, built the same way.
built="$go_driver $rust_driver $work/drivers/dost-repair-go $work/drivers/dost-repair-rust $work/drivers/dost-storage-go $work/drivers/dost-storage-rust"
build() {
 local name made
 mkdir -p "$work/drivers" || return 1
 (cd rust && cargo build --locked --release --bin dost-conform --bin dost-repair --bin dost-storage --message-format=json) > "$work/cargo.json" || return 1
 for name in dost-conform dost-repair dost-storage; do
  CGO_ENABLED=0 go build -o "$work/drivers/$name-go" "./cmd/$name" || return 1
  made=$(python3 -c '
import json, sys
found = [m["executable"] for m in map(json.loads, open(sys.argv[1])) if m.get("reason") == "compiler-artifact"
         and m.get("executable") and m["target"]["name"] == sys.argv[2] and "bin" in m["target"]["kind"]]
if len(found) != 1:
    sys.exit("cargo reported %d %s binaries" % (len(found), sys.argv[2]))
print(found[0])' "$work/cargo.json" "$name") || return 1
  echo "cargo built ${made#"$root"/}"
  cp "$made" "$work/drivers/$name-rust" || return 1
 done
}
# The drivers the comparisons below run, by content: a receipt names the bytes it was made with. A hash or a size
# that cannot be read fails the part.
drivers() {
 local driver sum size
 : > "$work/driver-hashes" || return 1
 for driver in $built; do
  sum=$(sha256 "$driver") || { echo "cannot hash ${driver##*/}"; return 1; }
  size=$(wc -c < "$driver") || { echo "cannot read the size of ${driver##*/}"; return 1; }
  echo "$sum  $(echo $size) bytes  ${driver##*/}" | tee -a "$work/driver-hashes"
 done
}
# Nothing the build or the tests did may have changed what the receipts are bound to: the commit, its tree and the
# lock file are read again and compared with the start, the drivers are hashed again, and no tracked file may have
# changed nor a new one appeared, apart from the receipts' own directory when it is inside the checkout.
still_clean() {
 local now ended driver sum
 ended=$(identity) || { echo "the commit, its tree or Cargo.lock cannot be read"; return 1; }
 [ "$ended" = "$began" ] || { echo "the source changed during the run: it was $began and is $ended"; return 1; }
 echo "the commit, its tree and Cargo.lock are what they were at the start"
 for driver in $built; do
  sum=$(sha256 "$driver") || { echo "cannot hash ${driver##*/}"; return 1; }
  grep -q "^$sum  .*  ${driver##*/}\$" "$work/driver-hashes" || { echo "${driver##*/} is not the file that was hashed"; return 1; }
 done
 echo "the drivers and the tools still have the hashes of drivers.txt"
 now=$(changed "$out") || { echo "the working tree cannot be read"; return 1; }
 [ -z "$now" ] && echo "no tracked file changed and no new file appeared" && return 0
 echo "$now"
 return 1
}
check() { (cd rust && cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked); }
backend() { (cd rust && cargo test --locked -p dostoevsky-format --test go_vectors crc32c_matches_go -- --nocapture) | grep -E 'crc32c backend|test result'; }
deadline() {
 # Both cases must be there and must have passed.
 grep 'a driver that stops reading its input' "$out/differential-selftest.txt" || return 1
 [ "$(grep -c '^ok .*a driver that stops reading its input' "$out/differential-selftest.txt")" = 2 ]
}
go_go() {
 local failed=0 run status
 for run in 1 2 3 4 5 6; do
  status=0
  python3 scripts/differential.py --engine go=$go_driver --engine again=$go_driver > "$work/run" 2>&1 || status=$?
  echo "run $run: exit status $status: $(grep 'comparisons:' "$work/run" | tail -1)"
  [ "$status" = 0 ] || { failed=1; cat "$work/run"; }
 done
 echo
 echo "the last run in full:"
 cat "$work/run"
 return $failed
}

part "build of the drivers and the tools" build.txt build
part "the drivers, by content" drivers.txt drivers
part "cargo fmt, clippy and test" rust-check.txt check
part "examples that must not compile" private-calls.txt python3 scripts/rust_private_calls.py
part "CRC-32C backend" crc32c-backend.txt backend
part "differential self-test" differential-selftest.txt python3 scripts/differential_selftest.py
part "write deadline" write-deadline.txt deadline
part "differential, Go against Go, six runs" differential-go-go.txt go_go
part "differential, Go against Rust" differential-go-rust.txt python3 scripts/differential.py --engine go=$go_driver --engine rust=$rust_driver
part "conformance, both engines" conformance.txt python3 scripts/conformance.py --engine go=$go_driver --engine rust=$rust_driver
part "the two tools, Go's against Rust's" tools-compare.txt python3 scripts/cli_compare.py --all-cases --go-driver $go_driver \
 --go-repair "$work/drivers/dost-repair-go" --rust-repair "$work/drivers/dost-repair-rust" \
 --go-storage "$work/drivers/dost-storage-go" --rust-storage "$work/drivers/dost-storage-rust"

part "working tree still clean after every part" still-clean.txt still_clean

put status.txt "$work/status"
# Every file is read once more, now that all are written, into the run's own directory. That one read is checked,
# and it is what is printed and what decides the outcome: a file that cannot be read then is a failure of the
# receipts, never an empty answer.
mkdir "$work/final" || io "cannot make a place to read the receipts back into"
for file in environment.txt build.txt drivers.txt rust-check.txt private-calls.txt crc32c-backend.txt differential-selftest.txt \
 write-deadline.txt differential-go-go.txt differential-go-rust.txt conformance.txt tools-compare.txt still-clean.txt \
 status.txt; do
 cp "$out/$file" "$work/final/$file" 2>/dev/null || { io "$out/$file cannot be read back"; continue; }
 [ "$(tail -n 1 "$work/final/$file")" = "end of $file" ] || io "$out/$file is cut short"
 as_published "$file" "$work/final/$file" || io "$out/$file is not what was published"
done
if [ -z "$broken" ]; then
 [ "$(grep -c -E '^(PASS|FAIL)  ' "$work/final/status.txt")" = 12 ] || io "$out/status.txt does not hold its 12 lines"
fi
if [ -n "$broken" ]; then
 echo "NOT WRITTEN: the receipts could not be written or do not read back:$broken"
 exit 3
fi
grep -v '^end of ' "$work/final/environment.txt" "$work/final/status.txt" | sed 's/^[^:]*://'
failed=$(grep -c '^FAIL' "$work/final/status.txt")
missing=$(grep -c '^NOT_RUN' "$work/final/environment.txt")
if [ "$failed" != 0 ] || [ "$missing" != 0 ]; then
 echo "NOT COMPLETE: $failed parts failed, $missing things were not run"
 exit 1
fi
echo "complete"
