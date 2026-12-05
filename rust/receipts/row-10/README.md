# Receipts for row 10

One run of `scripts/rust_receipts.sh rust/receipts/row-10`, at the commit and tree `environment.txt` names
(`88c0e43a`), from a clean clone. Every part passed, nothing is NOT_RUN, and the script ended `complete` with
status 0. Every file but `claimed` ends with a line naming itself, and each was read again at the end and had the
digest taken when it was written.

The run was made on a Linux ARM64 gate host, on a guest with no network, with
go1.27.0, Rust 1.97.0, the committed `Cargo.lock` and `subtle` 2.6.1 from the registry. The council asked for
it and committed the directory as it came: the tar's SHA-256 was
`f16098e3a0af3ff0899ad49174a44002bd5d3942e3e5e845048848bd2a17b2cb`. The council has no Linux host of its own.

| File | What it shows |
| --- | --- |
| `claimed` | one line, created with the directory under the shell's `set -C`: the file whose exclusive creation gave the directory to this run |
| `environment.txt` | the commit, its tree, a clean working tree, the committed `Cargo.lock`; Linux ARM64, go1.27.0 as `go.mod` pins it, Rust 1.97.0, the locked `subtle`. No NOT_RUN line |
| `status.txt` | the exit status of every part: twelve PASS |
| `build.txt`, `drivers.txt` | PASS. The two drivers and the four tools built by this run, Rust's with `--locked` and taken from the paths cargo reported; the SHA-256 and size of each |
| `rust-check.txt` | PASS. `cargo fmt --check`, `cargo clippy -D warnings`, `cargo test`, with `--locked`: 171 tests passed, 0 failed |
| `private-calls.txt` | PASS. Each of the 21 examples that must not compile is refused once, for the private item it names |
| `crc32c-backend.txt` | PASS. CRC-32C went through `armv8-crc` |
| `differential-selftest.txt` | PASS. 80 cases, 0 failed |
| `write-deadline.txt` | PASS. The two cases of a driver that stops reading its input, each ending with status 2 as it must |
| `differential-go-go.txt` | PASS. The Go driver against itself, six runs, each with exit status 0: 42 comparisons, 0 different |
| `differential-go-rust.txt` | PASS. 42 comparisons, 0 different, 0 broken |
| `conformance.txt` | PASS. 176 pairings pass, 0 fail |
| `tools-compare.txt` | PASS, with `--all-cases`. 275 command lines of `dost-repair` and `dost-storage`, 0 different, 0 skipped |
| `still-clean.txt` | PASS. At the end the commit, its tree and `Cargo.lock` were what they were at the start, the drivers and the tools had the hashes of `drivers.txt`, and no tracked file had changed nor a new one appeared |

## Not run by this run

- macOS. APFS holds no name that is not UTF-8, so the comparison of the tools skips 33 of its 275 cases there,
  and with `--all-cases` a skipped case is a failure: receipts made on that file system cannot be complete. A
  run of the same script on macOS 27.2.1, ARM64, at an earlier commit of this row, `8e1e6342`, ended NOT
  COMPLETE in that way, with eleven parts PASS, 242 cases compared and 0 different. The council ran the checks
  of this commit on macOS without the receipts script.
- `rust/testdata/regenerate.sh`.
- The files as each kill left them: the traces compare the replies after the store is opened again and the files
  at the end.
- A signal sent to Go's `dost-storage` while it works, as a kept test.
- Any failure of a system call. The gate injects them with `strace`; the script does not.
