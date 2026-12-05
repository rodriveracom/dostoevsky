# Server contract cases

    python3 contracts/v1/server/run.py --server go=PATH/TO/dostoevsky-server [--server other="PATH serve"] [--case NAME]

A server is a command that takes the flags of `dostoevsky-server` (`-listen`, `-unix`, `-data`, `-segmented`,
`-partitions`, `-tls-cert`, `-tls-key`, `-journal-cap`, `-read-tasks`), reads the token from `DOSTOEVSKY_TOKEN` and
prints `listening ADDRESS (tls=BOOL)` once it accepts connections. Every run uses a new temporary directory. The cases
need loopback and unix-domain sockets; `start-refusals` also binds every address for a moment.

Several cases assert the command's defaults, which a server that takes its place has to keep: 4,096 waiting reads, 64
connections not yet authenticated, 5 s to authenticate, 40 s for one frame. The window sizes a server advertises are not
among them: any the specification allows is accepted.

A refusal at start is judged by a non-zero exit alone, since contracts do not compare message text. So that it cannot
pass for another reason, every `start_fails` stands beside a `start` that differs only in what is refused; keep it so.

A case with a `switch` step runs for every ordered pair of the servers given, on one store: that is the check that one
implementation can take over another's store and hand it back.

## Case files

`covers`, `formats` (`legacy`, `segmented`) and `steps`. Each step has `do`:

| do | what happens |
|---|---|
| `start` | start the server and wait for its listening line; `args`, `listen`, `unix` (socket path), `tls`, `token` |
| `start_fails` | a start that must end with a non-zero status; also `token`, `name`, and `tls` as `certificate only` or `key only` |
| `stop` | send `signal` (`TERM`, `INT`, `KILL`) and require the end, with status 0 unless killed |
| `switch` | the next `start` uses the other server of the pair |
| `dial` / `connect` | open connection `conn`, with or without the usual handshake |
| `connect_many` | `count` connections named `prefix`0, `prefix`1, ... without a handshake |
| `hello` | send HELLO with `version` and `token`, require `welcome`; a refusal carries nothing else |
| `send` | write `frames` in one piece; a frame is its fields, or `hex` |
| `expect` | require `replies`, in order unless `any_order`; replies matching `ignore` are passed over |
| `call` | send `frame`, require `reply` under its id |
| `until` | repeat `call` while the answer is `refused`, for at most `within_ms` |
| `closed` | the server closes without sending more, not before `after_ms`, within `within_ms` |
| `quiet` | nothing arrives for `ms` |
| `close`, `sleep_ms` | close `conn`; wait `ms` |
| `fill_waits` | `count` reads waiting on the empty `topic`, `per_connection` on each connection |
| `release_waits` | after a publish to that topic: every one of those reads is answered with the record |
| `plaintext_refused` | a plaintext HELLO to a TLS server: the connection closes `within_ms` and no WELCOME comes |
| `make_dir`, `make_file`, `set_mode`, `remove`, `is` | prepare, change or check a `path` below the case's directory |

An unknown action or key is an error.
