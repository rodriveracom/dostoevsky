bump: patch
The Rust and Python native clients have `read_batch`: up to 1000 consecutive records, read by pipelining. The wire protocol is unchanged.
The server now sets TCP_NODELAY on accepted native TCP connections (best-effort), which removes a stall of pipelined requests on Linux. Batched publishing was also faster in a Linux test.
