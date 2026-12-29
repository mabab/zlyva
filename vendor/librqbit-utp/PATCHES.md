# librqbit-utp 0.7.0 with fixes

A copy of [librqbit-utp](https://crates.io/crates/librqbit-utp) 0.7.0 (Apache-2.0, see `LICENSE`),
taken from crates.io and used through `[patch.crates-io]` in the workspace `Cargo.toml`. The
library's dev-dependencies and build profiles are removed from its manifest. Changed files say so
in their first line.

The tests named are in `crates/engine/src/net.rs` (`cargo test`) or are checks of
`harness/test_hostile_utp.py`.

## Found by measuring against libtorrent and anacrolix/libutp

| What was wrong | What it did | Fix | Test |
|---|---|---|---|
| `timestamp_difference_microseconds` was computed when a packet was sent, not when the last one arrived (BEP 29) | Idle time looked like path delay: libtorrent slowed to 0.05 MB/s over an 80 ms path | `stream_dispatch.rs`: measured on receipt and echoed | `idle_time_is_not_reported_as_delay` |
| The SYN carried milliseconds where the field is microseconds | The peer's first delay sample was wrong | `socket.rs` | none: it shows only in the peer's first sample |
| The sending task slept until the next ACK while there was room to send, and the send buffer grew only when almost full | 0.46 MB/s over an 80 ms path | `stream_dispatch.rs`: always register the writer's waker; grow from half full | `a_long_path_is_filled`, which fails only with both reverted |

## Found by attacking it

| What was wrong | What it did | Fix | Test |
|---|---|---|---|
| Acknowledgements of packets never sent were accepted, and the recovery estimate then indexed past the queue | One remote peer could stop the whole server | `stream_dispatch.rs` drops them; `stream_tx_segments.rs` clamps the estimate | `acknowledging what was never sent` |
| A connection dropped by the application lived on while the peer acknowledged and kept its window shut | 512 such connections ended uTP until a restart | `stream_dispatch.rs`: 10 s to deliver what is left | `abandoned connections are freed` |
| A search for the path's packet size renumbered data it had already sent | A late acknowledgement shifted the byte stream; a path that narrowed, or a refused send, killed the connection | New option `disable_mtu_probing`; we send 1280-byte datagrams | `a_late_acknowledgement_does_not_corrupt`, `datagrams_fit_any_common_path` |
| An unanswered SYN-ACK was resent several times, then followed by a FIN | A forged source address got six times what was sent to it | One SYN-ACK per SYN; a repeated SYN goes to the stream it opened, without changing its state | `one_syn_gets_no_more_than_it_sent`, `a_repeated_syn_with_data_behind_it_kills_nothing` |
| Incoming connections could take every stream | A SYN flood stopped outgoing uTP too | `socket.rs`: a quarter is kept for connections we open | none |
| Out-of-order data was bounded in packets, not bytes, and only per connection | Strangers sending data with gaps grew the server by hundreds of MB, or, under a shared limit, took all the room from everyone else | `stream_rx.rs`: a connection starts with 16 KiB past a gap and earns more with each byte it delivers, up to 384 KiB; 16 MiB for the socket | `strangers cannot pin much memory`, `strangers_do_not_take_the_reorder_room_of_others` |
| The queue for out-of-order data had a slot per full-sized packet | Small packets inside the advertised window were thrown away | `stream_rx.rs`: a slot per 512 bytes | `small_packets_out_of_order_fit_the_window` |
| A window update was sent only when the window opened from zero | A window smaller than the peer's packets stayed shut after the reader caught up | `stream_dispatch.rs`, `stream_rx.rs`: also when it grows past two packets | `a_reader_catching_up_reopens_a_nearly_shut_window` |

The library's own tests are not copied here (they need its dev-dependencies). All 76 of them passed
with these sources on 2026-12-29: unpack the crate, replace `src/` with this one, run
`cargo test --lib`.

## Not fixed

- Congestion control is CUBIC; LEDBAT is not implemented upstream. These connections compete for
  the link like TCP does instead of yielding to other traffic.
- A flood of SYNs from forged addresses can still fill the incoming uTP connections while it lasts
  (each is given up after 3 s). Incoming TCP and every outgoing connection are unaffected.
- A SYN repeated less than a round trip before the 3 s limit is answered, but the stream is given up
  anyway; the peer has to dial again.
- A path that cannot carry a 1280-byte datagram (rare, IPv4 only) relies on IP fragmentation.
- The SYN is sent once. `net.rs` starts a second attempt after a second.
