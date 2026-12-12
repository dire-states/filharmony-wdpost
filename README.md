# filharmony-wdpost

> **Experimental.** Built for a private test network. Not audited. It can lose funds and sectors, and nothing about its interfaces is stable. Do not use it on mainnet.

The Window PoSt daemon of the filharmony miner assembly (see `../common/README.md`). One per miner.

It watches the chain head and, for every deadline of the miner that holds sectors:

- proves it once the deadline is 4 epochs old: runs `fm-wpost` on the sectors that are live, not faulty or declared recovering, skips sectors the task reports faulty, and submits `SubmitWindowedPoSt` from the worker;
- declares recoveries once per deadline for the deadline two ahead: runs `fm-check` on its faulty sectors and sends `DeclareFaultsRecovered` for the provable ones. This happens whatever the current deadline holds, so faults after an empty deadline recover too. The last declaration goes out 2 epochs before that deadline's fault cutoff, judged by the head after the proof, not the one before it.

**Batches.** The chain takes at most 3 partitions in one `SubmitWindowedPoSt` (`PoStedPartitionsMax`). A deadline with more is proven in batches of 3 partitions, in partition order: one `fm-wpost` proof and one message per batch, as Lotus does. Every message's CID is recorded when it is pushed, and the deadline is done when all batches are on chain. Each later head looks where the messages are and at the deadline's submissions on chain, and proves again only what is neither proven nor on its way: a batch whose message the node lost, or one that failed (a message that failed on chain is sent again once per partition, not more).

**Unreadable sectors.** A batch in which no sector could be read (`all_faulty`: a mount that is gone, say) sends nothing and is tried again while the deadline is open, 1, 2, 4 and then every 8 epochs later.

**Unknown push outcome.** When the node's answer to a push is lost, the message may be in its pool all the same. The batch is recorded as `unknown`, and from the next head on the daemon looks for the message in the pool, in the head tipset and for the partitions among the chain's submissions before it proves them again. Recovery declarations are treated the same way.

Submission checks the node's sync state rather than head age (`CheckNodeForPoSt`), so deadlines are still proven while the chain catches up after a pause.

Sector files are found by searching `[storage] sectors_dirs`, every sealer's sectors directory as mounted on this host (`<dir>/<n>/sealed`, `<dir>/<n>/cache`). A sector the chain has a sector key for, that is, one upgraded with data (Snap Deals), is proven from `<dir>/<n>/update` and `<dir>/<n>/update-cache` instead. A sector found nowhere is skipped as faulty.

The daemon sends two methods to its own miner actor, `SubmitWindowedPoSt` and `DeclareFaultsRecovered`, and nothing else to anyone.

## Requirements

- Linux and Go 1.27.3 or later.
- The `common` repo checked out next to this one: `go.mod` has `replace github.com/dire-states/filharmony-common => ../common`. The paths in the example config assume this layout:

  ```
  <root>/filharmony/common, wdpost, winpost, ...   the repos, side by side
  <root>/filharmony/run/tokens, params, parents    shared by the daemons
  <root>/filosophy                                 the fm-* binaries
  ```

- The fm-* binaries and the proof parameters, built in `<root>/filosophy` with `make` and `make params`.
- A Lotus node of the configured network and network version, and an API token of it with sign rights, in the file `[node] token_file` names. The worker key must be in the node's wallet.
- A control token, which the front ends present to this daemon. Any long random string in a file only its owner can read (the daemon refuses others):

  ```sh
  mkdir -p ../run/tokens
  openssl rand -hex 32 > ../run/tokens/wdpost
  chmod 600 ../run/tokens/wdpost
  ```

`[tasks] env` in the config adds variables to the environment of the fm-* tasks, over the daemon's own: the place for the proofs library's GPU settings, which `../filosophy/README.md` lists. The status shows their names. For GPU proving the fm-* binaries must be built with `make FEATURES=cuda`; a GPU build that can't use the card carries on with the CPU: the proof is good but slow, and the job record then has `gpu_fallback` with the library's warning (`job_status`, `job_list`).

## Run

```sh
make                                          # bin/filharmony-wdpost
mkdir -p run
cp conf/wdpost.example.toml run/wdpost.toml   # then set [miner] actor and check the paths
bin/filharmony-wdpost -config run/wdpost.toml
```

`make test` runs `go vet` and the tests; it builds nothing into `bin/`. `deploy/filharmony-wdpost.service` is a systemd user unit.

Restart the daemon only when none of the miner's deadlines is open. On SIGINT or SIGTERM it stops the proof in flight but waits (up to 100 s) for a push that has begun, so the message's CID is on disk before the state dir is released. A proof process a killed daemon left behind is stopped by the next start.

## State

State lives in `state_dir`. A second daemon on the same state dir refuses to start (`wdpost.lock`).

- `state.json`: the on/off switch, the deadlines handled in the current and the previous proving period, and the open deadline's recovery declarations.
- `wpost.jsonl`: every outcome, one JSON line each time a deadline's record or a recovery declaration changes (a deadline waiting for its message is written once, not on every head).
  - A deadline's line has `key` (`<period start>/<index>`), `outcome` and `batches`. Outcomes: `empty` (nothing to prove), `submitted`, `already_proven` (on chain, not by a message followed here), `pending`, `unknown`, `failed`, `all_faulty`, `missed`. Each batch has its `partitions`, its own `outcome`, the sectors proven and skipped, and its `message` (CID and status).
  - A recovery declaration's line has `"kind": "recovery"`, `key` (`<period start>/<index>/<partition>` of the deadline that was open), the `deadline` and `partition` declared for, the `sectors`, and `outcome`: `pending`, `declared`, `unknown`, `dropped` (the node lost the message; it is sent again) or `failed`.
- `jobs/`: one record per `fm-wpost` and `fm-check` run, with the tail of its stderr when it failed.

## Tools (control protocol v1)

| Tool | Kind | |
|---|---|---|
| `status` | read | enabled, watcher running, current deadline, recent outcomes |
| `recent` | read | the last deadlines handled |
| `pause` | local, destructive | stop proving: every deadline with sectors then faults; sealers refuse prove-commit while paused |
| `resume` | local | start proving again |
| `trigger` | spends | prove the open deadline now, even if handled |

`trigger` proves what is neither on chain nor pending, also partitions the daemon had given up on. It is refused while a run is in flight, and while Window PoSt is paused unless called with `{"force": true}`. The run belongs to the daemon, not to the request: it goes on when the caller disconnects.

`/v1/status` detail is the `status` result; sealers read `enabled`, `watcher_running` and `actor` from it before prove-commit. Its `sectors_dirs` are the daemon's sectors directories as resolved paths, for whoever copies sector files to this host.
