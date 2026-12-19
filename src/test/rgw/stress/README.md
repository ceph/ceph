# RGW stress test

Keeps clients writing to zone 1 of a two-zone setup while its gateway is
reloaded, restarted, resharded and stopped, then checks that no write was lost
or left half done and that zone 2 has the same objects.

## Run

```bash
cd build
ninja vstart
../src/test/rgw/stress/run.sh        # ~75 min
```

| Option | Meaning | Default |
| --- | --- | --- |
| `-t SETS` | `plain` (unversioned bucket), `versioned` (versioned + suspended buckets) | both |
| `-s STEPS` | steps to run | `reload,restart,reshard,stop` |
| `-m N` | minutes for the reload and restart steps | 10 |
| `-r N` | seconds between reloads | 60 |
| `-b DIR` | build directory | `build` |
| `-k` | leave the zones running | stop them |

Examples: `run.sh -t plain -m 2 -s reload,stop` (quick),
`run.sh -t plain -s reload -m 20 -r 15` (~80 reloads, to look for leaks).

It uses its own clusters in `build/run/c1` and `build/run/c2` (gateways on
8101 and 8201) and does not touch a `vstart.sh` cluster. Two zones are needed:
the bilog and datalog are only written when there is a zone to sync to.

## What it does

32 threads write to 20 shared keys, so requests on the same object overlap:

- `plain`: put, delete, copy, multipart, multi-delete, ACL and tag updates,
  list. Each thread also lists its own keys right after writing them.
- `versioned`: put and delete versions, delete markers, list versions, and
  put/delete of the null version in a suspended bucket.

Steps, each under that load:

- **reload**: `period update --commit` every minute
- **restart**: stop and start the gateway every 2 minutes
- **reshard**: reshard a bucket to 7, then 13 shards while 16 threads write to it
- **stop**: stop the gateway

The run fails if:

- the gateway crashes, or a reload or stop doesn't finish cleanly in time
- an index update runs after shutdown began (zone 2 misses it)
- a PUT returns `NoSuchKey`, or a listing misses the thread's own last write
- a key written during the reshard is not listed
- at the end: an index entry is still pending, a listing had to clear one
  (logged by the OSD), the index header counts don't match the entries, or
  zone 2 differs from zone 1

Failed requests while the gateway is down are expected and only counted.

## Results

`build/stress-results/<time>/stress-<set>.log` has every step, each `FAIL:`
line, and the gateway's memory and thread count per step. Crash backtraces go
to `zone<N>-crashes.txt`. Gateway logs are in `build/run/c<N>/out/` until the
next run.

## ASAN

```bash
BUILD_DIR=build-asan ARGS="-DWITH_ASAN=ON" ./do_cmake.sh
cd build-asan && ninja vstart && ../src/test/rgw/stress/run.sh
```

run.sh detects the ASAN build, allows longer timeouts, and fails on any memory
error, or on a leak in zone 1's gateway (checked at each clean exit).

## Known failures on main

The `versioned` set fails on its suspended bucket: entries left pending
(fixed by PR 72554), PUTs that return `NoSuchKey` (a race between `link_olh`
and a concurrent DELETE), header counts that don't match, and zone 2
differences. The `plain` set passes.
