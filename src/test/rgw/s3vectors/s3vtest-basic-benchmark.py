#!/usr/bin/env python3
"""
Basic S3 Vectors benchmark against RGW, driven by the s3vtest container image.

The RGW and the credentials come from the configuration file that the
S3VTESTS_CONF environment variable points to, the same file the pytest suite in
this directory uses (see s3vtests.conf.SAMPLE): host, port, zonegroup, cluster
and rgw_client from [DEFAULT], and user_id, access_key and secret_key from
[s3 main]. There are no defaults for them.

Phases, in order:
  1. PutVectors   - s3vtest creates one vector bucket with --indexes indexes and
                    loads --vectors vectors into each of them (create_vector_bucket,
                    create_index, insert_vectors). The vectors come from an
                    ann-benchmarks dataset (--source dataset, every index gets the
                    same rows) or from s3vtest's synthetic generator (--source
                    random: --dim dimensions, --centroids clusters with Gaussian
                    noise, derived from --seed). s3vtest sends the insert batches
                    round-robin over the indexes, so with more than one index the
                    in-flight PutVectors are spread over them.
  2. wait         - poll the RGW admin API (GET /admin/vectorbucket/rebuild) until
                    the background index rebuilds of the bucket are finished: no
                    active build, and no new rebuild event for --rebuild-quiet
                    seconds. The admin API needs the main user to have the
                    buckets=read cap, which is granted with radosgw-admin first,
                    as the pytest suite does.
  3. QueryVectors - s3vtest runs --queries queries against every index
                    (query_vectors step, no recall measurement). The query vectors
                    are the dataset's test set, or fresh synthetic vectors.
  4. GetVectors   - s3vtest fetches --get-percent of the keys of every index in
                    batches of --get-batch keys, with data and metadata
                    (get_vectors step).
  5. cleanup      - s3vtest deletes the vector bucket, indexes and backing bucket
                    (skipped with --keep).

With many indexes the run is long: 100 indexes of 50000 fashion-mnist vectors
upload about 16 GB, which is 10000 PutVectors calls.

s3vtest is run with `podman run --rm -i --network host <image> run - --report json`,
the job configuration is passed on standard input. Dataset files are kept in a
named podman volume (default s3vtest-datasets), or in --datasets-dir on the host.
The container is killed when the benchmark is stopped with Ctrl-C. The code that
is shared with the other benchmarks is in s3vtest_benchmark_common.py.

Examples:
  S3VTESTS_CONF=s3vtests.conf.SAMPLE ./s3vtest-basic-benchmark.py --threads 16
  S3VTESTS_CONF=s3vtests.conf.SAMPLE ./s3vtest-basic-benchmark.py --indexes 100 --vectors 50000
  S3VTESTS_CONF=s3vtests.conf.SAMPLE ./s3vtest-basic-benchmark.py --source random --dim 128 --vectors 500000
"""

import argparse
import os
import sys
import time

# the code that the benchmarks of this directory share
sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
import s3vtest_benchmark_common as common     # noqa: E402
from s3vtest_benchmark_common import log      # noqa: E402


def parse_args():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    w = common.add_workload_args(p, "s3vt-basic-")
    common.add_source_args(w)
    w.add_argument("--indexes", type=int, default=1, help="indexes in the vector bucket (default %(default)s)")
    w.add_argument("--queries", type=int, default=1000, help="QueryVectors calls per index (default %(default)s)")
    w.add_argument("--get-percent", type=float, default=50, help="percent of the keys of every index fetched (default %(default)s)")
    w.add_argument("--get-batch", type=int, default=100, help="keys per GetVectors (default %(default)s)")
    common.add_rebuild_args(p)
    common.add_execution_args(p)
    return p.parse_args()


def main():
    args = parse_args()
    common.check_conf()
    zone = common.Zone()
    dim, metric = common.resolve_dataset(args)
    label = common.vector_source(args)[0]
    bucket, _ = common.bucket_and_index(args)
    log(f"{label}: {args.vectors} vectors per index, dim {dim}, {metric}; bucket {bucket} with "
        f"{args.indexes} index(es); {args.threads} threads; endpoint {zone.endpoint} user {zone.user_id}; "
        f"backing bucket {zone.backing_bucket}")
    if not args.no_wait:
        zone.grant_admin_caps()

    since = int(time.time()) - 5          # admin API filter, epoch seconds
    results = {"source": label, "indexes": args.indexes, "vectors": args.vectors, "dim": dim,
               "metric": metric, "threads": args.threads, "endpoint": zone.endpoint, "steps": []}

    put = common.s3vtest_load(args, zone)
    results["steps"] += put
    if any(s["errors"] for s in put):
        common.print_table(put, "put_vectors phase failed; not continuing")
        sys.exit(2)

    if args.no_wait:
        log("rebuild: wait skipped")
    else:
        # all the indexes of the bucket
        results["rebuild"] = common.wait_for_rebuild(args, zone, bucket, None, since)

    results["steps"] += common.run_s3vtest(args, zone, "query_vectors",
                                           common.query_flow(args, args.queries))

    get = common.run_s3vtest(args, zone, "get_vectors", [
        {"get_vectors": {"percent": args.get_percent, "batch_size": args.get_batch,
                         "return_data": True, "return_metadata": True}}])
    for s in get:
        s["vectors"] = int(args.vectors * args.get_percent / 100) * args.indexes
    results["steps"] += get

    if not args.keep:
        results["cleanup_rc"] = common.s3vtest_cleanup(args, zone)

    print()
    common.print_table(results["steps"],
                       f"{label}: {args.indexes} index(es) x {args.vectors} vectors x {dim} dims ({metric}), "
                       f"PutVectors batch {args.batch_size}, QueryVectors top_k {args.top_k}, "
                       f"GetVectors batch {args.get_batch}, {args.threads} threads")
    if "rebuild" in results:
        r = results["rebuild"]
        print(f"index rebuild: {r['finishes']} build(s) of {r['indexes']} index(es) {r['results']}, "
              f"waited {r['wait_secs']:.0f}s")
    common.write_json(args, results)
    sys.exit(2 if any(s["errors"] for s in results["steps"]) else 0)


if __name__ == "__main__":
    common.run_main(main)
