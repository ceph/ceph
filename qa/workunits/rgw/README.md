# rgw workunits

Scripts that teuthology's `workunit` task runs (see `qa/suites/rgw/`). They can
also be run by hand, e.g. against a vstart cluster, from the build directory:

    PATH=$PWD/bin:$PATH python3 ../qa/workunits/rgw/test_rgw_bucket_check.py

## Choosing the radosgw

Python scripts that connect through `common.py` and shell scripts that source
`rgw_endpoint.sh` resolve the endpoint in this order:

1. `AWS_ENDPOINT_URL=http://host:port`: use exactly this endpoint;
2. `RGW_HOST=host`: try `host` instead of localhost (Python tries ports 80,
   8000, then 443; the shell helper uses `http://$RGW_HOST:80`);
3. `${TESTDIR}/url_file`: written by the teuthology `rgw` task;
4. localhost on the usual ports (Python / `boto_connect()` only).

`AWS_ENDPOINT_URL` wins if set. Set variables on the command line, or in a
teuthology suite with the workunit task's `env:`:

    - workunit:
        clients:
          client.0: [rgw/test_rgw_bucket_check.py]
        env:
          AWS_ENDPOINT_URL: http://rgw.example:8080

## Writing a new one

Don't hard-code localhost or a port:

- Python: connect with `boto_connect()` from `common.py`, or build on
  `rgw_endpoints()` if you need a client or the endpoint itself;
- shell: source `rgw_endpoint.sh` and call `rgw_resolve_endpoint`, or honour
  `$AWS_ENDPOINT_URL` directly (the `aws` CLI reads it too).
