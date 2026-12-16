===============
s3vectors Tests
===============

* Start the cluster using the `vstart.sh` script
* Run the test from within the `src/test/rgw/s3vectors` directory:
  `S3VTESTS_CONF=s3vtests.conf.SAMPLE tox`
* To run a specific tests use:
  `S3VTESTS_CONF=s3vtests.conf.SAMPLE tox -- s3vector_test.py::<test_name>`
* To run a group of tests use:
  `S3VTESTS_CONF=s3vtests.conf.SAMPLE tox -- s3vector_test.py -m "<marker name>"`
* In case of multisite environment, you can set a "secondary" site in the conf file. See: `s3vtests.conf.multisite`

Storage Backend
---------------

The ``s3vector_backend`` setting in the test config controls which storage
backend the tests exercise. It must match the ``rgw_s3vector_backend`` value
in ``ceph.conf``:

* ``local`` — LanceDB stores data on the local filesystem (no S3 bucket needed)
* ``rgw`` — LanceDB stores data via RGW's SAL layer

The ``rgw_s3vector_data_s3_bucket`` option controls data storage for the
``rgw`` backend. It defaults to ``false``, storing data directly in the vector
bucket. When ``true``, data is stored in a regular S3 bucket with the same name
as the vector bucket. The tests select this setting with ``s3vector_data_s3_bucket``
and create and clean up the S3 backing bucket when enabled. This option does
not apply to the ``local`` backend.

To run the tests with the posix backend, while we create the build directory we'd need ``-DWITH_RADOSGW_POSIX=ON``
to be passed with the ./do_cmake.sh command.

Starting the cluster for each backend:

For ``rgw`` (default)::

  ../src/vstart.sh -n -d -o "rgw_s3vector_backend=rgw" -o "rgw_s3vector_data_s3_bucket=false"

For ``rgw`` (posix)::

   MON=0 OSD=0 MGR=0 MDS=0 RGW=1 ../src/vstart.sh -n -d --rgw_store posix -o "rgw_s3vector_backend=rgw" -o "rgw_s3vector_data_s3_bucket=false"

For ``local``::

  ../src/vstart.sh -n -d -o "rgw_s3vector_backend=local" -o "rgw_s3vector_local_path=/tmp/lancedb"

