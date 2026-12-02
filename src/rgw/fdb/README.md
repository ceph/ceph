# libfdb

libfdb is a header-based C++23 FoundationDB library. The same CMake package supports
direct configuration, inclusion by another CMake project, and installation. Ceph
consumes its local source through CPM. Ceph's buffer adapters in `../ceph_fdb.h`
belong to RGW and are excluded from the libfdb package.

The compiler and standard library must support C++23, including `std::expected`
and `std::generator`. Dependencies are the FoundationDB C client, fmt, Boost headers,
threads, and zpp_bits. The package reuses dependency targets supplied
by its parent. It discovers installed dependencies through CMake. Missing zpp_bits
headers can be fetched with pinned CPM 0.40.8 and zpp_bits 4.5.1.

From a Ceph checkout, configure just the library:

```sh
cmake -S src/rgw/fdb -B build-libfdb -DLIBFDB_BUILD_EXAMPLES=ON
cmake --build build-libfdb --parallel 8
```

This configures no Ceph targets. The example uses `FDB_CLUSTER_FILE` or the native
client's default cluster file when run:

```sh
FDB_CLUSTER_FILE=/path/to/fdb.cluster ./build-libfdb/libfdb_example
```

Create a source archive that can be built entirely away from Ceph:

```sh
cmake --build build-libfdb --target package_source --parallel 8
tar -xf build-libfdb/libfdb-0.0.0.tar.gz
cmake -S libfdb-0.0.0 -B build-independent \
  -DLIBFDB_BUILD_EXAMPLES=ON -DLIBFDB_BUILD_TESTS=ON
cmake --build build-independent --parallel 8
ctest --test-dir build-independent --output-on-failure -j1
```

The archive includes the existing standard-only `container_concepts.h` helper,
transaction example, and pure query tests. It needs no Ceph source checkout,
generated headers, libraries, or build directory. The pure tests need no running
database. Ceph-specific adapters and tests stay in Ceph. Version `0.0.0` identifies
the development package.

Install the configured package and consume its exported target:

```sh
cmake --install build-independent --prefix /path/to/libfdb-install
```

```cmake
find_package(libfdb CONFIG REQUIRED)
target_link_libraries(my_application PRIVATE libfdb::libfdb)
```

Set `CMAKE_PREFIX_PATH` to the installation prefix when configuring the application.
The installation includes libfdb's headers and package files; its external dependencies
must also be available to the consumer. `zpp_bits_ROOT` can identify an external
zpp_bits checkout or installation. Header spellings such as `rgw/fdb/fdb.h` are the
same in both build and installation trees.

For a local source dependency:

```cmake
CPMAddPackage(NAME libfdb SOURCE_DIR "/path/to/libfdb")
target_link_libraries(my_application PRIVATE libfdb::libfdb)
```

| Option | Default | Effect |
|---|---|---|
| `LIBFDB_BUILD_EXAMPLES` | `OFF` | Build the transaction example; running it uses FoundationDB. |
| `LIBFDB_BUILD_TESTS` | `OFF` | Build and register the two database-independent query suites. |
| `LIBFDB_INSTALL` | `ON` for direct configuration, otherwise `OFF` | Add header and CMake package installation rules. |
| `LIBFDB_FETCH_DEPENDENCIES` | `ON` | Fetch missing zpp_bits or requested Catch2 through CPM. |

Tests use Catch2 3.8.1 or newer; the fetch fallback pins 3.8.1. Set
`LIBFDB_FETCH_DEPENDENCIES=OFF` to require pre-provisioned dependencies. Existing
dependency targets and explicit package roots allow offline builds.

See [EXAMPLES.md](EXAMPLES.md) for the API cookbook. The optional concurrency
extension adds backend-specific configuration to this same package.
