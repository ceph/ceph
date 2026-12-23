# SAL

SAL (Store Abstraction Layer) separates RGW protocol handling from storage
drivers and stacking filters. Its interfaces, common implementations, drivers,
and LanceDB/Rust foreign function interface (FFI) shim live here.

| Area | Files |
| --- | --- |
| Shared vocabulary, listing results, statistics callback, and serialization | `common.h`, `fwd.h` |
| Driver interface and provider creation | `driver.h`, `driver_manager.h`, `driver_manager.cc` |
| Users, roles, and buckets | `user.h`, `role.h`, `role.cc`, `bucket.h` |
| Object operations and streaming I/O | `object.h`, `object.cc`, `processing.h` |
| Multipart uploads | `multipart.h` |
| Lifecycle and cloud restore | `lifecycle.h`, `restore.h`, `restore.cc` |
| Notifications, placement, zones, and Lua | `notification.h`, `zone.h`, `lua.h` |
| Configuration store interface | `config.h` |
| Storage driver defaults | `store/store_driver.h` |
| Common entity state and services | `store/entities.h`, `store/services.h` |
| Forwarding driver and placement wrappers | `filter/forwarding_driver.h`, `filter/forwarding_driver.cc` |
| Forwarding users, buckets, objects, multipart, and services | Other files in `filter/` |
| Backend adapters and their support | `drivers/<backend>/` |
| Existing LanceDB/Rust FFI shim | `bindings/rgw_sal_wrapper.h`, `bindings/rgw_sal_wrapper.cc` |

Include `sal/rgw_sal.h` for the main storage interfaces, `sal/fwd.h` for forward
declarations, or the relevant functional header for a narrower dependency.
`sal/store.h` and `sal/filter.h` collect their respective common implementations.
Driver headers use explicit paths such as `sal/drivers/rados/rgw_sal_rados.h`.

RADOS configuration persistence belongs to `drivers/rados/config/`. The native
RADOS storage engine, metadata services, and synchronization machinery remain
in `../driver/rados/` and `../services/`; the SAL adapter uses those existing
implementations. DBStore, POSIX, and D4N support is colocated with the adapters
that own it.

Source registration remains in `../CMakeLists.txt`, using the existing RGW
targets and backend options. The file boundaries preserve the existing class
interfaces, namespaces, ownership rules, and behavior.
