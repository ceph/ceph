#include <iostream>
#include <seastar/core/app-template.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/reactor.hh>
#include "include/buffer.h"
#include "crimson/common/buffer_seastar.h"
#include "test/crimson/ctest_utils.h"

// allocate a foreign buffer on each cpu, collect them all into a bufferlist,
// and destruct it on this cpu
seastar::future<> test_foreign_bufferlist()
{
  auto make_foreign_buffer = [] (unsigned cpu) {
    return seastar::smp::submit_to(cpu, [=] {
      bufferlist bl;
      seastar::temporary_buffer<char> buf("abcd", 4);
      bl.append(buffer::create(std::move(buf)));
      return bl;
    });
  };
  auto reduce = [] (bufferlist&& lhs, bufferlist&& rhs) {
    bufferlist bl;
    bl.claim_append(lhs);
    bl.claim_append(rhs);
    return bl;
  };
  return seastar::map_reduce(seastar::this_smp_all_shards(), make_foreign_buffer,
                             bufferlist(), reduce).then(
    [] (bufferlist&& bl) {
      if (bl.length() != 4 * seastar::this_smp_shard_count()) {
        auto e = std::make_exception_ptr(std::runtime_error("wrong buffer size"));
        return seastar::make_exception_future<>(e);
      }
      bl.clear();
      return seastar::make_ready_future<>();
    });
}

// Verify raw_seastar_foreign_ptr::is_adoptable_local() returns true only on
// the owning shard, and raw_seastar_local_shared_ptr returns false.
seastar::future<> test_adoptable_local()
{
  auto local_buf = seastar::temporary_buffer<char>::aligned(4096, 4096);
  bufferptr local_bp(buffer::create(std::move(local_buf)));
  if (!local_bp.is_adoptable_local()) {
    return seastar::make_exception_future<>(
      std::runtime_error("local raw_seastar_foreign_ptr should be adoptable"));
  }

  auto shared_tmp = seastar::temporary_buffer<char>::aligned(4096, 4096);
  seastar_buffer_iterator it(shared_tmp);
  bufferptr shared_bp = it.get_ptr(4096);
  if (shared_bp.is_adoptable_local()) {
    return seastar::make_exception_future<>(
      std::runtime_error("raw_seastar_local_shared_ptr must not be adoptable"));
  }

  if (seastar::this_smp_shard_count() < 2) {
    return seastar::make_ready_future<>();
  }
  const unsigned remote = (seastar::this_shard_id() + 1) % seastar::this_smp_shard_count();
  return seastar::smp::submit_to(remote, [] {
    auto remote_buf = seastar::temporary_buffer<char>::aligned(4096, 4096);
    return bufferptr(buffer::create(std::move(remote_buf)));
  }).then([](bufferptr remote_bp) {
    if (remote_bp.is_adoptable_local()) {
      return seastar::make_exception_future<>(
        std::runtime_error("cross-shard raw_seastar_foreign_ptr must not be adoptable"));
    }
    return seastar::make_ready_future<>();
  });
}

int main(int argc, char** argv)
{
  seastar::app_template app{get_smp_opts_from_ctest()};
  return app.run(argc, argv, [] {
    return seastar::now().then(
      &test_foreign_bufferlist
    ).then(
      &test_adoptable_local
    ).then([] {
      std::cout << "All tests succeeded" << std::endl;
    }).handle_exception([] (auto eptr) {
      std::cout << "Test failure" << std::endl;
      return seastar::make_exception_future<>(eptr);
    });
  });
}
