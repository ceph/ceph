#ifndef CEPH_RGW_SALAD_ATTACHMENT_S3_DIRECT_OBJECT_H
 #define CEPH_RGW_SALAD_ATTACHMENT_S3_DIRECT_OBJECT_H

#include "salad/attachment/rados/direct_object.h"
#include "rgw_rest_s3.h"

#include <concepts>
#include <functional>
#include <memory>
#include <optional>

namespace rgw::salad::attachment::s3 {

struct direct_bucket_context final
{
  std::reference_wrapper<librados::Rados> cluster;

  direct::bucket_binding binding;

};

class get_direct_object final : public RGWGetObj_ObjStore_S3
{
  std::optional<direct_bucket_context> context;

  std::optional<integration::direct_object_head> observed;

  int observe(optional_yield y);

 public:
  explicit get_direct_object(bool data);

 public:
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  int observe_permissions(optional_yield y);
  void execute(optional_yield y) override;

};

class put_direct_object final : public RGWPutObj_ObjStore_S3
{
  std::optional<direct_bucket_context> context;

  std::optional<integration::direct_object_head> observed;

 public:
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;

};

class copy_direct_object final : public RGWCopyObj_ObjStore_S3
{
  struct copy_context;

  std::unique_ptr<copy_context> context;

 public:
  copy_direct_object();
  ~copy_direct_object() override;

 public:
  int prepare_source(bool destination_direct, optional_yield y);
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;

};

class delete_direct_object final : public RGWDeleteObj_ObjStore_S3
{
  std::optional<direct_bucket_context> context;

  std::optional<integration::direct_object_head> observed;

  int observe(optional_yield y);

 public:
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;

};

class delete_direct_objects final : public RGWDeleteMultiObj_ObjStore_S3
{
  std::optional<direct_bucket_context> context;

 public:
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void send_response() override;

};

template <typename Base>
requires std::derived_from<Base, RGWListBucket>
class list_direct_bucket final : public Base
{
  std::optional<direct_bucket_context> context;

 public:
  void bind_direct(librados::Rados& cluster, direct::bucket_binding binding);
  void execute_native(const rgw_user& user, optional_yield y);

};

extern template class list_direct_bucket<RGWListBucket_ObjStore_S3>;
extern template class list_direct_bucket<RGWListBucket_ObjStore_S3v2>;

class delete_direct_bucket final : public RGWDeleteBucket_ObjStore_S3
{
  struct bucket_context final
  {
    std::reference_wrapper<RGWRados> rados;

    direct::bucket_binding binding;

  };

  std::optional<bucket_context> context;

 public:
  void bind_direct(RGWRados& rados, direct::bucket_binding binding);
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

};

} // namespace rgw::salad::attachment::s3

#endif // CEPH_RGW_SALAD_ATTACHMENT_S3_DIRECT_OBJECT_H
