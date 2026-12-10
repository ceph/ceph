// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OBJCLASS_OBJCLASS_PUBLIC_H
#define CEPH_OBJCLASS_OBJCLASS_PUBLIC_H

#ifdef __cplusplus

#include "buffer.h"
#include "cls_traits.hpp"

extern "C" {
#endif

#define CEPH_CLS_API [[gnu::visibility("default")]]

#define CLS_VER(maj,min) \
int __cls_ver__## maj ## _ ##min = 0; \
int __cls_ver_maj = maj; \
int __cls_ver_min = min;

#define CLS_NAME(name) \
int __cls_name__## name = 0; \
const char *__cls_name = #name;

#define CLS_INIT(name) \
CEPH_CLS_API void __cls_init()

#define CLS_LOG(level, fmt, ...)                                        \
  cls_log(level, "<cls> %s:%d: " fmt, __FILE__, __LINE__, ##__VA_ARGS__)
#define CLS_ERR(fmt, ...) CLS_LOG(0, fmt, ##__VA_ARGS__)

/**
 * Initialize a class.
 */
void __cls_init();

/**
 * @typdef cls_handle_t
 *
 * A handle for interacting with the object class.
 */
typedef void *cls_handle_t;

/**
 * @typedef cls_method_handle_t
 *
 * A handle for interacting with the method of the object class.
 */
typedef void *cls_method_handle_t;

struct cls_method_context;

/**
 * @typedef cls_method_ro_context_t
 *
 * A read-only context for a method of the object class.
 */
typedef const struct cls_method_context* cls_method_ro_context_t;

/**
 * @typedef cls_method_context_t
 *
 * A read-write context for a method of the object class.
 * Implicitly converts to cls_method_ro_context_t, while the reverse
 * conversion is rejected by the compiler.
 */
typedef struct cls_method_context* cls_method_context_t;

/*class utils*/
extern int cls_log(int level, const char *format, ...)
  __attribute__((__format__(printf, 2, 3)));

/* class registration api */
extern int cls_register(const char *name, cls_handle_t *handle);

#ifdef __cplusplus
}

/**
 * @typedef cls_method_cxx_call_t
 *
 */
typedef int (*cls_method_cxx_call_t)(cls_method_context_t ctx,
    class ceph::buffer::list *inbl, class ceph::buffer::list *outbl);

/**
 * @typedef cls_method_ro_cxx_call_t
 *
 */
typedef int (*cls_method_ro_cxx_call_t)(cls_method_ro_context_t ctx,
    class ceph::buffer::list *inbl, class ceph::buffer::list *outbl);

/**
 * Register a method.
 *
 * @param hclass
 * @param method
 * @param flags
 * @param class_call
 * @param handle
 */
namespace detail {
extern int cls_register_cxx_method_impl(cls_handle_t hclass, const char *method, int flags,
                                   cls_method_cxx_call_t class_call, cls_method_handle_t *handle);
extern int cls_register_cxx_method_impl(cls_handle_t hclass, const char *method, int flags,
                                   cls_method_ro_cxx_call_t class_call, cls_method_handle_t *handle);
}

template <typename ClassDef>
struct ClassRegistrar {
  cls_handle_t h_class;

  ClassRegistrar(cls_handle_t h) : h_class(h) {}

  template <typename Tag>
  void register_cxx_method(const ClsMethod<Tag, ClassDef>& method_def,
                    cls_method_cxx_call_t class_call,
                    cls_method_handle_t* handle) {

    int flags = FlagTraits<Tag>::value;
    detail::cls_register_cxx_method_impl(h_class, method_def.name, flags, class_call, handle);
  }

  template <typename Tag>
  void register_cxx_method(const ClsMethod<Tag, ClassDef>& method_def,
                    cls_method_ro_cxx_call_t class_call,
                    cls_method_handle_t* handle) {

    int flags = FlagTraits<Tag>::value;
    detail::cls_register_cxx_method_impl(h_class, method_def.name, flags, class_call, handle);
  }
};

/**
 * Create an object.
 *
 * @param hctx
 * @param exclusive
 */
extern int cls_cxx_create(cls_method_context_t hctx, bool exclusive);

/**
 * Remove an object.
 *
 * @param hctx
 */
extern int cls_cxx_remove(cls_method_context_t hctx);

/**
 * Check on the status of an object.
 *
 * @param hctx
 * @param size
 * @param mtime
 */
extern int cls_cxx_stat(cls_method_ro_context_t hctx, uint64_t *size, time_t *mtime);

/**
 * Read contents of an object.
 *
 * @param hctx
 * @param ofs
 * @param len
 * @param bl
 */
extern int cls_cxx_read(cls_method_ro_context_t hctx, int ofs, int len, ceph::bufferlist *bl);

/**
 * Write to the object.
 *
 * @param hctx
 * @param ofs
 * @param len
 * @param bl
 */
extern int cls_cxx_write(cls_method_context_t hctx, int ofs, int len, ceph::bufferlist *bl);

/**
 * Get xattr of the object.
 *
 * @param hctx
 * @param name
 * @param outbl
 */
extern int cls_cxx_getxattr(cls_method_ro_context_t hctx, const char *name,
                            ceph::bufferlist *outbl);

/**
 * Set xattr of the object.
 *
 * @param hctx
 * @param name
 * @param inbl
 */
extern int cls_cxx_setxattr(cls_method_context_t hctx, const char *name,
                            ceph::bufferlist *inbl);

/**
 * Get value corresponding to a key from the map.
 *
 * @param hctx
 * @param key
 * @param outbl
 */
extern int cls_cxx_map_get_val(cls_method_ro_context_t hctx,
                               const std::string &key, ceph::bufferlist *outbl);

/**
 * Set value corresponding to a key in the map.
 *
 * @param hctx
 * @param key
 * @param inbl
 */
extern int cls_cxx_map_set_val(cls_method_context_t hctx,
                               const std::string &key, ceph::bufferlist *inbl);

#endif

#endif
