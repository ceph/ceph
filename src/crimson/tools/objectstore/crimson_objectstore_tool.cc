// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/program_options/value_semantic.hpp>
#include <boost/program_options/variables_map.hpp>
#include <boost/program_options/parsers.hpp>
#include <cstdlib>
#include <cstring>
#include <fmt/format.h>
#include <fmt/ostream.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <set>
#include <seastar/core/app-template.hh>
#include <seastar/core/signal.hh>
#include <string>
#include <string_view>
#include <vector>
#include <sys/stat.h>
#include <sstream>

#include "common/Formatter.h"
#include "common/hobject.h"
#include "crimson/common/errorator.h"
#include "crimson/osd/stop_signal.h"
#include "crimson/osd/osd_meta.h"

#include "objectstore_tool.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "seastar/util/closeable.hh"
#include "seastar/util/log.hh"
#include "crimson/os/seastore/segment_manager.h"
#include "crimson/osd/main_config_bootstrap_helpers.h"
#include "include/expected.hpp"
#include "osd/osd_types.h"
#include "json_spirit/json_spirit_reader.h"

SET_SUBSYS(osd);

namespace bpo = boost::program_options;
using crimson::common::sharded_conf;
using crimson::common::local_conf;

using namespace crimson::tools::kvstore;

// Helper function to convert binary data to readable format
std::string cleanbin(const std::string& str) {
  // Check if string contains non-printable characters
  for (char c : str) {
    if (std::iscntrl(c)) {
      // Convert to base64
      ceph::bufferlist bl;
      bl.append(str);
      ceph::bufferlist b64;
      bl.encode_base64(b64);
      return "Base64:" + std::string(b64.c_str(), b64.length());
    }
  }
  return str;
}

std::string cleanbin_tmp(std::string_view str_view) {
    std::string str(str_view);
    return cleanbin(str);
}

static bool outistty = false;

enum class operation_type_t {
  // PG-level operations (--op)
  LIST_PGS,
  LIST_OBJECTS,
  INFO,

  // Object-level operations (positional arguments)
  GET_BYTES,
  SET_BYTES,
  GET_ATTR,
  SET_ATTR,
  RM_ATTR,
  LIST_ATTRS,
  GET_OMAP,
  SET_OMAP,
  RM_OMAP,
  LIST_OMAP,
  GET_OMAPHDR,
  SET_OMAPHDR,
  REMOVE,
  REMOVEALL,
  DUMP,
  SET_SIZE,
  CLEAR_DATA_DIGEST,
  CORRUPT_INFO,
  CLEAR_SNAPSET,

  // Device-inspection operations (--op)
  DUMP_SUPERBLOCK,

  // Maintenance operations (--op)
  GC,
};

std::string to_string(operation_type_t op) {
  switch (op) {
    case operation_type_t::LIST_PGS: return "list-pgs";
    case operation_type_t::LIST_OBJECTS: return "list-objects";
    case operation_type_t::INFO: return "info";
    case operation_type_t::GET_BYTES: return "get-bytes";
    case operation_type_t::SET_BYTES: return "set-bytes";
    case operation_type_t::GET_ATTR: return "get-attr";
    case operation_type_t::SET_ATTR: return "set-attr";
    case operation_type_t::RM_ATTR: return "rm-attr";
    case operation_type_t::LIST_ATTRS: return "list-attrs";
    case operation_type_t::GET_OMAP: return "get-omap";
    case operation_type_t::SET_OMAP: return "set-omap";
    case operation_type_t::RM_OMAP: return "rm-omap";
    case operation_type_t::LIST_OMAP: return "list-omap";
    case operation_type_t::GET_OMAPHDR: return "get-omaphdr";
    case operation_type_t::SET_OMAPHDR: return "set-omaphdr";
    case operation_type_t::REMOVE: return "remove";
    case operation_type_t::REMOVEALL: return "removeall";
    case operation_type_t::DUMP: return "dump";
    case operation_type_t::SET_SIZE: return "set-size";
    case operation_type_t::CLEAR_DATA_DIGEST: return "clear-data-digest";
    case operation_type_t::CORRUPT_INFO: return "corrupt-info";
    case operation_type_t::CLEAR_SNAPSET: return "clear-snapset";
    case operation_type_t::DUMP_SUPERBLOCK: return "dump-superblock";
    case operation_type_t::GC: return "gc";
    default: return "unknown";
  }
}

tl::expected<operation_type_t, std::string> parse_pg_operation(const std::string& op_str) {
  if (op_str == "list-pgs") return operation_type_t::LIST_PGS;
  if (op_str == "list") return operation_type_t::LIST_OBJECTS;
  if (op_str == "info") return operation_type_t::INFO;
  if (op_str == "dump-superblock") return operation_type_t::DUMP_SUPERBLOCK;
  if (op_str == "gc") return operation_type_t::GC;
  return tl::unexpected("Unsupported PG operation: " + op_str);
}

tl::expected<operation_type_t, std::string> parse_object_operation(const std::string& objcmd) {
  if (objcmd == "get-bytes") return operation_type_t::GET_BYTES;
  if (objcmd == "set-bytes") return operation_type_t::SET_BYTES;
  if (objcmd == "get-attr") return operation_type_t::GET_ATTR;
  if (objcmd == "set-attr") return operation_type_t::SET_ATTR;
  if (objcmd == "rm-attr") return operation_type_t::RM_ATTR;
  if (objcmd == "list-attrs") return operation_type_t::LIST_ATTRS;
  if (objcmd == "get-omap") return operation_type_t::GET_OMAP;
  if (objcmd == "set-omap") return operation_type_t::SET_OMAP;
  if (objcmd == "rm-omap") return operation_type_t::RM_OMAP;
  if (objcmd == "list-omap") return operation_type_t::LIST_OMAP;
  if (objcmd == "get-omaphdr") return operation_type_t::GET_OMAPHDR;
  if (objcmd == "set-omaphdr") return operation_type_t::SET_OMAPHDR;
  if (objcmd == "remove") return operation_type_t::REMOVE;
  if (objcmd == "removeall") return operation_type_t::REMOVEALL;
  if (objcmd == "dump") return operation_type_t::DUMP;
  if (objcmd == "set-size") return operation_type_t::SET_SIZE;
  if (objcmd == "clear-data-digest") return operation_type_t::CLEAR_DATA_DIGEST;
  if (objcmd == "corrupt-info") return operation_type_t::CORRUPT_INFO;
  if (objcmd == "clear-snapset") return operation_type_t::CLEAR_SNAPSET;
  return tl::unexpected("Unknown object command: " + objcmd);
}

struct operation_params_t {
  operation_type_t op;
  std::optional<spg_t> pgid;
  std::optional<std::string> object;
  bool head = false;
  std::optional<std::string> key;
  std::optional<std::string> omap_start;
  std::optional<std::string> file;
  std::optional<uint64_t> size;
  bool force = false;
};

struct objectstore_config_t {
  // Basic parameters
  std::string data_path;
  std::string dev_path;
  std::string device_type;
  std::string type;
  std::string format;
  std::string pgid_str;
  std::string op;
  std::string file;
  std::string namespace_;

  // Positional arguments
  std::string object;
  std::string objcmd;
  std::string arg1;
  std::string arg2;

  // Flags
  bool debug = false;
  bool force = false;
  bool tty = false;
  bool head = false;

  // Internal state
  std::optional<operation_params_t> operation;
  coll_t coll;
  spg_t pgid;
  ghobject_t ghobj;

  void populate_options(bpo::options_description &desc) {
    desc.add_options()
      ("help", "produce help message")
      ("type", bpo::value<std::string>(&type)->default_value("seastore"),
       "store type, default: seastore")
      ("data-path", bpo::value<std::string>(&data_path),
       "path to object store, mandatory")
      ("dev-path", bpo::value<std::string>(&dev_path),
       "path to device file (alternative to --data-path for dump-superblock)")
      ("device-type", bpo::value<std::string>(&device_type)->default_value("SSD"),
       "path to object store, defualt: SSD")
      ("pgid", bpo::value<std::string>(&pgid_str),
       "PG id, mandatory for info operation")
      ("op", bpo::value<std::string>(&op),
       "Arg is one of [info, list, list-pgs, dump-superblock]")
      ("head", bpo::bool_switch(&head),
       "Restrict to head object (snapid == CEPH_NOSNAP)")
      ("file", bpo::value<std::string>(&file),
       "path of file to read from or write to")
      ("format", bpo::value<std::string>(&format)->default_value("json-pretty"),
       "Output format which may be json, json-pretty, xml, xml-pretty. defualt: json pretty")
      ("debug", bpo::bool_switch(&debug),
       "Set seastar logger level to debug. default: error)")
      ("force", bpo::bool_switch(&force),
       "Ignore some types of errors and proceed with operation - USE WITH CAUTION")
      ("tty", bpo::bool_switch(&tty),
       "Treat stdout as a tty (no binary data)")
      ("namespace", bpo::value<std::string>(&namespace_),
       "Specify namespace when searching for objects")
      ;
  }
};

tl::expected<spg_t, std::string> parse_pgid(const std::string& pgid_str) {
  spg_t pgid;
  if (!pgid.parse(pgid_str.c_str())) {
    return tl::unexpected("Invalid pgid: " + pgid_str);
  }
  return pgid;
}

int get_whoami(const std::string &data_path) {
  char fn[PATH_MAX];
  snprintf(fn, sizeof(fn), "%s/whoami", data_path.c_str());
  int fd = ::open(fn, O_RDONLY);
  if (fd >= 0) {
    bufferlist bl;
    bl.read_fd(fd, 64);
    std::string s(bl.c_str(), bl.length());
    int whoami = atoi(s.c_str());
    return whoami;
  }
  return -1;
}

std::string get_pgid_str_from_coll(const coll_t& coll) {
  std::string coll_str = fmt::format("{}", coll);
  auto pos = coll_str.find('_');
  if (pos != std::string::npos) {
    return coll_str.substr(0, pos);
  }
  return coll_str;
}

class ObjectAction {
public:
  virtual ~ObjectAction() = default;
  virtual seastar::future<> call(
    const coll_t& coll,
    seastar::shard_id shard_id,
    const ghobject_t& ghobj) = 0;
};

struct FoundObject {
  coll_t coll;
  ghobject_t ghobj;
  seastar::shard_id shard_id;
};

class LookupGhobject : public ObjectAction {
public:
  explicit LookupGhobject(
    std::string_view name,
    std::optional<std::string_view> nspace = std::nullopt,
    bool head_only = false)
    : name(name), nspace(nspace), head_only(head_only) {}

  seastar::future<> call(
    const coll_t& coll,
    seastar::shard_id shard_id,
    const ghobject_t& ghobj) override {
    if ((name.empty() || ghobj.hobj.oid.name == name) &&
        (!nspace.has_value() || ghobj.hobj.nspace == *nspace) &&
        (!head_only || ghobj.hobj.snap == CEPH_NOSNAP)) {
      objects.push_back({coll, ghobj, shard_id});
    }
    return seastar::now();
  }

  std::vector<FoundObject> objects;
private:
  std::string_view name;
  std::optional<std::string_view> nspace;
  bool head_only;
};

class PrintObjectAction : public ObjectAction {
public:
  seastar::future<> call(
    const coll_t& coll,
    seastar::shard_id shard_id,
    const ghobject_t& ghobj) override {
    std::stringstream ss;
    std::unique_ptr<Formatter> obj_formatter(Formatter::create("json"));
    obj_formatter->dump_object("obj", ghobj);
    obj_formatter->flush(ss);
    std::string obj_json = ss.str();
    if (!obj_json.empty() && obj_json.back() == '\n') {
      obj_json.pop_back();
    }
    fmt::println(std::cout, R"(["{}",{}])""", get_pgid_str_from_coll(coll), obj_json);
    return seastar::now();
  }
};

static seastar::future<int> action_on_all_objects(
  StoreTool& st,
  ObjectAction& action,
  std::optional<spg_t> pgid_filter = std::nullopt)
{
  auto pgs = co_await st.list_pgs();

  for (const auto& [coll, shard_info] : pgs) {
    auto [shard_id, store_index] = shard_info;
    if (pgid_filter.has_value()) {
      spg_t cand_pgid;
      if (!coll.is_pg(&cand_pgid)) {
        continue;
      }
      // without a shard: all shards of the PG that this OSD has
      if (pgid_filter->is_no_shard() ? cand_pgid.pgid != pgid_filter->pgid
                                     : cand_pgid != *pgid_filter) {
        continue;
      }
    }

    st.set_shard_id(shard_id);
    ghobject_t next;
    do {
      auto [objs, next_obj] = co_await st.list_objects(coll, next);
      next = next_obj;
      for (const auto& obj : objs) {
        co_await action.call(coll, shard_id, obj);
      }
    } while (next != ghobject_t::get_max());
  }
  co_return 0;
}

static seastar::future<bool> find_shard_for_object(
  StoreTool& st,
  objectstore_config_t& config,
  const std::string& object_type)
{
  auto pgs = co_await st.list_pgs();
  auto it = std::find_if(pgs.begin(), pgs.end(),
                         [&config](const auto& pg) { return pg.first == config.coll; });
  if (it == pgs.end()) {
    fmt::println(std::cerr, "PG '{}' not found for {} object", config.coll, object_type);
    co_return false;
  }
  st.set_shard_id(it->second.first);
  co_return true;
}

static seastar::future<bool> resolve_operation_parameters(
  StoreTool& st,
  objectstore_config_t& config)
{
  auto& op = config.operation.value();

  // 1. Resolve PGID if present (from --pgid)
  if (op.pgid.has_value()) {
    config.pgid = *op.pgid;
    config.coll = coll_t(config.pgid);
  }

  // 2. Handle empty object case
  if (!op.object.has_value() || op.object->empty()) {
    if (op.op == operation_type_t::LIST_OBJECTS) {
      co_return true;  // No object resolution needed for list-all operation
    }
    if (!op.pgid.has_value()) {
      fmt::println(std::cerr, "PG ID is required for pgmeta operations");
      co_return false;
    }
    // not to stdout, where the caller expects the result
    fmt::println(std::cerr, "object name is empty, use pgmeta oid");
    config.ghobj = config.pgid.make_pgmeta_oid();

    // Find shard for pgmeta object
    co_return co_await find_shard_for_object(st, config, "pgmeta");
  } else if (op.object.has_value() &&
             *op.object == ghobject_t::SNAPMAPPER_OID &&
             op.pgid.has_value()) {
    // "snapmapper" is a magic object name: resolve it directly via
    // spg_t::make_snapmapper_oid() so the correct namespace
    // (".internal_pg_local") is used.  A plain LookupGhobject search
    // would miss it because it lives in a non-default namespace.
    config.ghobj = config.pgid.make_snapmapper_oid();
    co_return co_await find_shard_for_object(st, config, "snapmapper");
  } else {
    // 3. Handle non-empty object specification
    ghobject_t parsed_obj;
    bool is_json = false;
    std::optional<spg_t> parsed_pgid;

    try {
      json_spirit::Value json_val;
      if (json_spirit::read(*op.object, json_val)) {
        // Check if it's an array format: ["pgid", {object}]
        if (json_val.type() == json_spirit::array_type) {
          auto& arr = json_val.get_array();
          if (arr.size() == 2) {
            // Extract PG ID from first element
            std::string pgid_str = arr[0].get_str();
            spg_t pgid;
            if (pgid.parse(pgid_str.c_str())) {
              parsed_pgid = pgid;
            }
            // Extract object from second element
            parsed_obj.decode(arr[1]);
            is_json = true;
          }
        } else {
          // Direct object JSON format
          parsed_obj.decode(json_val);
          is_json = true;
        }
      }
    } catch (...) {
      is_json = false;
    }

    if (is_json) {
      // JSON object specification
      config.ghobj = parsed_obj;

      // Use parsed pgid if available, otherwise require it from command line
      if (parsed_pgid.has_value()) {
        op.pgid = parsed_pgid;
      } else if (!op.pgid.has_value()) {
        fmt::println(std::cerr, "PG ID is required when object is specified as JSON");
        co_return false;
      }
      // the PG can be given without the shard, but the object of an erasure
      // coded PG has it
      config.pgid = spg_t(op.pgid->pgid, config.ghobj.shard_id);
      config.coll = coll_t(config.pgid);

      // Find shard for JSON object
      co_return co_await find_shard_for_object(st, config, "JSON");
    } else {
      // Object name lookup
      // For LIST_OBJECTS operation, we don't need to resolve to a single object
      // The filtering will be done during the list operation itself
      if (op.op == operation_type_t::LIST_OBJECTS) {
        co_return true;  // Object name will be used for filtering during list
      }

      LookupGhobject lookup(*op.object, config.namespace_, op.head);
      co_await action_on_all_objects(st, lookup, op.pgid);

      if (lookup.objects.empty()) {
        fmt::println(std::cerr, "Object '{}' not found. If this object is in a non-default namespace, please specify it with --namespace.", *op.object);
        co_return false;
      }
      if (lookup.objects.size() > 1) {
        fmt::println(std::cerr, "Found {} objects with name '{}', please specify pgid or use JSON format",
                      lookup.objects.size(), *op.object);
        co_return false;
      }

      // Name lookup successful - object and shard are already resolved
      const auto& found = lookup.objects.front();
      config.ghobj = found.ghobj;
      config.coll = found.coll;
      spg_t found_spg;
      if (found.coll.is_pg(&found_spg)) {
        config.pgid = found_spg;
        op.pgid = found_spg;
      }
      st.set_shard_id(found.shard_id);
      co_return true;  // Name lookup provides complete resolution
    }
  }
}

void print_usage(const bpo::options_description& desc) {
  std::cout << std::endl;
  std::cout << desc << std::endl;
  std::cout << std::endl;
  std::cout << "Positional syntax:" << std::endl;
  std::cout << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> (get|set)-bytes [file]" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> set-(attr|omap) <key> [file]" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> (get|rm)-(attr|omap) <key>" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> (get|set)-omaphdr [file]" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> list-attrs" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> list-omap" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> remove|removeall" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> dump" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> set-size" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> clear-data-digest" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> corrupt-info" << std::endl;
  std::cout << "crimson-objectstore-tool ... <object> clear-snapset [corrupt]" << std::endl;
  std::cout << std::endl;
  std::cout << "<object> can be a JSON object description as displayed" << std::endl;
  std::cout << "by --op list." << std::endl;
  std::cout << "<object> can be an object name which will be looked up in all" << std::endl;
  std::cout << "the OSD's PGs." << std::endl;
  std::cout << "<object> can be the empty string ('') which with a provided pgid " << std::endl;
  std::cout << "specifies the pgmeta object" << std::endl;
  std::cout << std::endl;
  std::cout << "The optional [file] argument will read stdin or write stdout" << std::endl;
  std::cout << "if not specified or if '-' specified." << std::endl;
}

static void dump_superblock(
  Formatter& formatter,
  const crimson::os::seastore::device_superblock_t& sb)
{
  formatter.open_object_section("superblock");

  {
    // Display the magic as a printable string (from the on-disk constant)
    const auto& magic = crimson::os::seastore::CRIMSON_DEVICE_SUPERBLOCK_MAGIC;
    std::string magic_str(reinterpret_cast<const char*>(magic.data()),
			  crimson::os::seastore::SUPERBLOCK_MAGIC_SIZE);
    auto pos = magic_str.find('\0');
    if (pos != std::string::npos)
      magic_str.resize(pos);
    formatter.dump_string("magic", magic_str);
  }
  formatter.dump_unsigned("version", sb.version);
  formatter.dump_unsigned("shard_num", sb.shard_num);
  formatter.dump_unsigned("segment_size", sb.segment_size);
  formatter.dump_unsigned("block_size", sb.block_size);

  // config
  {
    Formatter::ObjectSection config_section(formatter, "config");
    formatter.dump_bool("major_dev", sb.config.major_dev);
    formatter.dump_format(
        "spec_magic", "0x%lx", static_cast<uint64_t>(sb.config.spec.magic));
    formatter.dump_stream("spec_dtype") << sb.config.spec.dtype;
    formatter.dump_unsigned("spec_id", sb.config.spec.id);
    formatter.dump_stream("meta") << sb.config.meta;

    // cache devices (in the config)
    {
      Formatter::ArraySection secondary_devices_section(
          formatter, "cache_devices");
      for (const auto& [dev_id, spec] : sb.config.cache_devices) {
        Formatter::ObjectSection device_section(formatter, "device");
        formatter.dump_unsigned("device_id", dev_id);
        formatter.dump_format(
            "magic", "0x%lx", static_cast<uint64_t>(spec.magic));
        formatter.dump_stream("dtype") << spec.dtype;
      }
    }
  }

  // rbm
  {
    Formatter::ObjectSection rbm_section(formatter, "rbm");
    formatter.dump_unsigned("total_size", sb.total_size);
    formatter.dump_unsigned("journal_size", sb.journal_size);
    formatter.dump_unsigned("crc", sb.crc);
    formatter.dump_unsigned("feature", sb.feature);
    formatter.dump_unsigned("nvme_block_size", sb.nvme_block_size);
  }

  // zbd
  {
    Formatter::ObjectSection zbd_section(formatter, "zbd");
    formatter.dump_unsigned("segment_capacity", sb.segment_capacity);
    formatter.dump_unsigned("zones_per_segment", sb.zones_per_segment);
    formatter.dump_unsigned("zone_size", sb.zone_size);
    formatter.dump_unsigned("zone_capacity", sb.zone_capacity);
  }

  // shards
  {
    Formatter::ArraySection shards_section(formatter, "shards");
    for (auto i = 0u; i < sb.shard_infos.size(); ++i) {
      const auto& si = sb.shard_infos[i];
      Formatter::ObjectSection shard_section(formatter, "shard");
      formatter.dump_unsigned("shard", i);
      formatter.dump_unsigned("size", si.size);
      formatter.dump_unsigned("segments", si.segments);
      formatter.dump_unsigned("first_segment_offset", si.first_segment_offset);
      formatter.dump_unsigned("tracker_offset", si.tracker_offset);
      formatter.dump_unsigned("start_offset", si.start_offset);
    }
  }

  formatter.close_section();
  formatter.flush(std::cout);
}

class SeastoreMetaReader {
private:
  std::string m_data_path;
  std::string m_dev_path;
  std::string m_device_type;

  std::string get_block_path() const {
    if (!m_dev_path.empty()) {
      return m_dev_path;
    }
    return m_data_path + "/block";
  }

public:
  explicit SeastoreMetaReader(
    const std::string& data_path,
    const std::string& device_type,
    const std::string& dev_path = {})
    : m_data_path(data_path)
    , m_dev_path(dev_path)
    , m_device_type(device_type) {}

  tl::expected<crimson::os::seastore::device_superblock_t, std::string> load_seastore_superblock() {
    try {
      std::string block_path = get_block_path();

      // Read enough to cover the superblock — 64KiB should be plenty
      // for any device type.
      constexpr size_t read_size = 64 * 1024;

      std::ifstream file(block_path, std::ios::binary);
      if (!file.is_open()) {
        return tl::unexpected("Could not open block file: " + block_path);
      }

      std::vector<char> buf(read_size);
      file.read(buf.data(), read_size);
      const auto nread = file.gcount();
      if (nread == 0) {
        return tl::unexpected("Could not read superblock from " + block_path);
      }

      using crimson::os::seastore::superblock_magic_t;
      using crimson::os::seastore::CRIMSON_DEVICE_SUPERBLOCK_MAGIC;
      using crimson::os::seastore::SUPERBLOCK_MAGIC_SIZE;
      using crimson::os::seastore::SUPERBLOCK_HEADER_PREFIX;

      // Both Crimson and BlueStore devices share the same on-disk prefix
      // layout: a 23-byte magic at offset 0, 37 bytes of type-specific
      // data, and DENC-encoded content starting at offset 60.
      if (static_cast<size_t>(nread) < SUPERBLOCK_HEADER_PREFIX) {
        return tl::unexpected("file too small for superblock header: " + block_path);
      }

      // Extract the 23-byte magic at offset 0
      superblock_magic_t disk_magic;
      std::memcpy(disk_magic.data(), buf.data(), SUPERBLOCK_MAGIC_SIZE);

      // BlueStore uses "bluestore block device\n" — same 23-byte size
      static constexpr char bluestore_magic[] = "bluestore block device\n";
      static_assert(sizeof(bluestore_magic) - 1 == SUPERBLOCK_MAGIC_SIZE);

      if (disk_magic != CRIMSON_DEVICE_SUPERBLOCK_MAGIC) {
        if (std::memcmp(disk_magic.data(), bluestore_magic,
                        SUPERBLOCK_MAGIC_SIZE) == 0) {
          return tl::unexpected(
            block_path + " is a BlueStore device, not a Crimson device");
        }
        return tl::unexpected("unrecognized device magic in " + block_path);
      }

      // Decode DENC superblock from offset 60
      bufferlist bl;
      bl.append(buf.data() + SUPERBLOCK_HEADER_PREFIX,
		nread - SUPERBLOCK_HEADER_PREFIX);
      auto bliter = bl.cbegin();

      crimson::os::seastore::device_superblock_t superblock;
      try {
        decode(superblock, bliter);
      } catch (const std::exception& e) {
        return tl::unexpected(
          "failed to decode superblock from " + block_path + ": " + e.what());
      }

      return superblock;

    } catch (const std::exception& e) {
      return tl::unexpected("Could not read seastore superblock: " + std::string(e.what()));
    } catch (...) {
      return tl::unexpected("Could not read seastore superblock: unknown error");
    }
  }

  tl::expected<unsigned int, std::string> get_shard_count() {
    auto superblock_result = load_seastore_superblock();
    if (!superblock_result) {
      return tl::unexpected(superblock_result.error());
    }

    // fmt::println(std::cout, "Read shard count from storage: {}", superblock_result->shard_num);
    return superblock_result->shard_num;
  }
};

static tl::expected<unsigned int, std::string>
read_shard_count_from_storage(const std::string& data_path,
                              const std::string& type,
                              const std::string& device_type)
{
  if (type != "seastore") {
    return tl::unexpected("Store type not supported for shard count reading");
  }

  SeastoreMetaReader meta_reader(data_path, device_type);
  return meta_reader.get_shard_count();
}

static tl::expected<std::vector<std::string>, std::string>
get_seastar_args_from_storage(const objectstore_config_t& config)
{
  auto shard_count_result = read_shard_count_from_storage(config.data_path,
                                                          config.type,
                                                          config.device_type);

  if (!shard_count_result) {
    return tl::unexpected(shard_count_result.error());
  }

  // seastore case with valid shard count
  std::vector<std::string> seastar_args;
  seastar_args.emplace_back("--smp");
  seastar_args.emplace_back(std::to_string(*shard_count_result));
  seastar_args.emplace_back("--thread-affinity");
  seastar_args.emplace_back("0");

  // fmt::println(std::cout, "Using shard configuration from storage: --smp {}", *shard_count_result);
  return seastar_args;
}

seastar::future<int> write_output(
  const std::optional<std::string>& file_path,
  const std::string& data)
{
  if (file_path.has_value() && *file_path != "-") {
    std::ofstream outfile(file_path.value(), std::ios::binary);
    if (!outfile) {
      fmt::println(std::cerr, "Failed to open output file '{}'", *file_path);
      return seastar::make_ready_future<int>(EXIT_FAILURE);
    }
    outfile.write(data.data(), data.size());
  } else {
    std::cout.write(data.data(), data.size());
  }
  return seastar::make_ready_future<int>(EXIT_SUCCESS);
}

tl::expected<std::string, int> read_input(
  const std::optional<std::string>& file_path)
{
  std::string input_data;
  if (file_path.has_value() && *file_path != "-") {
    std::ifstream infile(file_path.value(), std::ios::binary);
    if (!infile.is_open()) {
      fmt::println(std::cerr, "failed to open input-file '{}'", file_path.value());
      return tl::unexpected(EXIT_FAILURE);
    }
    std::stringstream buffer;
    buffer << infile.rdbuf();
    input_data = buffer.str();
  } else {
    if (isatty(STDIN_FILENO) && (!file_path.has_value() || *file_path != "-")) {
      fmt::println(std::cerr, "stdin is a tty and no file specified");
      return tl::unexpected(EXIT_FAILURE);
    }
    std::stringstream buffer;
    buffer << std::cin.rdbuf();
    input_data = buffer.str();
  }
  return input_data;
}

seastar::future<int> run_tool(StoreTool& st, objectstore_config_t& config) {
  std::unique_ptr<Formatter> formatter(
    Formatter::create(config.format));

  if (!config.operation.has_value()) {
    fmt::println(std::cerr, "No operation specified");
    co_return EXIT_FAILURE;
  }

  // Resolve object and pgid before executing operations
  if (config.operation->op != operation_type_t::LIST_PGS &&
      config.operation->op != operation_type_t::DUMP_SUPERBLOCK &&
      config.operation->op != operation_type_t::GC) {
    bool resolved = co_await resolve_operation_parameters(st, config);
    if (!resolved) {
      co_return EXIT_FAILURE;
    }
  }

  const auto& op = config.operation.value();

  switch (op.op) {
    case operation_type_t::LIST_PGS: {
      auto pgs = co_await st.list_pgs();
      std::set<std::string> pgid_strs;
      for (const auto& pg : pgs) {
        // not the collection of the OSD itself
        if (spg_t pgid; pg.first.is_pg(&pgid)) {
          pgid_strs.insert(get_pgid_str_from_coll(pg.first));
        }
      }
      for (const auto& pgid_str : pgid_strs) {
        fmt::println(std::cout, "{}", pgid_str);
      }
      break;
    }

    case operation_type_t::DUMP_SUPERBLOCK: {
      SeastoreMetaReader reader(
          config.data_path, config.device_type, config.dev_path);
      auto sb_result = reader.load_seastore_superblock();
      if (!sb_result) {
        fmt::println(std::cerr, "{}", sb_result.error());
        co_return EXIT_FAILURE;
      }
      dump_superblock(*formatter.get(), *sb_result);
      break;
    }

    case operation_type_t::INFO: {
      auto info = co_await st.get_pg_info(config.coll);
      if (!info) {
        co_return EXIT_FAILURE;
      }
      formatter->open_object_section("info");
      info->dump(formatter.get());
      formatter->close_section();
      formatter->flush(std::cout);
      break;
    }

    case operation_type_t::LIST_OBJECTS: {
      // If an object name is specified, filter by that name
      if (op.object.has_value() && !op.object->empty()) {
        LookupGhobject lookup(*op.object, config.namespace_, op.head);
        co_await action_on_all_objects(st, lookup, op.pgid);

        // Print the found objects
        for (const auto& found : lookup.objects) {
          std::stringstream ss;
          std::unique_ptr<Formatter> obj_formatter(Formatter::create("json"));
          obj_formatter->dump_object("obj", found.ghobj);
          obj_formatter->flush(ss);
          std::string obj_json = ss.str();
          if (!obj_json.empty() && obj_json.back() == '\n') {
            obj_json.pop_back();
          }
          fmt::println(std::cout, R"(["{}",{}])", get_pgid_str_from_coll(found.coll), obj_json);
        }
      } else {
        // No object name specified, list all objects
        PrintObjectAction print_action;
        co_await action_on_all_objects(st, print_action, op.pgid);
      }
      break;
    }

    case operation_type_t::LIST_OMAP: {

      std::function<ObjectStore::omap_iter_ret_t(std::string_view, std::string_view)> callback =
        [] (std::string_view key, std::string_view value) {
        if (outistty) {
          std::string cleaned_key = cleanbin_tmp(key);
          fmt::println(std::cout, "{}", cleaned_key);
        } else {
          fmt::println(std::cout, "{}", key);
        }
        return ObjectStore::omap_iter_ret_t::NEXT;
      };

      co_await st.omap_iterate(config.coll, config.ghobj, op.omap_start, callback);

      break;
    }

    case operation_type_t::SET_OMAP: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "key is required for set-omap");
        co_return EXIT_FAILURE;
      }

      auto omap_value_result = read_input(op.file);
      if (!omap_value_result) {
        co_return omap_value_result.error();
      }

      bool success = co_await st.set_omap(
        config.coll, config.ghobj,
        op.key.value(), *omap_value_result);
      if (success) {
        fmt::println(std::cout, "set omap success: key={}, value size={}",
          op.key.value(), omap_value_result->size());
      } else {
        fmt::println(std::cerr, "set omap failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::GET_OMAP: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "key is required for get-omap");
        co_return EXIT_FAILURE;
      }
      std::string omap_value = co_await st.get_omap(
        config.coll, config.ghobj, op.key.value());
      co_return co_await write_output(op.file, omap_value);
    }

    case operation_type_t::RM_OMAP: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "omap-key is required for rm-omap");
        co_return EXIT_FAILURE;
      }
      bool success = co_await st.remove_omap(
        config.coll, config.ghobj, op.key.value());
      if (success) {
        fmt::println(std::cout, "remove omap success: key={}",
          op.key.value());
      } else {
        fmt::println(std::cerr, "remove omap failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::GET_OMAPHDR: {
      std::string header = co_await st.get_omap_header(
        config.coll, config.ghobj);
      co_return co_await write_output(op.file, header);
    }

    case operation_type_t::SET_OMAPHDR: {
      auto header_result = read_input(op.file);
      if (!header_result) {
        co_return header_result.error();
      }

      bool success = co_await st.set_omap_header(
        config.coll, config.ghobj, *header_result);
      if (success) {
        fmt::println(std::cout, "set omap header success: size={}",
          header_result->size());
      } else {
        fmt::println(std::cerr, "set omap header failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::LIST_ATTRS: {
      auto attrs_result = co_await st.get_attrs(config.coll, config.ghobj);
      if (!attrs_result) {
        fmt::println(std::cerr, "Error listing attributes: {}", attrs_result.error());
        co_return EXIT_FAILURE;
      }
      const auto& attrs = *attrs_result;

      for (const auto& attr : attrs) {
        std::string key = attr.first;
        if (outistty) {
          key = cleanbin(key);
        }
        fmt::println(std::cout, "{}", key);
      }
      break;
    }

    case operation_type_t::SET_ATTR: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "key is required for set-attr");
        co_return EXIT_FAILURE;
      }
      auto attr_value_result = read_input(op.file);
      if (!attr_value_result) {
        co_return attr_value_result.error();
      }
      bool success = co_await st.set_attr(
        config.coll, config.ghobj,
        op.key.value(), *attr_value_result);
      if (success) {
        fmt::println(std::cout, "set attr success: key={}, value size={}",
          op.key.value(), attr_value_result->size());
      } else {
        fmt::println(std::cerr, "set attr failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::GET_ATTR: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "key is required for get-attr");
        co_return EXIT_FAILURE;
      }
      auto attr_result = co_await st.get_attr(
        config.coll, config.ghobj, op.key.value());

      if (!attr_result) {
        fmt::println(std::cerr, "Error reading attribute '{}': {}",
                     op.key.value(), attr_result.error());
        co_return EXIT_FAILURE;
      }

      std::string output_value = *attr_result;
      if (outistty) {
        output_value = cleanbin(output_value);
        if (!output_value.empty() && output_value.back() != '\n') {
          output_value.push_back('\n');
        }
      }
      co_return co_await write_output(op.file, output_value);
    }

    case operation_type_t::RM_ATTR: {
      if (!op.key.has_value()) {
        fmt::println(std::cerr, "key is required for rm-attr");
        co_return EXIT_FAILURE;
      }
      bool success = co_await st.remove_attr(
        config.coll, config.ghobj, op.key.value());
      if (success) {
        fmt::println(std::cout, "remove attr success: key={}",
          op.key.value());
      } else {
        fmt::println(std::cerr, "remove attr failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::GET_BYTES: {
      std::string object_data = co_await st.get_bytes(config.coll, config.ghobj);
      co_return co_await write_output(op.file, object_data);
    }

    case operation_type_t::SET_BYTES: {
      auto object_data_result = read_input(op.file);
      if (!object_data_result) {
        co_return object_data_result.error();
      }

      bool success = co_await st.set_bytes(config.coll, config.ghobj, *object_data_result);
      if (success) {
        fmt::println(std::cout, "set bytes success: data size={}", object_data_result->size());
      } else {
        fmt::println(std::cerr, "set bytes failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::REMOVE: {
      bool success = co_await st.remove_object(config.coll, config.ghobj, false, op.force);
      if (success) {
        fmt::println(std::cout, "remove object success");
      } else {
        fmt::println(std::cerr, "remove object failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::REMOVEALL: {
      bool success = co_await st.remove_object(config.coll, config.ghobj, true, op.force);
      if (success) {
        fmt::println(std::cout, "remove object and clones success");
      } else {
        fmt::println(std::cerr, "remove object and clones failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::DUMP: {
      std::string dump_info = co_await st.dump_object_info(config.coll, config.ghobj);
      co_return co_await write_output(op.file, dump_info);
    }

    case operation_type_t::SET_SIZE: {
      if (!op.size.has_value()) {
        fmt::println(std::cerr, "size is required for set-size");
        co_return EXIT_FAILURE;
      }
      bool success = co_await st.set_object_size(config.coll, config.ghobj, op.size.value());
      if (success) {
        fmt::println(std::cout, "set object size success: size={}", op.size.value());
      } else {
        fmt::println(std::cerr, "set object size failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::CLEAR_DATA_DIGEST: {
      bool success = co_await st.clear_data_digest(config.coll, config.ghobj);
      if (success) {
        fmt::println(std::cout, "clear data digest success");
      } else {
        fmt::println(std::cerr, "clear data digest failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::CORRUPT_INFO: {
      bool success = co_await st.corrupt_info(config.coll, config.ghobj);
      if (success) {
        fmt::println(std::cout, "corrupt info success");
      } else {
        fmt::println(std::cerr, "corrupt info failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::CLEAR_SNAPSET: {
      bool success = co_await st.clear_snapset(config.coll, config.ghobj, config.arg1);
      if (success) {
        fmt::println(std::cout, "clear snapset success");
      } else {
        fmt::println(std::cerr, "clear snapset failed");
        co_return EXIT_FAILURE;
      }
      break;
    }

    case operation_type_t::GC: {
      co_await st.do_gc();
      break;
    }

    default:
      fmt::println(std::cerr, "Operation {} not implemented yet", to_string(op.op));
      co_return EXIT_FAILURE;
  }

  std::cout.flush();
  co_return EXIT_SUCCESS;
}

int main(int argc, const char* argv[])
{
  LOG_PREFIX(OBJECTSTORE_TOOL::main);

  bpo::options_description desc("Allowed options");
  objectstore_config_t config;
  config.populate_options(desc);

  bpo::options_description positional("Positional options");
  positional.add_options()
    ("object", bpo::value<std::string>(&config.object),
     "'' for pgmeta_oid, object name or ghobject in json")
    ("objcmd", bpo::value<std::string>(&config.objcmd),
     "command [(get|set)-bytes, (get|set|rm)-(attr|omap), list-attrs, list-omap, remove, removeall, dump, set-size, clear-data-digest, corrupt-info, clear-snapset]")
    ("arg1", bpo::value<std::string>(&config.arg1), "arg1 based on cmd")
    ("arg2", bpo::value<std::string>(&config.arg2), "arg2 based on cmd")
    ;

  bpo::options_description all;
  all.add(desc).add(positional);

  bpo::positional_options_description pd;
  pd.add("object", 1).add("objcmd", 1).add("arg1", 1).add("arg2", 1);

  bpo::variables_map vm;
  std::vector<std::string> ceph_option_strings;

  try {
    auto parsed = bpo::command_line_parser(argc, argv)
      .options(all)
      .allow_unregistered()
      .positional(pd)
      .run();
    bpo::store(parsed, vm);
    bpo::notify(vm);
    ceph_option_strings = bpo::collect_unrecognized(parsed.options, bpo::include_positional);
  } catch (const bpo::error& e) {
    fmt::println(std::cerr, "Error: {}", e.what());
    print_usage(desc);
    return EXIT_FAILURE;
  }

  if (vm.count("help")) {
    print_usage(desc);
    return EXIT_SUCCESS;
  }

  outistty = isatty(STDOUT_FILENO) || config.tty;

  // Parse operation type
  if (vm.count("objcmd")) {
    // Object-level operation
    auto op_result = parse_object_operation(config.objcmd);
    if (!op_result) {
      fmt::println(std::cerr, "Invalid object command: {}", op_result.error());
      print_usage(desc);
      return EXIT_FAILURE;
    }

    std::optional<spg_t> pgid;
    if (vm.count("pgid")) {
      auto pgid_result = parse_pgid(config.pgid_str);
      if (!pgid_result) {
        fmt::println(std::cerr, "Invalid pgid: {}", pgid_result.error());
        return EXIT_FAILURE;
      }
      pgid = *pgid_result;
    }

    std::optional<std::string> object_str;
    if (vm.count("object")) {
      object_str = config.object;
    }

    operation_params_t params;
    params.op = *op_result;
    params.pgid = pgid;
    params.object = object_str;
    params.head = config.head;
    params.force = config.force;

    if (vm.count("file")) {
        params.file = config.file;
    }

    switch (*op_result) {
      case operation_type_t::GET_OMAP:
      case operation_type_t::RM_OMAP:
      case operation_type_t::GET_ATTR:
      case operation_type_t::RM_ATTR:
        if (!vm.count("arg1")) {
          fmt::println(std::cerr, "Missing key for command {}", config.objcmd);
          return EXIT_FAILURE;
        }
        params.key = config.arg1;
        break;

      case operation_type_t::SET_OMAP:
      case operation_type_t::SET_ATTR:
        if (!vm.count("arg1")) {
          fmt::println(std::cerr, "Missing key for command {}", config.objcmd);
          return EXIT_FAILURE;
        }
        params.key = config.arg1;
        if (vm.count("arg2")) {
          if (params.file.has_value()) {
              fmt::println(std::cerr, "File specified both with --file and positionally, which is ambiguous");
              return EXIT_FAILURE;
          }
          params.file = config.arg2;
        }
        break;

      case operation_type_t::SET_SIZE:
        if (!vm.count("arg1")) {
          fmt::println(std::cerr, "Missing size for command {}", config.objcmd);
          return EXIT_FAILURE;
        }
        try {
          params.size = std::stoull(config.arg1);
        } catch (const std::exception& e) {
          fmt::println(std::cerr, "Invalid size '{}': {}", config.arg1, e.what());
          return EXIT_FAILURE;
        }
        break;

      default:
        // A simple fallback for commands that might take a file argument
        if (vm.count("arg1")) {
            if (params.file.has_value()) {
              fmt::println(std::cerr, "File specified both with --file and positionally, which is ambiguous");
              return EXIT_FAILURE;
            }
          params.file = config.arg1;
        }
        break;
    }
    config.operation = params;
  } else if (vm.count("op")) {
    // PG-level operation
    auto op_result = parse_pg_operation(config.op);
    if (!op_result) {
      fmt::println(std::cerr, "Invalid operation: {}", op_result.error());
      print_usage(desc);
      return EXIT_FAILURE;
    }

    std::optional<spg_t> pgid;
    if (vm.count("pgid")) {
      auto pgid_result = parse_pgid(config.pgid_str);
      if (!pgid_result) {
        fmt::println(std::cerr, "Invalid pgid: {}", pgid_result.error());
        return EXIT_FAILURE;
      }
      pgid = *pgid_result;
    }

    // Check if an object name was provided as a positional argument
    std::optional<std::string> object_str;
    if (vm.count("object")) {
      object_str = config.object;
    }

    config.operation = operation_params_t{
      *op_result,
      pgid,
      object_str,
      config.head,
      std::nullopt,
      std::nullopt,
      std::nullopt,
      std::nullopt,
      config.force
    };
  } else {
    fmt::println(std::cerr, "Must provide --op or object command...");
    print_usage(desc);
    return EXIT_FAILURE;
  }

  // Validate path parameters
  if (vm.count("dev-path") && vm.count("data-path")) {
    fmt::println(std::cerr, "Cannot specify both --data-path and --dev-path");
    return EXIT_FAILURE;
  }

  if (vm.count("dev-path") &&
      config.operation->op != operation_type_t::DUMP_SUPERBLOCK) {
    fmt::println(
        std::cerr, "--dev-path is only supported with --op dump-superblock");
    return EXIT_FAILURE;
  }

  // dump-superblock with --dev-path: no store mount needed
  if (config.operation->op == operation_type_t::DUMP_SUPERBLOCK &&
      vm.count("dev-path")) {
    std::unique_ptr<Formatter> formatter(Formatter::create(config.format));
    SeastoreMetaReader reader({}, config.device_type, config.dev_path);
    auto sb_result = reader.load_seastore_superblock();
    if (!sb_result) {
      fmt::println(std::cerr, "{}", sb_result.error());
      return EXIT_FAILURE;
    }
    dump_superblock(*formatter.get(), *sb_result);
    return EXIT_SUCCESS;
  }

  if (!vm.count("data-path")) {
    fmt::println(std::cerr, "Must provide --data-path");
    print_usage(desc);
    return EXIT_FAILURE;
  }

  auto seastar_args_result = get_seastar_args_from_storage(config);
  if (!seastar_args_result) {
    fmt::println(std::cerr, "{}", seastar_args_result.error());
    return EXIT_FAILURE;
  }
  auto& seastar_args = *seastar_args_result;

  seastar::app_template::seastar_options app_cfg;
  app_cfg.name = "crimson-objectstore-tool";
  app_cfg.auto_handle_sigint_sigterm = true;
  // Only show "Reactor stalled for" above 200ms
  app_cfg.reactor_opts.blocked_reactor_notify_ms.set_default_value(200);
  seastar::app_template app(std::move(app_cfg));

  std::vector<char*> seastar_argv;
  seastar_argv.push_back(const_cast<char*>(argv[0]));
  for (auto& arg : seastar_args) {
    seastar_argv.push_back(const_cast<char*>(arg.c_str()));
  }

  std::vector<const char *> extra_args;
  char osd_name[PATH_MAX];
  if (!config.data_path.empty()) {
    int whoami = get_whoami(config.data_path);
    if (whoami < 0) {
      ERROR("failed to get whoami");
      return -EINVAL;
    }
    extra_args.emplace_back("-n");
    snprintf(osd_name, sizeof(osd_name), "osd.%d", whoami);
    extra_args.emplace_back(&osd_name[0]);
  }

  INFO("parsing early config");
  auto early_config_result = crimson::osd::get_early_config(
    argc, argv, extra_args);
  if (!early_config_result.has_value()) {
    int r = early_config_result.error();
    std::cerr << "do_early_config returned error: " << r << std::endl;
    return r;
  }
  auto &early_config = early_config_result.value();
  INFO("early config parsed successfully");

  try {
    return app.run(
      seastar_argv.size(),
      seastar_argv.data(),
      [&] {
        return seastar::async([&] {
          try {
            sharded_conf().start(
              early_config.init_params.name,
              early_config.cluster_name).get();
            auto stop_conf = seastar::deferred_stop(sharded_conf());
            local_conf().start().get();
            local_conf().parse_config_files(early_config.conf_file_list).get();
            local_conf().parse_env().get();
            local_conf().parse_argv(early_config.ceph_args).get();

            seastar_apps_lib::stop_signal should_stop;
            if (config.debug) {
              seastar::global_logger_registry().set_all_loggers_level(
                seastar::log_level::debug
              );
            } else {
              seastar::global_logger_registry().set_all_loggers_level(
                seastar::log_level::error
              );
            }
            // Read the store type from metadata to ensure we use the correct type
            std::string metadata_type = config.type;
            std::string type_file = config.data_path + "/type";
            std::ifstream type_stream(type_file);
            if (type_stream.good()) {
              std::getline(type_stream, metadata_type);
              if (!metadata_type.empty() && metadata_type != config.type) {
                fmt::println(std::cerr,
                  "Warning: Store type mismatch. Metadata says '{}' but --type is '{}'. Using metadata type.",
                  metadata_type, config.type);
              }
            }

            auto store = crimson::os::FuturizedStore::create(
              metadata_type.empty() ? config.type : metadata_type,
              config.data_path,
              local_conf().get_config_values());
            store->start().get();
            store->mount().handle_error(
              crimson::stateful_ec::assert_failure(
                "error mounting object store in {}",
                config.data_path)
            ).get();
            StoreTool st(std::move(store));
            auto stop_st = seastar::deferred_stop(st);
            int ret = run_tool(st, config).get();
            return ret;
          } catch (...) {
            fmt::println(std::cerr, "startup failed: {}", std::current_exception());
            return EXIT_FAILURE;
          }
        });
      }
    );
  } catch (...) {
    fmt::println(std::cerr, "FATAL: Exception during startup, aborting: {}",
               std::current_exception());
    return EXIT_FAILURE;
  }
}
