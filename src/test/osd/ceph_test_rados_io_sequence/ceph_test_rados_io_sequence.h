#include <boost/asio/io_context.hpp>
#include <boost/program_options.hpp>
#include <optional>
#include <random>
#include <string>
#include <utility>

#include "ProgramOptionReader.h"
#include "common/io_exerciser/DataGenerator.h"
#include "common/io_exerciser/IoOp.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/io_exerciser/Model.h"
#include "common/split.h"
#include "erasure-code/ErasureCodePlugin.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "include/random.h"
#include "librados/librados_asio.h"

using GenerationType = ceph::io_exerciser::data_generation::GenerationType;

/* Overview
 *
 * class SelectObjectSize
 *   Selects min and max object sizes for a test
 *
 * class SelectBlockSize
 *   Selects a block size for a test
 *
 * class SelectNumThreads
 *   Selects number of threads for a test
 *
 * class SelectErasureKM
 *   Selects an EC k and m value for a test
 *
 * class SelectErasureChunkSize
 *   Selects a chunk size/stripe unit for the test
 *
 * class SelectErasurePlugin
 *   Selects an plugin for a test
 *
 * class SelectErasurePacketSize
 *   Selects a packetsize to be used by jerasure
 *
 * class SelectErasureC
 *   Potentially selects a C value to be used for the shec plugin
 *
 * class SelectErasureW
 *   Potentially selects a W value to be used for the jerasure plugin
 *
 * class SelectErasurePool
 *   Selects an EC pool (plugin,k and m) for a test. Also creates the
 *   pool as well.
 *
 * class SelectErasureProfile
 *   Selects an EC profile for a test. Will create one if no name is specified
 *
 * class SelectSeqRange
 *   Selects a sequence or range of sequences for a test
 *
 * class SelectErasurePool
 *   Selects a pool name for a test
 *
 * class TestObject
 *   Runs a test against an object, generating IOSequence
 *   and applying them to an IoExerciser
 *
 * class TestRunner
 *   Determines test type to run, creates and orchestrates automated and
 *   interactive tests as well as creating a test object for each automated test
 *   we want to run in parallel
 *
 * main
 *   Run sequences of I/O with data integrity checking to
 *   one or more objects in parallel. Without arguments
 *   runs a default configuration against one object.
 *   Command arguments can select alternative
 *   configurations. Alternatively running against
 *   multiple objects with --objects <n> will select a
 *   random configuration for all but the first object.
 */

namespace po = boost::program_options;

namespace ceph {
class ErasureCodePlugin;

namespace io_sequence {
namespace tester {
// Choices for min and max object size
inline static constexpr size_t object_size_array_size = 10;
inline constexpr std::array<std::pair<int, int>, object_size_array_size>
    object_size_choices = {{{1, 32},  // Default - best for boundary checking
                          {12, 14},
                          {28, 30},
                          {36, 38},
                          {42, 44},
                          {52, 54},
                          {66, 68},
                          {72, 74},
                          {83, 83},
                          {97, 97}}};

using SelectObjectSize =
    ProgramOptionSelector<std::pair<int, int>,
                          io_sequence::tester::object_size_array_size,
                          io_sequence::tester::object_size_choices>;

// Choices for block size
inline static constexpr int block_size_array_size = 5;
inline constexpr std::array<uint64_t, block_size_array_size> block_size_choices = {
    {2048,  // Default - test boundaries for EC 4K chunk size
     512, 3767, 4096, 32768}};

// Choices for block size
inline static constexpr int block_size_array_size_stable = 2;
inline constexpr std::array<uint64_t, block_size_array_size_stable> block_size_choices_stable = {
  {2048,  // Default - test boundaries for EC 4K chunk size
   32768}};


using SelectBlockSize =
  StableOptionSelector<uint64_t,
                        io_sequence::tester::block_size_array_size,
                        io_sequence::tester::block_size_choices,
                        io_sequence::tester::block_size_array_size_stable,
                        io_sequence::tester::block_size_choices_stable>;

// Choices for number of threads
inline static constexpr int thread_array_size = 4;
inline constexpr std::array<int, thread_array_size> thread_count_choices = {
    {1,  // Default
     2, 4, 8}};

using SelectNumThreads =
    ProgramOptionSelector<int,
                          io_sequence::tester::thread_array_size,
                          io_sequence::tester::thread_count_choices>;

class SelectSeqRange
    : public ProgramOptionReader<std::pair<ceph::io_exerciser ::Sequence,
                                           ceph::io_exerciser ::Sequence>> {
 public:
  SelectSeqRange(po::variables_map& vm);
  const std::pair<ceph::io_exerciser::Sequence, ceph::io_exerciser::Sequence>
  select() override;
};

// Choices for plugin
inline static constexpr int plugin_array_size = 5;
inline constexpr std::array<std::string_view, plugin_array_size>
    plugin_choices = {{"jerasure", "isa", "clay", "shec", "lrc"}};

inline static constexpr int plugin_array_size_stable = 2;
inline constexpr std::array<std::string_view, plugin_array_size_stable>
    plugin_choices_stable = {{"jerasure", "isa"}};

using SelectErasurePlugin =
    StableOptionSelector<std::string_view,
                          io_sequence::tester::plugin_array_size,
                          io_sequence::tester::plugin_choices,
                          io_sequence::tester::plugin_array_size_stable,
                          io_sequence::tester::plugin_choices_stable>;

class SelectErasureKM
    : public ProgramOptionGeneratedSelector<std::pair<int, int>> {
 public:
  SelectErasureKM(std::mt19937_64& rng,
                  po::variables_map& vm,
                  std::string_view plugin,
                  const std::optional<std::string>& technique,
                  bool first_use);

  const std::vector<std::pair<int, int>> generate_selections() override;

 private:
  std::mt19937_64& rng;

  std::string_view plugin;
  std::optional<std::string> technique;
};

namespace shec {
class SelectErasureC : public ProgramOptionGeneratedSelector<uint64_t> {
 public:
  SelectErasureC(std::mt19937_64& rng,
                 po::variables_map& vm,
                 std::string_view plugin,
                 const std::optional<std::pair<int, int>>& km,
                 bool first_use);

  const std::vector<uint64_t> generate_selections() override;

 private:
  std::mt19937_64& rng;

  std::string_view plugin;
  std::optional<std::pair<int, int>> km;
};
}  // namespace shec

namespace jerasure {
class SelectErasureW : public ProgramOptionGeneratedSelector<uint64_t> {
 public:
  SelectErasureW(std::mt19937_64& rng,
                 po::variables_map& vm,
                 std::string_view plugin,
                 const std::optional<std::string_view>& technique,
                 const std::optional<std::pair<int, int>>& km,
                 const std::optional<uint64_t>& packetsize,
                 bool first_use);

  const std::vector<uint64_t> generate_selections() override;

 private:
  std::mt19937_64& rng;

  std::string_view plugin;
  std::optional<std::string_view> technique;
  std::optional<std::pair<int, int>> km;
  std::optional<uint64_t> packetsize;
};

class SelectErasurePacketSize
    : public ProgramOptionGeneratedSelector<uint64_t> {
 public:
  SelectErasurePacketSize(std::mt19937_64& rng,
                          po::variables_map& vm,
                          std::string_view plugin,
                          const std::optional<std::string_view>& technique,
                          const std::optional<std::pair<int, int>>& km,
                          bool first_use);

  const std::vector<uint64_t> generate_selections() override;

 private:
  std::mt19937_64& rng;

  std::string_view plugin;
  std::optional<std::string_view> technique;
  std::optional<std::pair<int, int>> km;
};
}  // namespace jerasure

namespace lrc {
// Choices for lrc mappings and layers. The index selected for the mapping
// matches what index will be chosen from the layers array.
inline static constexpr int mapping_layer_array_sizes = 15;

inline std::array<std::string, mapping_layer_array_sizes> mapping_choices = {{
    "_DD",
    "_DDD",
    "_DDDD",
    "_DDDDD",
    "_DDDDDD",
    "_D_D",
    "_D_DD",
    "_D_DDD",
    "_D_DDDD",
    "_D_DDDDD",
    "_D_D_",
    "_D_D_D",
    "_D_D_DD",
    "_D_D_DDD",
    "_D_D_DDDD",
}};

inline std::array<std::string, mapping_layer_array_sizes> layer_choices = {{
    "[[\"cDD\",\"\"]]",
    "[[\"cDDD\",\"\"]]",
    "[[\"cDDDD\",\"\"]]",
    "[[\"cDDDDD\",\"\"]]",
    "[[\"cDDDDDD\",\"\"]]",
    "[[\"cDcD\",\"\"]]",
    "[[\"cDcDD\",\"\"]]",
    "[[\"cDcDDD\",\"\"]]",
    "[[\"cDcDDDD\",\"\"]]",
    "[[\"cDcDDDDD\",\"\"]]",
    "[[\"cDcDc\",\"\"]]",
    "[[\"cDcDcD\",\"\"]]",
    "[[\"cDcDcDD\",\"\"]]",
    "[[\"cDcDcDDD\",\"\"]]",
    "[[\"cDcDcDDDD\",\"\"]]",
}};

using SelectMapping =
    ProgramOptionSelector<std::string,
                          io_sequence::tester::lrc::mapping_layer_array_sizes,
                          io_sequence::tester::lrc::mapping_choices>;

using SelectLayers =
    ProgramOptionSelector<std::string,
                          io_sequence::tester::lrc::mapping_layer_array_sizes,
                          io_sequence::tester::lrc::layer_choices>;

class SelectMappingAndLayers {
 public:
  SelectMappingAndLayers(std::mt19937_64& rng,
                         po::variables_map& vm,
                         bool first_use);
  const std::pair<std::string, std::string> select();

 private:
  uint64_t rng_seed;

  std::mt19937_64 mapping_rng;
  std::mt19937_64 layers_rng;

  SelectMapping sma;
  SelectLayers sly;
};
}  // namespace lrc

class SelectErasureTechnique
    : public ProgramOptionGeneratedSelector<std::string> {
 public:
  SelectErasureTechnique(std::mt19937_64& rng,
                         po::variables_map& vm,
                         std::string_view plugin,
                         bool first_use);

  const std::vector<std::string> generate_selections() override;

 private:
  std::mt19937_64& rng;

  std::string_view plugin;
  bool stable;
};

class SelectErasureChunkSize : public ProgramOptionGeneratedSelector<uint64_t> {
 public:
  SelectErasureChunkSize(std::mt19937_64& rng,
                         po::variables_map& vm,
                         ErasureCodeInterfaceRef ec_impl,
                         bool first_use);
  const std::vector<uint64_t> generate_selections() override;

 private:
  std::mt19937_64& rng;

  ErasureCodeInterfaceRef ec_impl;
};

struct Profile {
  std::string name;
  std::string_view plugin;
  std::optional<std::string> technique;
  std::optional<std::pair<int, int>> km;
  std::optional<uint64_t> packet_size;
  std::optional<int> c;
  std::optional<int> w;
  std::optional<std::string> mapping;
  std::optional<std::string> layers;
  std::optional<uint64_t> chunk_size;
  std::optional<bool> jerasure_per_chunk_alignment;
};

class SelectErasureProfile : public ProgramOptionReader<Profile> {
 public:
  SelectErasureProfile(boost::intrusive_ptr<CephContext> cct,
                       std::mt19937_64& rng,
                       po::variables_map& vm, librados::Rados& rados,
                       bool dry_run, bool first_use);
  const Profile select() override;
  void create(const Profile& profile);
  const Profile selectExistingProfile(const std::string& profile_name);

 private:
  boost::intrusive_ptr<CephContext> cct;
  librados::Rados& rados;
  bool dry_run;
  std::mt19937_64& rng;
  po::variables_map& vm;

  bool first_use;

  SelectErasurePlugin spl;
  lrc::SelectMappingAndLayers sml;

  std::unique_ptr<ErasureCodePlugin> erasure_code;
};

class SelectErasurePool : public ProgramOptionReader<std::string> {
 public:
  SelectErasurePool(boost::intrusive_ptr<CephContext> cct,
                    std::mt19937_64& rng,
                    po::variables_map& vm,
                    librados::Rados& rados,
                    bool dry_run,
                    bool allow_pool_autoscaling,
                    bool allow_pool_balancer,
                    bool allow_pool_deep_scrubbing,
                    bool allow_pool_scrubbing,
                    bool check_consistency,
                    bool test_recovery,
                    bool allow_pool_ec_optimizations);
  const std::string select() override;
  std::string create();

  inline bool get_allow_pool_autoscaling() { return allow_pool_autoscaling; }
  inline bool get_allow_pool_balancer() { return allow_pool_balancer; }
  inline bool get_allow_pool_deep_scrubbing() {
    return allow_pool_deep_scrubbing;
  }
  inline bool get_allow_pool_scrubbing() { return allow_pool_scrubbing; }
  inline bool get_allow_pool_ec_optimizations() {
    return allow_pool_ec_optimizations;
  }

  inline bool is_replicated_pool() const { return pool_type
                                              == pg_pool_t::TYPE_REPLICATED; }
  inline std::optional<Profile> getProfile() { return profile; }

 private:
  librados::Rados& rados;
  bool dry_run;

  bool allow_pool_autoscaling;
  bool allow_pool_balancer;
  bool allow_pool_deep_scrubbing;
  bool allow_pool_scrubbing;
  bool check_consistency;
  bool test_recovery;
  bool allow_pool_ec_optimizations;

  using PoolType = int;
  PoolType pool_type;

  bool first_use;

  SelectErasureProfile sep;

  std::optional<Profile> profile;

  void configureServices(const std::string& pool_name,
                         PoolType pool_type,
                         bool allow_pool_autoscaling,
                         bool allow_pool_balancer,
                         bool allow_pool_deep_scrubbing,
                         bool allow_pool_scrubbing,
                         bool disable_pool_ec_optimizations,
                         bool allow_pool_ec_overwrites,
                         bool test_recovery);

 void setApplication(const std::string& pool_name);
};

class TestObject {
 public:
  TestObject(const std::string primary_oid,
             const std::string secondary_oid,
             librados::Rados& rados,
             boost::asio::io_context& asio,
             ceph::io_sequence::tester::SelectBlockSize& sbs,
             ceph::io_sequence::tester::SelectErasurePool& spl,
             ceph::io_sequence::tester::SelectObjectSize& sos,
             ceph::io_sequence::tester::SelectNumThreads& snt,
             ceph::io_sequence::tester::SelectSeqRange& ssr,
             std::mt19937_64& rng,
             ceph::mutex& lock,
             ceph::condition_variable& cond,
             bool dryrun,
             bool verbose,
             std::optional<int> seqseed,
             bool testRecovery,
             bool checkConsistency,
             bool delete_objects,
             int balanced_read_percentage,
             GenerationType data_generation_type);

  int get_num_io();
  bool readyForIo();
  bool next();
  bool finished();

  // True once the underlying model has recorded a runtime error that means
  // this object should stop issuing new I/O (fail-fast, or error limit hit).
  // Only this object stops; other objects in the test keep running.
  bool should_stop();
  // Number of runtime errors recorded against this object so far.
  size_t error_count();
  // Block until all outstanding asynchronous I/O for this object completes.
  void drain();
  // Snapshot of runtime errors recorded against this object.
  std::vector<ceph::io_exerciser::IoError> get_errors();
  std::string get_oid();
  void configure_error_handling(bool continue_on_error, uint64_t max_errors);

 protected:
  std::unique_ptr<ceph::io_exerciser::Model> exerciser_model;
  std::pair<int, int> obj_size_range;
  std::pair<ceph::io_exerciser::Sequence, ceph::io_exerciser::Sequence>
      seq_range;
  ceph::io_exerciser::Sequence curseq;
  std::shared_ptr<ceph::io_exerciser::IoSequence> seq;
  std::unique_ptr<ceph::io_exerciser::IoOp> op;
  bool done;
  std::mt19937_64& rng;
  bool verbose;
  std::optional<int> seqseed;
  std::optional<std::pair<int, int>> pool_km;
  std::optional<std::pair<std::string_view, std::string_view>>
      pool_mappinglayers;
  bool testrecovery;
  bool checkconsistency;
  bool delete_objects;
  int balanced_read_percentage;
  GenerationType data_generation_type;

 private:
  // Apply the current op and generate the next one. next() wraps this so
  // that any IoException escaping it is reported against the failing op.
  bool next_op();
  // Wrap an exception from the model or sequence with this object's current
  // op and sequence position.
  ceph::io_exerciser::IoOpException op_exception(
      const std::string& op_desc, const ceph::io_exerciser::IoException& e);
};

class TestRunner {
 public:
  TestRunner(boost::intrusive_ptr<CephContext> cct,
             po::variables_map& vm,
             librados::Rados& rados);
  ~TestRunner();

  bool run_test();

 private:
  librados::Rados& rados;
  int seed;
  std::mt19937_64 rng;

  ceph::io_sequence::tester::SelectBlockSize sbs;
  ceph::io_sequence::tester::SelectObjectSize sos;
  ceph::io_sequence::tester::SelectErasurePool spo;
  ceph::io_sequence::tester::SelectNumThreads snt;
  ceph::io_sequence::tester::SelectSeqRange ssr;

  boost::asio::io_context asio;
  std::thread thread;
  std::optional<
      boost::asio::executor_work_guard<boost::asio::io_context::executor_type>>
      guard;
  ceph::mutex lock = ceph::make_mutex("RadosIo::lock");
  ceph::condition_variable cond;

  bool input_valid;

  bool verbose;
  bool dryrun;
  bool delete_objects;
  bool continue_on_error;
  uint64_t max_errors;
  std::optional<int> seqseed;
  bool interactive;

  bool testrecovery;
  bool checkconsistency;

  bool allow_pool_autoscaling;
  bool allow_pool_balancer;
  bool allow_pool_deep_scrubbing;
  bool allow_pool_scrubbing;

  bool show_sequence;
  bool show_help;

  int num_object_pairs;
  std::string primary_object_name;
  std::string secondary_object_name;

  GenerationType data_generation_type;

  std::string line;
  ceph::split split = ceph::split("");
  ceph::spliterator tokens;

  int balanced_read_percentage;

  void clear_tokens();
  std::string get_token(bool allow_eof = false);
  std::optional<std::string> get_optional_token();
  uint64_t get_numeric_token();
  std::optional<uint64_t> get_optional_numeric_token();

  // Consume a trailing "-b"/"balanced" read modifier if present and return
  // true. A non-modifier token is left in place (so it is reported as a
  // superfluous argument), not silently swallowed.
  bool parse_balanced_modifier();

  // Parse a primitive verb (read, write, zero, ...) given its leading keyword,
  // consuming its numeric arguments. Used both for standalone interactive
  // commands and for compose sub-ops. If want_read is set, only verbs of that
  // family (read vs write) are accepted. Returns std::nullopt, consuming
  // nothing, if the keyword is not an accepted primitive verb.
  std::optional<ceph::io_exerciser::ComposeSubOp> parse_primitive(
      const std::string& token, std::optional<bool> want_read);

  bool run_automated_test();

  bool run_interactive_test();

  void help();
  void list_sequence(bool testrecovery);
};
}  // namespace tester
}  // namespace io_sequence
}  // namespace ceph
