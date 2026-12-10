#include "ceph_test_rados_io_sequence.h"

#include <unistd.h>

#include <boost/asio/io_context.hpp>
#include <iostream>
#include <random>
#include <vector>

#include "common/Formatter.h"
#include "common/Thread.h"
#include "common/ceph_argparse.h"
#include "common/ceph_json.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/split.h"
#include "common/strtol.h" // for strict_iecstrtoll()
#include "common/ceph_json.h"
#include "common/Formatter.h"

#include "common/io_exerciser/DataGenerator.h"
#include "common/io_exerciser/EcIoSequence.h"
#include "common/io_exerciser/IoOp.h"
#include "common/io_exerciser/IoSequence.h"
#include "common/io_exerciser/Model.h"
#include "common/io_exerciser/ObjectModel.h"
#include "common/io_exerciser/RadosIo.h"
#include "common/json/BalancerStructures.h"
#include "common/json/ConfigStructures.h"
#include "common/json/OSDStructures.h"
#include "fmt/format.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "include/interval_set.h"
#include "include/random.h"
#include "json_spirit/json_spirit.h"
#include "librados/librados_asio.h"

#define dout_subsys ceph_subsys_rados
#define dout_context g_ceph_context

using OpType = ceph::io_exerciser::OpType;

using DoneOp = ceph::io_exerciser::DoneOp;
using BarrierOp = ceph::io_exerciser::BarrierOp;
using CreateOp = ceph::io_exerciser::CreateOp;
using RemoveOp = ceph::io_exerciser::RemoveOp;
using SingleReadOp = ceph::io_exerciser::SingleReadOp;
using SingleSparseReadOp = ceph::io_exerciser::SingleSparseReadOp;
using ComposeReadOp = ceph::io_exerciser::ComposeReadOp;
using ComposeWriteOp = ceph::io_exerciser::ComposeWriteOp;
using ComposeSubOp = ceph::io_exerciser::ComposeSubOp;
using SubOpKind = ceph::io_exerciser::SubOpKind;
using DoubleReadOp = ceph::io_exerciser::DoubleReadOp;
using TripleReadOp = ceph::io_exerciser::TripleReadOp;
using SingleWriteOp = ceph::io_exerciser::SingleWriteOp;
using DoubleWriteOp = ceph::io_exerciser::DoubleWriteOp;
using TripleWriteOp = ceph::io_exerciser::TripleWriteOp;
using SingleAppendOp = ceph::io_exerciser::SingleAppendOp;
using TruncateOp = ceph::io_exerciser::TruncateOp;
using SingleTruncateWriteOp = ceph::io_exerciser::SingleTruncateWriteOp;
using DoubleTruncateWriteOp = ceph::io_exerciser::DoubleTruncateWriteOp;
using TripleTruncateWriteOp = ceph::io_exerciser::TripleTruncateWriteOp;
using SingleFailedWriteOp = ceph::io_exerciser::SingleFailedWriteOp;
using DoubleFailedWriteOp = ceph::io_exerciser::DoubleFailedWriteOp;
using TripleFailedWriteOp = ceph::io_exerciser::TripleFailedWriteOp;
using SingleWriteTruncateOp = ceph::io_exerciser::SingleWriteTruncateOp;
using DoubleWriteTruncateOp = ceph::io_exerciser::DoubleWriteTruncateOp;
using SingleFailedWriteTruncateOp = ceph::io_exerciser::SingleFailedWriteTruncateOp;
using DoubleFailedWriteTruncateOp = ceph::io_exerciser::DoubleFailedWriteTruncateOp;
using ZeroOp = ceph::io_exerciser::ZeroOp;
using DoubleZeroOp = ceph::io_exerciser::DoubleZeroOp;
using WriteAndZeroOp = ceph::io_exerciser::WriteAndZeroOp;
using ZeroAndTruncateOp = ceph::io_exerciser::ZeroAndTruncateOp;

using GenerationType = ceph::io_exerciser::data_generation::GenerationType;

namespace {
struct Size {};
void validate(boost::any& v, const std::vector<std::string>& values,
              Size* target_type, int) {
  po::validators::check_first_occurrence(v);
  const std::string& s = po::validators::get_single_string(values);

  std::string parse_error;
  uint64_t size = strict_iecstrtoll(s, &parse_error);
  if (!parse_error.empty()) {
    throw po::validation_error(po::validation_error::invalid_option_value);
  }
  v = boost::any(size);
}

struct Pair {};
void validate(boost::any& v, const std::vector<std::string>& values,
              Pair* target_type, int) {
  po::validators::check_first_occurrence(v);
  const std::string& s = po::validators::get_single_string(values);
  auto part = ceph::split(s).begin();
  std::string parse_error;
  int first = strict_iecstrtoll(*part++, &parse_error);
  int second = strict_iecstrtoll(*part, &parse_error);
  if (!parse_error.empty()) {
    throw po::validation_error(po::validation_error::invalid_option_value);
  }
  v = boost::any(std::pair<int, int>{first, second});
}

// Resolve one endpoint of a "-s a,b" range. Each endpoint may be either a
// registry name (e.g. "SequentialRead") or a non-negative integer id. Returns
// nullopt if the token is neither.
static std::optional<ceph::io_exerciser::Sequence> resolve_sequence_token(
    std::string_view token) {
  if (auto by_name = ceph::io_exerciser::find_sequence_by_name(token)) {
    return by_name;
  }
  std::string parse_error;
  uint64_t value = strict_iecstrtoll(token, &parse_error);
  if (!parse_error.empty()) {
    return std::nullopt;
  }
  return static_cast<ceph::io_exerciser::Sequence>(value);
}

struct SequencePair {};
void validate(boost::any& v, const std::vector<std::string>& values,
              SequencePair* target_type, int) {
  po::validators::check_first_occurrence(v);
  const std::string& s = po::validators::get_single_string(values);

  std::vector<std::string_view> parts;
  for (std::string_view part : ceph::split(s)) {
    parts.push_back(part);
  }
  // Accept either a single sequence ("18" or "WriteTruncate"), which selects
  // just that sequence, or an inclusive range ("1,15" / "a,b").
  if (parts.size() != 1 && parts.size() != 2) {
    throw po::validation_error(po::validation_error::invalid_option_value);
  }

  auto first = resolve_sequence_token(parts[0]);
  auto second = resolve_sequence_token(parts.back());
  if (!first || !second) {
    throw po::validation_error(po::validation_error::invalid_option_value);
  }
  v = boost::any(std::make_pair(*first, *second));
}

struct PluginString {};
void validate(boost::any& v, const std::vector<std::string>& values,
              PluginString* target_type, int) {
  po::validators::check_first_occurrence(v);
  const std::string& s = po::validators::get_single_string(values);

  const std::string_view* plugin_iter =
      std::find(ceph::io_sequence::tester::plugin_choices.begin(),
                ceph::io_sequence::tester::plugin_choices.end(), s);
  if (ceph::io_sequence::tester::plugin_choices.end() == plugin_iter) {
    throw po::validation_error(po::validation_error::invalid_option_value);
  }

  v = boost::any(*plugin_iter);
}

constexpr std::string_view usage[] = {
    "Basic usage:",
    "",
    "ceph_test_rados_io_sequence",
    "\t Test I/O to a single object using default settings. Good for",
    "\t testing boundary conditions",
    "",
    "ceph_test_rados_io_sequence --parallel <n>",
    "\t Run parallel test to multiple objects. First object is tested with",
    "\t default settings, other objects are tested with random settings",
    "",
    "ceph_test_rados_io_sequence --object_copy <oid>",
    "\t Specify a second object to be used in copy operations",
    "",
    "Advanced usage:",
    "",
    "ceph_test_rados_io_sequence --blocksize <b> --km <k,m> --plugin <p>",
    "                            --objectsize <min,max> --threads <t>",
    "ceph_test_rados_io_sequence --blocksize <b> --pool <p> --object <oid>",
    "                            --objectsize <min,max> --threads <t>",
    "\t Customize the test, if a pool is specified then it defines the",
    "\t Replicated/EC configuration",
    "",
    "ceph_test_rados_io_sequence --listsequence",
    "\t Display list of supported I/O sequences",
    "",
    "ceph_test_rados_io_sequence --dryrun --sequence <n>",
    "\t Show I/O that will be generated for a sequence, validate",
    "\t seqeunce has correct I/O barriers to restrict concurrency",
    "",
    "ceph_test_rados_io_sequence --seed <seed>",
    "\t Repeat a previous test with the same random numbers (seed is",
    "\t displayed at start of test), if threads = 1 then this will produce",
    "\t the exact same sequence of I/O, if threads > 1 then I/Os are issued",
    "\t in parallel so ordering might be slightly different",
    "",
    "ceph_test_rados_io_sequence --sequence <n> --seqseed <n>",
    "\t Repeat a sequence from a previous test with the same random",
    "\t numbers (seqseed is displayed at start of sequence)",
    "",
    "ceph_test_rados_io_sequence --pool <p> --object <oid> --interactive",
    "\t Execute sequence of I/O commands from stdin. Offset and length",
    "\t are specified with unit of blocksize. See 'Supported commands' below."};

// The interactive command reference. Single source of truth: printed by the
// interactive `help` command and appended to the CLI --help output.
constexpr std::string_view interactive_commands[] = {
    "\t create <len>",
    "\t remove",
    "\t swap",
    "\t copy",
    "\t read <off> <len> [balanced]",
    "\t sparseread <off> <len> [balanced]",
    "\t write|failedwrite <off> <len>",
    "\t read2 <off> <len> <off> <len> [balanced]",
    "\t write2|failedwrite2 <off> <len> <off> <len>",
    "\t read3 <off> <len> <off> <len> <off> <len> [balanced]",
    "\t write3|failedwrite3 <off> <len> <off> <len> <off> <len>",
    "\t append",
    "\t truncate",
    "\t truncatewrite <size> <off> <len>",
    "\t truncatewrite2 <size> <off> <len> <off> <len>",
    "\t truncatewrite3 <size> <off> <len> <off> <len> <off> <len>",
    "\t writetruncate|failedwritetruncate <off> <len> <size>",
    "\t writetruncate2|failedwritetruncate2 <off> <len> <size1> <size2>",
    "\t zero <off> <len>",
    "\t zero2 <off> <len> <off> <len>",
    "\t writezerodata <off> <len>",
    "\t writeandzero <write_off> <write_len> <zero_off> <zero_len>",
    "\t zeroandtruncate <zero_off> <zero_len> <truncate_size>",
    "\t mapext <off> <len>",
    "\t compose [fail] <write <off> <len>|zero <off> <len>|"
    "writezerodata <off> <len>|truncate <size>|append <len>|create <size>|"
    "remove> ... end",
    "\t composeread [balanced] <read <off> <len>|sparseread <off> <len>|"
    "mapext <off> <len>> ... end",
    "\t injecterror <read|write> <shard> [type] [good_count] [fail_count]",
    "\t clearinject <read|write> <shard> [type]",
    "\t sleep <duration>",
    "\t help|h|?",
    "\t done|q|quit|exit"};

// Primitive verbs: the single source of truth for parsing verbs that are
// accepted both as standalone interactive commands and as compose sub-ops.
// Keep the matching entries of interactive_commands above in sync.
enum class PrimitiveArgs {
  OffLen,  // <off> <len>
  Len,     // <len>
  Size,    // <size>
  None,
};

struct PrimitiveVerb {
  std::string_view name;
  SubOpKind kind;
  PrimitiveArgs args;
};

constexpr PrimitiveVerb primitive_verbs[] = {
    {"read", SubOpKind::Read, PrimitiveArgs::OffLen},
    {"sparseread", SubOpKind::SparseRead, PrimitiveArgs::OffLen},
    {"mapext", SubOpKind::Mapext, PrimitiveArgs::OffLen},
    {"write", SubOpKind::Write, PrimitiveArgs::OffLen},
    {"zero", SubOpKind::Zero, PrimitiveArgs::OffLen},
    {"writezerodata", SubOpKind::WriteZeroData, PrimitiveArgs::OffLen},
    {"append", SubOpKind::Append, PrimitiveArgs::Len},
    {"truncate", SubOpKind::Truncate, PrimitiveArgs::Size},
    {"create", SubOpKind::Create, PrimitiveArgs::Size},
    {"remove", SubOpKind::Remove, PrimitiveArgs::None},
};

// Read verbs that accept a trailing "-b"/"balanced" modifier when used as a
// standalone command. (Mapext does not take one.)
constexpr bool accepts_balanced_modifier(SubOpKind kind) {
  return kind == SubOpKind::Read || kind == SubOpKind::SparseRead;
}

// Build the standalone op equivalent to a single parsed primitive verb.
std::unique_ptr<ceph::io_exerciser::IoOp> make_single_op(
    const ComposeSubOp& s, bool balanced) {
  switch (s.kind) {
    case SubOpKind::Read:
      return SingleReadOp::generate(s.offset, s.length, balanced);
    case SubOpKind::SparseRead:
      return SingleSparseReadOp::generate(s.offset, s.length, balanced);
    case SubOpKind::Mapext:
      return ceph::io_exerciser::MapextOp::generate(s.offset, s.length);
    case SubOpKind::Write:
      return SingleWriteOp::generate(s.offset, s.length);
    case SubOpKind::Zero:
      return ZeroOp::generate(s.offset, s.length);
    case SubOpKind::WriteZeroData:
      return ceph::io_exerciser::WriteZeroDataOp::generate(s.offset, s.length);
    case SubOpKind::Append:
      return SingleAppendOp::generate(s.length);
    case SubOpKind::Truncate:
      return TruncateOp::generate(s.size);
    case SubOpKind::Create:
      return CreateOp::generate(s.size);
    case SubOpKind::Remove:
      return RemoveOp::generate();
  }
  throw std::logic_error(fmt::format(
      "Internal test error: no standalone op exists for sub-op type {}",
      static_cast<int>(s.kind)));
}

po::options_description get_options_description() {
  po::options_description desc("ceph_test_rados_io options");
  desc.add_options()("help,h", "show help message")(
      "listsequence,l", "show list of sequences")(
      "dryrun,d", "test sequence, do not issue any I/O")(
      "verbose", "more verbose output during test")(
      "sequence,s", po::value<SequencePair>(),
      "test a single sequence or an inclusive range; each value is a sequence id "
      "or name, e.g. '18', 'WriteTruncate', '1,15', or "
      "'RandomReadWrite,WriteCopyResizeRead' (see --listsequence)")(
      "seed", po::value<int>(), "seed for whole test")(
      "seqseed", po::value<int>(), "seed for sequence")(
      "blocksize,b", po::value<Size>(), "block size (default 2048)")(
      "pool,p", po::value<std::string>(), "existing pool name")(
      "profile", po::value<std::string>(), "existing profile name")(
      "object,o", po::value<std::string>()->default_value("test"),
      "primary object name")(
      "object_copy", po::value<std::string>()->default_value("test_copy"), "secondary object name")(
      "plugin", po::value<PluginString>(), "EC plugin")(
      "chunksize,c", po::value<Size>(), "chunk size (default 4096)")(
      "km", po::value<Pair>(), "k,m EC pool profile (default 2,2)")(
      "technique", po::value<std::string>(), "EC profile technique")(
      "packetsize", po::value<uint64_t>(), "Jerasure EC profile packetsize")(
      "w", po::value<uint64_t>(), "Jerasure EC profile w value")(
      "c", po::value<uint64_t>(), "Shec EC profile c value")(
      "mapping", po::value<std::string>(), "LRC EC profile mapping")(
      "layers", po::value<std::string>(), "LRC EC profile layers")(
      "objectsize", po::value<Pair>(),
      "min,max object size in blocks (default 1,32)")(
      "threads,t", po::value<int>(),
      "number of threads of I/O per object (default 1)")(
      "parallel", po::value<int>()->default_value(1),
      "number of objects (or object pairs) to exercise in parallel")(
      "testrecovery",
      "Inject errors during sequences to test recovery processes of OSDs")(
      "checkconsistency",
      "Test objects for consistency during IO sequences. Disabled by default.")(
      "interactive", "interactive mode, execute IO commands from stdin")(
      "allow_pool_autoscaling",
      "Allows pool autoscaling. Disabled by default.")(
      "allow_pool_balancer", "Enables pool balancing. Disabled by default.")(
      "allow_pool_deep_scrubbing",
      "Enables pool deep scrub. Disabled by default.")(
      "allow_pool_scrubbing", "Enables pool scrubbing. Disabled by default.")(
      "disable_pool_ec_optimizations",
      "Disables EC optimizations. Enabled by default.")(
      "allow_unstable_pool_configs",
      "Permits pool configs that are known to be unstable. This option "
      " may be removed. at a later date. Disabled by default if ec optimized")(
      "dont_delete_objects",
      "Stops the IO exerciser from deleting the object it was running the test "
      "against once the test finishes. Does not affect interactive mode")(
      "balanced_read_percentage", po::value<int>(),
      "The percentage of read operations that should be performed with "
      "balanced reads enabled. 100 by default. Doesn't affect interactive mode.")(
      "data_generation_type", po::value<std::string>(),
      "Data generation type to use for write IOs. Default is HeaderedSeededRandom")(
      "continue_on_error",
      "On a runtime error, record it and keep running the sequence instead of "
      "stopping I/O to that object at its first error. Lets a single run "
      "reveal the full scope of a bug. Errors are summarised per object at the "
      "end (with --verbose they are also logged when detected). Error limits "
      "are per object: with "
      "--parallel, an object that stops does not stop the others. Internal "
      "test errors (bugs in the test itself) still stop the whole run.")(
      "max_errors", po::value<uint64_t>(),
      "With --continue_on_error, stop I/O to an object once this many errors "
      "have been recorded against it; other objects keep running (0 = "
      "unlimited, the default).");

  return desc;
}

GenerationType parse_data_generation_type(po::variables_map& vm) {
  if (!vm.contains("data_generation_type")) {
    // Default value
    return GenerationType::HeaderedSeededRandom;
  }

  std::string data_generation_type = vm["data_generation_type"].as<std::string>();
  if (data_generation_type == "HeaderedSeededRandom") {
    return GenerationType::HeaderedSeededRandom;
  } else if (data_generation_type == "SeededRandom") {
    return GenerationType::SeededRandom;
  } else {
    throw std::invalid_argument(
      fmt::format("Unrecognised data generation type: {}", data_generation_type));
  }
}

int parse_io_seq_options(po::variables_map& vm, int argc, char** argv) {
  std::vector<std::string> unrecognized_options;
  try {
    po::options_description desc = get_options_description();

    auto parsed = po::command_line_parser(argc, argv)
                      .options(desc)
                      .allow_unregistered()
                      .run();
    po::store(parsed, vm);
    po::notify(vm);
    unrecognized_options =
        po::collect_unrecognized(parsed.options, po::include_positional);

    if (!unrecognized_options.empty()) {
      std::stringstream ss;
      ss << "Unrecognised command options supplied: ";
      while (unrecognized_options.size() > 1) {
        ss << unrecognized_options.back().c_str() << ", ";
        unrecognized_options.pop_back();
      }
      ss << unrecognized_options.back();
      dout(0) << ss.str() << dendl;
      return 1;
    }
  } catch (const po::error& e) {
    std::cerr << "error: " << e.what() << std::endl;
    return 1;
  }

  return 0;
}

template <typename S>
int send_mon_command(S& s, librados::Rados& rados, const char* name,
                     ceph::buffer::list&& inbl, ceph::buffer::list* outbl,
                     Formatter* f, std::string* outs = nullptr) {
  std::ostringstream oss;
  encode_json(name, s, f);
  f->flush(oss);
  int rc = rados.mon_command(oss.str(), std::move(inbl), outbl, outs);
  return rc;
}

// Send a monitor command that the test cannot continue without. On failure,
// throw an error saying which step failed (`what`, phrased to follow "Failed
// to"), the error code and the monitor's own explanation.
template <typename S>
void send_required_mon_command(S& s, librados::Rados& rados, const char* name,
                               std::string_view what,
                               ceph::buffer::list* outbl, Formatter* f) {
  std::string outs;
  int rc = send_mon_command(s, rados, name, {}, outbl, f, &outs);
  if (rc != 0) {
    throw std::runtime_error(fmt::format("Failed to {}: {} ({}){}{}", what,
                                         cpp_strerror(rc), rc,
                                         outs.empty() ? "" : ": ", outs));
  }
}

// Parse a JSON reply from the monitor, throwing an error naming the step
// (`what`) if it cannot be parsed.
void parse_mon_reply(JSONParser& p, ceph::buffer::list& outbl,
                     std::string_view what) {
  if (!p.parse(outbl.c_str(), outbl.length())) {
    throw std::runtime_error(fmt::format(
        "Could not parse the monitor's reply when trying to {}", what));
  }
}

}  // namespace

ceph::io_sequence::tester::SelectSeqRange::SelectSeqRange(po::variables_map& vm)
    : ProgramOptionReader<std::pair<ceph::io_exerciser::Sequence,
                                    ceph::io_exerciser::Sequence>>(vm,
                                                                   "sequence") {
  if (vm.count(option_name)) {
    using SeqPair = std::pair<ceph::io_exerciser::Sequence, ceph::io_exerciser::Sequence>;
    SeqPair s = vm["sequence"].as<SeqPair>();
    if (s.first < ceph::io_exerciser::Sequence::SEQUENCE_BEGIN ||
        s.second >= ceph::io_exerciser::sequence_end()) {
      throw std::invalid_argument(fmt::format(
          "--sequence {},{} is out of range: sequence ids run from 0 to {} "
          "(see --listsequence)",
          static_cast<int>(s.first), static_cast<int>(s.second),
          ceph::io_exerciser::sequence_count() - 1));
    }
    if (s.first > s.second) {
      throw std::invalid_argument(fmt::format(
          "--sequence {},{}: the first sequence must not come after the "
          "second",
          static_cast<int>(s.first), static_cast<int>(s.second)));
    }
    ++s.second;
    force_value = s;
  }
}

const std::pair<ceph::io_exerciser::Sequence, ceph::io_exerciser::Sequence>
ceph::io_sequence::tester::SelectSeqRange::select() {
  if (force_value.has_value()) {
    return *force_value;
  } else {
    return std::make_pair(ceph::io_exerciser::Sequence::SEQUENCE_BEGIN,
                          ceph::io_exerciser::sequence_end());
  }
}

ceph::io_sequence::tester::SelectErasureTechnique::SelectErasureTechnique(
    std::mt19937_64& rng,
    po::variables_map& vm,
    std::string_view plugin,
    bool first_use)
    : ProgramOptionGeneratedSelector<std::string>(rng, vm, "technique",
                                                  first_use),
      rng(rng),
      plugin(plugin),
      stable(!vm.contains("allow_unstable_pool_configs") ||
        vm.contains("disable_pool_ec_optimizations")) {}

const std::vector<std::string>
ceph::io_sequence::tester::SelectErasureTechnique::generate_selections() {
  std::vector<std::string> techniques = {};
  if (plugin == "jerasure") {
    techniques.push_back("reed_sol_van");
    if (!stable) {
      techniques.push_back("reed_sol_r6_op");
      techniques.push_back("cauchy_orig");
      techniques.push_back("cauchy_good");
      techniques.push_back("liberation");
      techniques.push_back("blaum_roth");
      techniques.push_back("liber8tion");
    }
  } else if (plugin == "isa") {
    techniques.push_back("reed_sol_van");
    if (!stable) {
      techniques.push_back("cauchy");
    }
  } else if (plugin == "shec") {
    techniques.push_back("single");
    techniques.push_back("multiple");
  }

  return techniques;
}

ceph::io_sequence::tester::lrc::SelectMappingAndLayers::SelectMappingAndLayers(
    std::mt19937_64& rng,
    po::variables_map& vm,
    bool first_use)
    : rng_seed(rng()),
      mapping_rng{rng_seed},
      layers_rng{rng_seed},
      sma{mapping_rng, vm, "mapping", first_use},
      sly{layers_rng, vm, "layers", first_use} {
  if (sma.isForced() != sly.isForced()) {
    std::string forced_parameter = "mapping";
    std::string unforced_parameter = "layers";
    if (sly.isForced()) {
      std::swap(forced_parameter, unforced_parameter);
    }

    throw std::invalid_argument(fmt::format("The parameter --{} can only be used"
                                " when a --{} parameter is also supplied.",
                                forced_parameter, unforced_parameter));
  }
}

const std::pair<std::string, std::string>
ceph::io_sequence::tester::lrc::SelectMappingAndLayers::select() {
  return std::pair<std::string, std::string>(sma.select(), sly.select());
}

ceph::io_sequence::tester::SelectErasureKM::SelectErasureKM(
    std::mt19937_64& rng,
    po::variables_map& vm,
    std::string_view plugin,
    const std::optional<std::string>& technique,
    bool first_use)
    : ProgramOptionGeneratedSelector<std::pair<int, int>>(rng, vm, "km",
                                                          first_use),
      rng(rng),
      plugin(plugin),
      technique(technique) {}

const std::vector<std::pair<int, int>>
ceph::io_sequence::tester::SelectErasureKM::generate_selections() {
  std::vector<std::pair<int, int>> selection;

  // Gives different spreads of k and m depending on the plugin and technique
  if (plugin == "isa" || plugin == "clay" ||
      (plugin == "jerasure" &&
       (technique == "reed_sol_van" || technique == "cauchy_orig" ||
        technique == "cauchy_good" || technique == std::nullopt))) {
    for (int m = 1; m <= 3; m++)
      for (int k = 2; k <= 4; k++) selection.push_back({k, m});
  } else if (plugin == "shec" ||
             (plugin == "jerasure" &&
              (technique == "liberation" || technique == "blaum_roth"))) {
    for (int m = 1; m <= 2; m++)
      for (int k = 2; k <= 4; k++) selection.push_back({k, m});
  } else if (plugin == "jerasure" &&
             (technique == "reed_sol_r6_op" || technique == "liber8tion")) {
    for (int k = 2; k <= 4; k++) selection.push_back({k, 2});
  }

  // We want increased chances of these as we will test with c=1 and c=2
  if (plugin == "shec")
    for (int i = 0; i < 2; i++)
      for (int k = 3; k <= 4; k++) selection.push_back({k, 3});

  // Add extra miscelaneous interesting options for testing w values
  if (plugin == "jerasure") {
    if (technique == "liberation" || technique == "blaum_roth")
      // Double chance of chosing to test more different w values
      for (int i = 0; i < 2; i++) selection.push_back({6, 2});

    if (technique == "liber8tion") selection.push_back({2, 2});
  }

  return selection;
}

ceph::io_sequence::tester::jerasure::SelectErasureW::SelectErasureW(
    std::mt19937_64& rng,
    po::variables_map& vm,
    std::string_view plugin,
    const std::optional<std::string_view>& technique,
    const std::optional<std::pair<int, int>>& km,
    const std::optional<uint64_t>& packetsize,
    bool first_use)
    : ProgramOptionGeneratedSelector<uint64_t>(rng, vm, "w", first_use),
      rng(rng),
      plugin(plugin),
      km(km),
      packetsize(packetsize) {}

const std::vector<uint64_t>
ceph::io_sequence::tester::jerasure::SelectErasureW::generate_selections() {
  std::vector<uint64_t> selection = {};

  if (plugin != "jerasure") {
    return selection;
  }

  if (technique && km && technique == "reed_sol_van" && km->first == 6 &&
      km->second == 3) {
    selection.push_back(16);
    selection.push_back(32);
  }

  if (km && km->first == 6 && km->second == 2) {
    if (technique && technique == "liberation") {
      if (packetsize == 32) selection.push_back(11);
      if (packetsize == 36) selection.push_back(13);
    } else if (technique && technique == "blaum_roth") {
      if (packetsize == 44) selection.push_back(7);
      if (packetsize == 60) selection.push_back(10);
    }
  }

  return selection;
}

ceph::io_sequence::tester::shec::SelectErasureC::SelectErasureC(
    std::mt19937_64& rng,
    po::variables_map& vm,
    std::string_view plugin,
    const std::optional<std::pair<int, int>>& km,
    bool first_use)
    : ProgramOptionGeneratedSelector<uint64_t>(rng, vm, "c", first_use),
      rng(rng),
      plugin(plugin),
      km(km) {}

const std::vector<uint64_t>
ceph::io_sequence::tester::shec::SelectErasureC::generate_selections() {
  if (plugin != "shec") {
    return {};
  }

  std::vector<uint64_t> selection = {};
  selection.push_back(1);

  if (km && km->first == 3 && km->second >= 3) {
    selection.push_back(2);
  }

  return selection;
}

ceph::io_sequence::tester::jerasure::SelectErasurePacketSize::
    SelectErasurePacketSize(std::mt19937_64& rng,
                            po::variables_map& vm,
                            std::string_view plugin,
                            const std::optional<std::string_view>& technique,
                            const std::optional<std::pair<int, int>>& km,
                            bool first_use)
    : ProgramOptionGeneratedSelector<uint64_t>(rng, vm, "packetsize",
                                               first_use),
      rng(rng),
      plugin(plugin),
      technique(technique),
      km(km) {}

const std::vector<uint64_t> ceph::io_sequence::tester::jerasure::
    SelectErasurePacketSize::generate_selections() {
  std::vector<uint64_t> selection = {};

  if (plugin != "jerasure") {
    return selection;
  }

  if (technique == "cauchy_orig" ||technique == "cauchy_good" ||
      technique == "liberation" || technique == "blaum_roth" ||
      technique == "liber8tion") {
    selection.push_back(32);
  }

  if (km && technique && technique == "liberation" && km->first == 6 &&
      km->second == 2) {
    selection.push_back(32);
    selection.push_back(36);
  }

  if (km && technique && technique == "blaum_roth" && km->first == 6 &&
      km->second == 2) {
    selection.push_back(44);
    selection.push_back(60);
  }

  if (km && technique && technique == "liber8tion" && km->first == 6 &&
      km->second == 2) {
    selection.push_back(92);
  }

  return selection;
}

ceph::io_sequence::tester::SelectErasureChunkSize::SelectErasureChunkSize(
    std::mt19937_64& rng,
    po::variables_map& vm,
    ErasureCodeInterfaceRef ec_impl,
    bool first_use)
    : ProgramOptionGeneratedSelector(rng, vm, "chunksize", first_use),
      rng(rng),
      ec_impl(ec_impl) {}

const std::vector<uint64_t>
ceph::io_sequence::tester::SelectErasureChunkSize::generate_selections() {
  int minimum_granularity = ec_impl->get_minimum_granularity();
  int data_chunks = ec_impl->get_data_chunk_count();
  int minimum_chunksize =
      ec_impl->get_chunk_size(minimum_granularity * data_chunks);

  std::vector<uint64_t> choices = {};

  auto generate_random_int = [this](uint64_t range) -> uint64_t {
    uint64_t rand_value = rng();
    return rand_value % range;;
  };

  if (4096 % minimum_chunksize == 0) {
    choices.push_back(4096);
  } else {
    uint64_t r = generate_random_int(4); // [0–3]
    choices.push_back(minimum_chunksize * (r + 1));
  }

  if ((64 * 1024) % minimum_chunksize == 0) {
    choices.push_back(64 * 1024);
  } else {
    uint64_t r = generate_random_int(64); // [0–63]
    choices.push_back(minimum_chunksize * (r + 1));
  }

  if ((256 * 1024) % minimum_chunksize == 0) {
    choices.push_back(256 * 1024);
  } else {
    uint64_t r = generate_random_int(256); // [0–255]
    choices.push_back(minimum_chunksize * (r + 1));
  }

  return choices;
}

ceph::io_sequence::tester::SelectErasureProfile::SelectErasureProfile(
    boost::intrusive_ptr<CephContext> cct,
    std::mt19937_64& rng,
    po::variables_map& vm,
    librados::Rados& rados,
    bool dry_run,
    bool first_use)
    : ProgramOptionReader(vm, "profile"),
      cct(cct),
      rados(rados),
      dry_run(dry_run),
      rng(rng),
      vm(vm),
      first_use(first_use),
      spl{rng, vm, "plugin", true},
      sml{rng, vm, true} {
  if (isForced()) {
    std::array<std::string, 9> disallowed_options = {
        "pool", "km",      "technique", "packetsize", "c",
        "w",    "mapping", "layers",    "chunksize"};

    for (std::string& option : disallowed_options) {
      if (vm.count(option) > 0) {
        throw std::invalid_argument(fmt::format("{} option not allowed "
                                                "if profile is specified",
                                                option));
      }
    }
  }
}

const ceph::io_sequence::tester::Profile
ceph::io_sequence::tester::SelectErasureProfile::select() {
  ceph::io_sequence::tester::Profile profile;

  if (force_value) {
    if (!dry_run) {
      profile = selectExistingProfile(force_value->name);
    }
  } else {
    profile.plugin = spl.select();

    SelectErasureTechnique set{rng, vm, profile.plugin, first_use};
    profile.technique = set.select();

    SelectErasureKM skm{rng, vm, profile.plugin, profile.technique, first_use};
    profile.km = skm.select();

    jerasure::SelectErasurePacketSize sps{
        rng, vm, profile.plugin, profile.technique, profile.km, first_use};
    profile.packet_size = sps.select();

    if (profile.plugin == "jerasure") {
      jerasure::SelectErasureW ssw{rng,
                                   vm,
                                   profile.plugin,
                                   profile.technique,
                                   profile.km,
                                   profile.packet_size,
                                   first_use};
      profile.w = ssw.select();
    } else if (profile.plugin == "shec") {
      shec::SelectErasureC ssc{rng, vm, profile.plugin, profile.km, first_use};
      profile.c = ssc.select();
    } else if (profile.plugin == "lrc") {
      std::pair<std::string, std::string> mappinglayers = sml.select();
      profile.mapping = mappinglayers.first;
      profile.layers = mappinglayers.second;
    }

    ErasureCodeProfile erasure_code_profile;
    erasure_code_profile["plugin"] = std::string(profile.plugin);
    if (profile.km) {
      erasure_code_profile["k"] = std::to_string(profile.km->first);
      erasure_code_profile["m"] = std::to_string(profile.km->second);
    }
    if (profile.technique) {
      erasure_code_profile["technique"] = *profile.technique;
    }
    if (profile.packet_size) {
      erasure_code_profile["packetsize"] = std::to_string(*profile.packet_size);
    }
    if (profile.c) {
      erasure_code_profile["c"] = std::to_string(*profile.c);
    }
    if (profile.w) {
      erasure_code_profile["packetsize"] = std::to_string(*profile.w);
    }
    if (profile.jerasure_per_chunk_alignment) {
      erasure_code_profile["jerasure_per_chunk_alignment"] =
          std::to_string(*profile.jerasure_per_chunk_alignment);
    }
    if (profile.mapping) {
      erasure_code_profile["mapping"] = *profile.mapping;
    }
    if (profile.layers) {
      erasure_code_profile["layers"] = *profile.layers;
    }

    ErasureCodePluginRegistry& instance = ErasureCodePluginRegistry::instance();
    ErasureCodeInterfaceRef ec_impl;
    std::stringstream ss;
    instance.factory(std::string(profile.plugin),
                     cct->_conf.get_val<std::string>("erasure_code_dir"),
                     erasure_code_profile, &ec_impl, &ss);
    if (!ec_impl) {
      throw std::runtime_error(fmt::format(
          "Failed to load erasure code plugin {} to choose a chunk size: {}",
          profile.plugin, ss.str()));
    }

    SelectErasureChunkSize scs{rng, vm, ec_impl, first_use};
    profile.chunk_size = scs.select();

    profile.name = fmt::format("testprofile_pl{}", profile.plugin);
    if (profile.technique) {
      profile.name += fmt::format("_t{}", profile.technique);
    }
    if (profile.km) {
      profile.name +=
          fmt::format("_k{}_m{}", profile.km->first, profile.km->second);
    }
    if (profile.packet_size) {
      profile.name += fmt::format("_ps{}", *profile.packet_size);
    }
    if (profile.c) {
      profile.name += fmt::format("_c{}", *profile.c);
    }
    if (profile.w) {
      profile.name += fmt::format("_w{}", *profile.w);
    }
    if (profile.chunk_size) {
      profile.name += fmt::format("_cs{}", *profile.chunk_size);
    }
    if (profile.mapping) {
      profile.name += fmt::format("_ma{}", *profile.mapping);
    }

    if (!dry_run) {
      create(profile);
    }
  }

  first_use = false;

  return profile;
}

void ceph::io_sequence::tester::SelectErasureProfile::create(
    const ceph::io_sequence::tester::Profile& profile) {
  bufferlist outbl;
  auto formatter = std::make_unique<JSONFormatter>(false);

  std::vector<std::string> profile_values = {
      fmt::format("plugin={}", profile.plugin)};

  if (profile.km) {
    profile_values.push_back(fmt::format("k={}", profile.km->first));
    profile_values.push_back(fmt::format("m={}", profile.km->second));
  }
  if (profile.technique)
    profile_values.push_back(fmt::format("technique={}", profile.technique));
  if (profile.packet_size)
    profile_values.push_back(fmt::format("packetsize={}", profile.packet_size));
  if (profile.c) profile_values.push_back(fmt::format("c={}", profile.c));
  if (profile.w) profile_values.push_back(fmt::format("w={}", profile.w));
  if (profile.mapping)
    profile_values.push_back(fmt::format("mapping={}", profile.mapping));
  if (profile.layers)
    profile_values.push_back(fmt::format("layers={}", profile.layers));
  if (profile.chunk_size)
    profile_values.push_back(fmt::format("stripe_unit={}", profile.chunk_size));

  // Crush-failure-domain only seems to be taken into account when specifying
  // k and m values in LRC, so we set a crush step to do the same, which is
  // what LRC does under the covers
  if (profile.plugin == "lrc")
    profile_values.push_back("crush-steps=[[\"chooseleaf\",\"osd\",0]]");
  else
    profile_values.push_back("crush-failure-domain=osd");

  bool force =
      profile.chunk_size.has_value() && (*(profile.chunk_size) % 4096 != 0);
  ceph::messaging::osd::OSDECProfileSetRequest ec_profile_set_request{
      profile.name, profile_values, force};
  send_required_mon_command(
      ec_profile_set_request, rados, "OSDECProfileSetRequest",
      fmt::format("create erasure code profile {}", profile.name), &outbl,
      formatter.get());
}

const ceph::io_sequence::tester::Profile
ceph::io_sequence::tester::SelectErasureProfile::selectExistingProfile(
    const std::string& profile_name) {
  bufferlist outbl;
  auto formatter = std::make_shared<JSONFormatter>(false);

  ceph::messaging::osd::OSDECProfileGetRequest ec_profile_get_request{
      profile_name};
  const std::string what =
      fmt::format("read erasure code profile {}", profile_name);
  send_required_mon_command(ec_profile_get_request, rados,
                            "OSDECProfileGetRequest", what, &outbl,
                            formatter.get());

  JSONParser p;
  parse_mon_reply(p, outbl, what);

  ceph::messaging::osd::OSDECProfileGetReply reply;
  reply.decode_json(&p);

  ceph::io_sequence::tester::Profile profile{};
  profile.name = profile_name;
  profile.plugin = reply.plugin;
  profile.km = {reply.k, reply.m};
  profile.technique = reply.technique->c_str();
  profile.packet_size = reply.packetsize;
  profile.c = reply.c;
  profile.w = reply.w;
  profile.mapping = reply.mapping;
  profile.layers = reply.layers;

  return profile;
}

ceph::io_sequence::tester::SelectErasurePool::SelectErasurePool(
    boost::intrusive_ptr<CephContext> cct,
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
    bool allow_pool_ec_optimizations)
    : ProgramOptionReader<std::string>(vm, "pool"),
      rados(rados),
      dry_run(dry_run),
      allow_pool_autoscaling(allow_pool_autoscaling),
      allow_pool_balancer(allow_pool_balancer),
      allow_pool_deep_scrubbing(allow_pool_deep_scrubbing),
      allow_pool_scrubbing(allow_pool_scrubbing),
      check_consistency(check_consistency),
      test_recovery(test_recovery),
      allow_pool_ec_optimizations(allow_pool_ec_optimizations),
      first_use(true),
      sep{cct, rng, vm, rados, dry_run, first_use} {
  if (isForced()) {
    std::array<std::string, 9> disallowed_options = {
        "profile", "km",      "technique", "packetsize", "c",
        "w",       "mapping", "layers",    "chunksize"};

    for (std::string& option : disallowed_options) {
      if (vm.count(option) > 0) {
        throw std::invalid_argument(fmt::format("{} option not allowed "
                                    "if pool is specified",
                                    option));
      }
    }
  }
}

const std::string ceph::io_sequence::tester::SelectErasurePool::select() {
  first_use = true;

  std::string created_pool_name = "";
  if (!dry_run) {
    if (isForced()) {
      bufferlist outbl;
      auto formatter = std::make_shared<JSONFormatter>(false);

      ceph::messaging::osd::OSDPoolGetRequest osdPoolGetRequest{*force_value,
                                                                "all"};
      const std::string what = fmt::format(
          "read the settings of pool {} (does the pool exist?)", *force_value);
      send_required_mon_command(osdPoolGetRequest, rados, "OSDPoolGetRequest",
                                what, &outbl, formatter.get());

      JSONParser p;
      parse_mon_reply(p, outbl, what);

      ceph::messaging::osd::OSDPoolGetReply pool_get_reply;
      pool_get_reply.decode_json(&p);

      if (pool_get_reply.erasure_code_profile.has_value()) {
        pool_type = pg_pool_t::TYPE_ERASURE;
        profile = sep.selectExistingProfile(*pool_get_reply.erasure_code_profile);
      } else {
        pool_type = pg_pool_t::TYPE_REPLICATED;
        if (check_consistency) {
          throw std::invalid_argument(fmt::format("checkconsistency option not "
                                                  "allowed if using a {} pool",
                                                  pg_pool_t::get_type_name(pool_type)));
        }
      }
    } else {
      pool_type = pg_pool_t::TYPE_ERASURE;
      created_pool_name = create();
    }

    if (!dry_run) {
      configureServices(force_value.value_or(created_pool_name), pool_type,
                        allow_pool_autoscaling, allow_pool_balancer,
                        allow_pool_deep_scrubbing, allow_pool_scrubbing,
                        allow_pool_ec_optimizations, true, test_recovery);

      if (!force_value)
      {
        setApplication(created_pool_name);
      }
    }
  }

  return force_value.value_or(created_pool_name);
}

std::string ceph::io_sequence::tester::SelectErasurePool::create() {
  bufferlist outbl;
  auto formatter = std::make_shared<JSONFormatter>(false);

  std::string pool_name;
  profile = sep.select();
  pool_name = fmt::format("testpool-pr{}{}", profile->name,
    allow_pool_ec_optimizations?"":"_no_ec_opt");

  ceph::messaging::osd::OSDECPoolCreateRequest pool_create_request{
      pool_name, "erasure", 8, 8, profile->name};
  send_required_mon_command(
      pool_create_request, rados, "OSDECPoolCreateRequest",
      fmt::format("create erasure coded pool {} with profile {}", pool_name,
                  profile->name),
      &outbl, formatter.get());

  return pool_name;
}

void ceph::io_sequence::tester::SelectErasurePool::setApplication(
    const std::string& pool_name) {
  bufferlist outbl;
  auto formatter = std::make_shared<JSONFormatter>(false);

  ceph::messaging::osd::OSDEnableApplicationRequest
  enableApplicationRequest{pool_name, "rados"};

  send_required_mon_command(
      enableApplicationRequest, rados, "OSDEnableApplicationRequest",
      fmt::format("enable the rados application on pool {}", pool_name),
      &outbl, formatter.get());
}

void ceph::io_sequence::tester::SelectErasurePool::configureServices(
    const std::string& pool_name,
    PoolType pool_type,
    bool allow_pool_autoscaling,
    bool allow_pool_balancer,
    bool allow_pool_deep_scrubbing,
    bool allow_pool_scrubbing,
    bool allow_pool_ec_optimizations,
    bool allow_pool_ec_overwrites,
    bool test_recovery) {
  bufferlist outbl;
  auto formatter = std::make_shared<JSONFormatter>(false);

  if (!allow_pool_autoscaling) {
    ceph::messaging::osd::OSDSetRequest no_autoscale_request{"noautoscale",
                                                              std::nullopt};
    send_required_mon_command(
        no_autoscale_request, rados, "OSDSetRequest",
        "disable pool autoscaling (set the noautoscale flag)", &outbl,
        formatter.get());
  }

  if (!allow_pool_balancer) {
    ceph::messaging::balancer::BalancerOffRequest balancer_off_request;
    send_required_mon_command(balancer_off_request, rados,
                              "BalancerOffRequest", "turn the balancer off",
                              &outbl, formatter.get());

    ceph::messaging::balancer::BalancerStatusRequest balancer_status_request;
    const std::string_view what =
        "read the balancer status after turning it off";
    send_required_mon_command(balancer_status_request, rados,
                              "BalancerStatusRequest", what, &outbl,
                              formatter.get());

    JSONParser p;
    parse_mon_reply(p, outbl, what);

    ceph::messaging::balancer::BalancerStatusReply balancer_status_reply;
    balancer_status_reply.decode_json(&p);
    if (balancer_status_reply.active) {
      throw std::runtime_error(
          "The balancer is still active after being turned off. Pass "
          "--allow_pool_balancer to run with the balancer enabled");
    }
  }

  if (!allow_pool_deep_scrubbing) {
    ceph::messaging::osd::OSDSetRequest no_deep_scrub_request{"nodeep-scrub",
                                                              std::nullopt};
    send_required_mon_command(
        no_deep_scrub_request, rados, "setNoDeepScrubRequest",
        "disable deep scrubbing (set the nodeep-scrub flag)", &outbl,
        formatter.get());
  }

  if (!allow_pool_scrubbing) {
    ceph::messaging::osd::OSDSetRequest no_scrub_request{"noscrub",
                                                         std::nullopt};
    send_required_mon_command(no_scrub_request, rados, "OSDSetRequest",
                              "disable scrubbing (set the noscrub flag)",
                              &outbl, formatter.get());
  }

  if (pool_type == pg_pool_t::TYPE_ERASURE)
  {
    if (allow_pool_ec_optimizations) {
      ceph::messaging::osd::OSDPoolSetRequest
          allow_ec_optimisations_request{pool_name,
                                        "allow_ec_optimizations",
                                        "true",
                                        std::nullopt};
      std::string outs;
      int rc = send_mon_command(allow_ec_optimisations_request, rados,
                                "OSDPoolSetRequest", {}, &outbl,
                                formatter.get(), &outs);
      if (rc != 0) {
        throw std::invalid_argument(fmt::format(
            "Failed to enable EC optimisations on pool {}, the specified "
            "plugin type may not support them (pass "
            "--disable_pool_ec_optimizations to run without them): {} ({}){}{}",
            pool_name, cpp_strerror(rc), rc, outs.empty() ? "" : ": ", outs));
      }
    }

    if (allow_pool_ec_overwrites) {
      ceph::messaging::osd::OSDPoolSetRequest
          allow_ec_overwrites_request{pool_name,
                                        "allow_ec_overwrites",
                                        "true",
                                        std::nullopt};
      send_required_mon_command(
          allow_ec_overwrites_request, rados, "OSDPoolSetRequest",
          fmt::format("enable EC overwrites on pool {}", pool_name), &outbl,
          formatter.get());
    }
  }

  if (test_recovery) {
    ceph::messaging::config::ConfigSetRequest bluestore_debug_request{
        "global", "bluestore_debug_inject_read_err", "true", std::nullopt};
    send_required_mon_command(
        bluestore_debug_request, rados, "ConfigSetRequest",
        "enable read error injection (set bluestore_debug_inject_read_err) "
        "for --testrecovery",
        &outbl, formatter.get());

    ceph::messaging::config::ConfigSetRequest max_markdown_request{
        "global", "osd_max_markdown_count", "99999999", std::nullopt};
    send_required_mon_command(
        max_markdown_request, rados, "ConfigSetRequest",
        "raise osd_max_markdown_count for --testrecovery", &outbl,
        formatter.get());
  }
}

ceph::io_sequence::tester::TestObject::TestObject(
    const std::string primary_oid, const std::string secondary_oid, librados::Rados& rados,
    boost::asio::io_context& asio, SelectBlockSize& sbs, SelectErasurePool& spo,
    SelectObjectSize& sos, SelectNumThreads& snt, SelectSeqRange& ssr,
    std::mt19937_64& rng, ceph::mutex& lock,
    ceph::condition_variable& cond, bool dryrun, bool verbose,
    std::optional<int> seqseed, bool testrecovery, bool checkconsistency, bool delete_objects,
    int balanced_read_percentage, GenerationType data_generation_type)
    : rng(rng), verbose(verbose), seqseed(seqseed), testrecovery(testrecovery), checkconsistency(checkconsistency),
      delete_objects(delete_objects), balanced_read_percentage(balanced_read_percentage),
      data_generation_type(data_generation_type) {
  if (dryrun) {
    int model_seed = rng();
    exerciser_model = std::make_unique<ceph::io_exerciser::ObjectModel>(
        primary_oid, secondary_oid, sbs.select(), model_seed, delete_objects);
  } else {
    const std::string pool = spo.select();
    if (!dryrun) {
      if (!spo.is_replicated_pool()) {
	if (!spo.getProfile()) {
	  throw std::runtime_error(fmt::format(
	      "Could not determine the erasure code profile of pool {}", pool));
	}
	pool_km = spo.getProfile()->km;
	if (spo.getProfile()->mapping && spo.getProfile()->layers) {
	  pool_mappinglayers = {*spo.getProfile()->mapping,
	                        *spo.getProfile()->layers};
	}
      }
    }

    int threads = snt.select();

    bufferlist outbl;
    auto formatter = std::make_unique<JSONFormatter>(false);
    int model_seed = rng();
    exerciser_model = std::make_unique<ceph::io_exerciser::RadosIo>(
        rados, asio, pool, primary_oid, secondary_oid, sbs.select(), model_seed,
        threads, lock, cond, spo.is_replicated_pool(),
        spo.get_allow_pool_ec_optimizations(), balanced_read_percentage,
        data_generation_type, delete_objects);
    dout(0) << "= " << primary_oid << " pool=" << pool << " threads=" << threads
            << " blocksize=" << exerciser_model->get_block_size() << " ="
            << dendl;
  }
  obj_size_range = sos.select();
  seq_range = ssr.select();
  curseq = seq_range.first;

  if (testrecovery) {
    seq = ceph::io_exerciser::EcIoSequence::generate_sequence(
        curseq, obj_size_range, pool_km, pool_mappinglayers,
        seqseed.value_or(rng()), checkconsistency);
  } else {
    seq = ceph::io_exerciser::IoSequence::generate_sequence(
        curseq, obj_size_range, seqseed.value_or(rng()), checkconsistency);
  }

  op = seq->next();
  done = false;
  dout(0) << "== " << exerciser_model->get_primary_oid() << " " << curseq << " "
          << seq->get_name_with_seqseed() << " ==" << dendl;
}

bool ceph::io_sequence::tester::TestObject::readyForIo() {
  return exerciser_model->readyForIoOp(*op);
}

ceph::io_exerciser::IoOpException
ceph::io_sequence::tester::TestObject::op_exception(
    const std::string& op_desc, const ceph::io_exerciser::IoException& e) {
  return ceph::io_exerciser::IoOpException(
      ceph::io_exerciser::IoError{
          .oid = exerciser_model->get_primary_oid(),
          .seq_id = static_cast<int>(seq->get_id()),
          .step = seq->get_step(),
          .op_desc = op_desc,
          .detail = e.what()},
      dynamic_cast<const ceph::io_exerciser::IoCommandException*>(&e) !=
          nullptr);
}

bool ceph::io_sequence::tester::TestObject::next() {
  try {
    return next_op();
  } catch (const ceph::io_exerciser::IoOpException&) {
    throw;
  } catch (const ceph::io_exerciser::IoException& e) {
    // Thrown while generating the next op of the sequence rather than while
    // applying one.
    throw op_exception("(generating the next op of the sequence)", e);
  }
}

bool ceph::io_sequence::tester::TestObject::next_op() {
  if (!done) {
    const std::string op_desc =
        op->to_string(exerciser_model->get_block_size());
    if (verbose) {
      dout(0) << exerciser_model->get_primary_oid() << " Step " << seq->get_step()
              << ": " << op_desc << dendl;
    } else {
      dout(5) << exerciser_model->get_primary_oid() << " Step " << seq->get_step()
              << ": " << op_desc << dendl;
    }
    exerciser_model->set_op_location(static_cast<int>(seq->get_id()),
                                     seq->get_step());
    try {
      exerciser_model->applyIoOp(*op);
    } catch (const ceph::io_exerciser::IoException& e) {
      throw op_exception(op_desc, e);
    }
    if (op->getOpType() == ceph::io_exerciser::OpType::Done) {
      curseq = seq->getNextSupportedSequenceId();
      if (curseq >= seq_range.second) {
        done = true;
        dout(0) << exerciser_model->get_primary_oid()
                << " Number of IOs = " << exerciser_model->get_num_io()
                << dendl;
      } else {
        if (testrecovery) {
          seq = ceph::io_exerciser::EcIoSequence::generate_sequence(
              curseq, obj_size_range, pool_km, pool_mappinglayers,
              seqseed.value_or(rng()), checkconsistency);
        } else {
          seq = ceph::io_exerciser::IoSequence::generate_sequence(
              curseq, obj_size_range, seqseed.value_or(rng()), checkconsistency);
        }

        dout(0) << "== " << exerciser_model->get_primary_oid() << " " << curseq << " "
                << seq->get_name_with_seqseed() << " ==" << dendl;
        op = seq->next();
      }
    } else {
      op = seq->next();
    }
  }
  return done;
}

bool ceph::io_sequence::tester::TestObject::finished() { return done; }

bool ceph::io_sequence::tester::TestObject::should_stop() {
  return exerciser_model->should_stop();
}

size_t ceph::io_sequence::tester::TestObject::error_count() {
  return exerciser_model->error_count();
}

void ceph::io_sequence::tester::TestObject::drain() {
  exerciser_model->wait_for_idle();
}

std::vector<ceph::io_exerciser::IoError>
ceph::io_sequence::tester::TestObject::get_errors() {
  return exerciser_model->get_errors();
}

std::string ceph::io_sequence::tester::TestObject::get_oid() {
  return exerciser_model->get_primary_oid();
}

void ceph::io_sequence::tester::TestObject::configure_error_handling(
    bool continue_on_error, uint64_t max_errors) {
  // In verbose mode, log each error when it is detected so it appears next to
  // the step log of the op that failed.
  exerciser_model->configure_error_handling(continue_on_error, max_errors,
                                            verbose);
}

int ceph::io_sequence::tester::TestObject::get_num_io() {
  return exerciser_model->get_num_io();
}

ceph::io_sequence::tester::TestRunner::TestRunner(
    boost::intrusive_ptr<CephContext> cct,
    po::variables_map& vm,
    librados::Rados& rados)
    : rados(rados),
      seed(vm.contains("seed") ? vm["seed"].as<int>() : time(nullptr)),
      rng(seed),
      sbs{rng, vm, "blocksize", true},
      sos{rng, vm, "objectsize", true},
      spo{cct,
          rng,
          vm,
          rados,
          vm.contains("dryrun"),
          vm.contains("allow_pool_autoscaling"),
          vm.contains("allow_pool_balancer"),
          vm.contains("allow_pool_deep_scrubbing"),
          vm.contains("allow_pool_scrubbing"),
          vm.contains("checkconsistency"),
          vm.contains("testrecovery"),
          !vm.contains("disable_pool_ec_optimizations")},
      snt{rng, vm, "threads", true},
      ssr{vm} {
  // Reject option values the test cannot run with. This must happen before
  // the io_thread is started below: throwing after that would destroy a
  // joinable std::thread and terminate the process.
  if (vm.contains("blocksize") && vm["blocksize"].as<uint64_t>() == 0) {
    throw std::invalid_argument("--blocksize must be greater than 0");
  }
  if (vm.contains("threads") && vm["threads"].as<int>() < 1) {
    throw std::invalid_argument(
        fmt::format("--threads must be at least 1 (got {})",
                    vm["threads"].as<int>()));
  }
  if (vm["parallel"].as<int>() < 1) {
    throw std::invalid_argument(
        fmt::format("--parallel must be at least 1 (got {})",
                    vm["parallel"].as<int>()));
  }

  dout(0) << "Test using seed " << seed << dendl;

  verbose = vm.contains("verbose");
  dryrun = vm.contains("dryrun");
  delete_objects = !vm.contains("dont_delete_objects");
  continue_on_error = vm.contains("continue_on_error");
  max_errors = vm.contains("max_errors") ? vm["max_errors"].as<uint64_t>() : 0;

  data_generation_type = parse_data_generation_type(vm);

  seqseed = std::nullopt;
  if (vm.contains("seqseed")) {
    seqseed = vm["seqseed"].as<int>();
  }
  num_object_pairs = vm["parallel"].as<int>();
  primary_object_name = vm["object"].as<std::string>();
  secondary_object_name = vm["object_copy"].as<std::string>();
  interactive = vm.contains("interactive");
  testrecovery = vm.contains("testrecovery");
  checkconsistency = vm.contains("checkconsistency");

  allow_pool_autoscaling = vm.contains("allow_pool_autoscaling");
  allow_pool_balancer = vm.contains("allow_pool_balancer");
  allow_pool_deep_scrubbing = vm.contains("allow_pool_deep_scrubbing");
  allow_pool_scrubbing = vm.contains("allow_pool_scrubbing");

  if (vm.contains("balanced_read_percentage")) {
    balanced_read_percentage = vm["balanced_read_percentage"].as<int>();
    if (balanced_read_percentage > 100) {
      balanced_read_percentage = 100;
    } else if (balanced_read_percentage < 0) {
      balanced_read_percentage = 0;
    }
    if (interactive) {
      dout(0) << "Balanced read percentage cannot be specified in interactive mode. "
              << "Use the \"-b\" or \"balanced\" flag to make a balanced read operation in the interactive terminal." << dendl;
    }
  } else {
    balanced_read_percentage = 100;
  }

  if (testrecovery && (num_object_pairs > 1)) {
    throw std::invalid_argument("testrecovery option not allowed if parallel is"
                                " specified, except when parallel=1 is used");
  }

  if (!dryrun) {
    guard.emplace(boost::asio::make_work_guard(asio));
    thread = make_named_thread("io_thread", [&asio = asio] { asio.run(); });
  }

  show_help = vm.contains("help");
  show_sequence = vm.contains("listsequence");
}

ceph::io_sequence::tester::TestRunner::~TestRunner() {
  if (!dryrun) {
    guard = std::nullopt;
    asio.stop();
    thread.join();
    rados.shutdown();
  }
}

void ceph::io_sequence::tester::TestRunner::help() {
  std::cout << get_options_description() << std::endl;
  for (auto line : usage) {
    std::cout << line << std::endl;
  }
  std::cout << "\t Supported commands:" << std::endl;
  for (auto line : interactive_commands) {
    std::cout << "\t" << line << std::endl;
  }
}

void ceph::io_sequence::tester::TestRunner::list_sequence(bool testrecovery) {
  // List sequences
  std::pair<int, int> obj_size_range = sos.select();
  ceph::io_exerciser::Sequence s = ceph::io_exerciser::Sequence::SEQUENCE_BEGIN;
  std::shared_ptr<ceph::io_exerciser::IoSequence> seq;
  std::optional<std::pair<int, int>> km;
  std::optional<std::pair<std::string_view, std::string_view>> mappinglayers;
  if (testrecovery) {
    std::optional<ceph::io_sequence::tester::Profile> profile =
        spo.getProfile();
    if (profile) {
      km = profile->km;
      if (profile->mapping && profile->layers) {
        mappinglayers = {*spo.getProfile()->mapping, *spo.getProfile()->layers};
      }
    }
  }

  do {
    if (testrecovery) {
      seq = ceph::io_exerciser::EcIoSequence::generate_sequence(
        s, obj_size_range, km, mappinglayers, seqseed.value_or(rng()), checkconsistency);
    }
    else {
      seq = ceph::io_exerciser::IoSequence::generate_sequence(
        s, obj_size_range, seqseed.value_or(rng()), checkconsistency);
    }

    // Show the numeric id (the value accepted by "-s") alongside the name, so
    // descriptively-named sequences are still selectable by number.
    dout(0) << static_cast<int>(s) << ": " << s << " "
            << seq->get_name_with_seqseed() << dendl;
    s = seq->getNextSupportedSequenceId();

  } while (s != ceph::io_exerciser::sequence_end());
}

void ceph::io_sequence::tester::TestRunner::clear_tokens() {
  tokens = split.end();
}

std::string ceph::io_sequence::tester::TestRunner::get_token(bool allow_eof) {
  while (line.empty() || tokens == split.end()) {
    if (isatty(STDIN_FILENO)) {
      g_ceph_context->_log->flush();
      std::cout << "> " << std::flush;
    }
    if (!std::getline(std::cin, line)) {
      if (allow_eof) {
        return "done";
      }
      throw std::runtime_error(
          "Unexpected end of input: the last command is missing arguments");
    }
    if (line.starts_with('#')) {
      dout(0) << line << dendl;
      continue;
    }
    split = ceph::split(line);
    tokens = split.begin();
  }
  return std::string(*tokens++);
}

std::optional<std::string>
ceph::io_sequence::tester::TestRunner::get_optional_token() {
  std::optional<std::string> ret = std::nullopt;
  if (tokens != split.end()) {
    ret = std::string(*tokens++);
  }
  return ret;
}

bool ceph::io_sequence::tester::TestRunner::parse_balanced_modifier() {
  if (tokens != split.end()) {
    std::string next(*tokens);
    if (next == "-b" || next == "balanced") {
      ++tokens;  // consume only a recognised modifier
      return true;
    }
  }
  return false;
}

uint64_t ceph::io_sequence::tester::TestRunner::get_numeric_token() {
  std::string parse_error;
  std::string token = get_token();
  uint64_t num = strict_iecstrtoll(token, &parse_error);
  if (!parse_error.empty()) {
    throw std::runtime_error(fmt::format(
        "Invalid number '{}': expected a non-negative integer (optionally "
        "with a K, M or G suffix). Type 'help' to see each command's "
        "arguments. No action performed.",
        token));
  }
  return num;
}

std::optional<uint64_t>
ceph::io_sequence::tester::TestRunner::get_optional_numeric_token() {
  std::string parse_error;
  std::optional<std::string> token = get_optional_token();
  if (token) {
    uint64_t num = strict_iecstrtoll(*token, &parse_error);
    if (!parse_error.empty()) {
      throw std::runtime_error(fmt::format(
          "Invalid number '{}': expected a non-negative integer (optionally "
          "with a K, M or G suffix). Type 'help' to see each command's "
          "arguments. No action performed.",
          *token));
    }
    return num;
  }

  return std::optional<uint64_t>(std::nullopt);
}

std::optional<ceph::io_exerciser::ComposeSubOp>
ceph::io_sequence::tester::TestRunner::parse_primitive(
    const std::string& token, std::optional<bool> want_read) {
  const auto verb =
      std::find_if(std::begin(primitive_verbs), std::end(primitive_verbs),
                   [&token](const PrimitiveVerb& v) { return v.name == token; });
  if (verb == std::end(primitive_verbs)) {
    return std::nullopt;
  }
  if (want_read && *want_read != ceph::io_exerciser::is_read_kind(verb->kind)) {
    return std::nullopt;
  }

  ComposeSubOp sub{};
  sub.kind = verb->kind;
  switch (verb->args) {
    case PrimitiveArgs::OffLen:
      sub.offset = get_numeric_token();
      sub.length = get_numeric_token();
      break;
    case PrimitiveArgs::Len:
      sub.length = get_numeric_token();
      break;
    case PrimitiveArgs::Size:
      sub.size = get_numeric_token();
      break;
    case PrimitiveArgs::None:
      break;
  }
  return sub;
}

bool ceph::io_sequence::tester::TestRunner::run_test() {
  if (show_help) {
    help();
    return true;
  } else if (show_sequence) {
    list_sequence(testrecovery);
    return true;
  } else if (interactive) {
    return run_interactive_test();
  } else {
    return run_automated_test();
  }
}

namespace {
// An op "expects failure" when the test wants the underlying RADOS op to
// return an error (the Failed* variants, or a compose write marked to fail).
// Used to pick clear, non-confusing status wording: a legitimate
// failure-as-expected must not read like a bug, nor an expected-failure op
// that wrongly succeeds read like a pass.
bool op_expects_failure(ceph::io_exerciser::IoOp& op) {
  using OpType = ceph::io_exerciser::OpType;
  switch (op.getOpType()) {
    case OpType::FailedWrite:
    case OpType::FailedWrite2:
    case OpType::FailedWrite3:
    case OpType::FailedWriteTruncate:
    case OpType::FailedWriteTruncate2:
      return true;
    case OpType::ComposeWrite:
      return static_cast<ceph::io_exerciser::ComposeWriteOp&>(op).expect_failure;
    default:
      return false;
  }
}
}  // namespace

bool ceph::io_sequence::tester::TestRunner::run_interactive_test() {
  bool done = false;
  std::unique_ptr<ceph::io_exerciser::IoOp> ioop;
  std::unique_ptr<ceph::io_exerciser::Model> model;
  size_t printed_errors = 0;
  // Set if any op produced a FAILED verdict, so the process exits non-zero.
  bool any_op_failed = false;

  if (dryrun) {
    int model_seed = rng();
    model = std::make_unique<ceph::io_exerciser::ObjectModel>(
        primary_object_name, secondary_object_name, sbs.select(), model_seed, false);
  } else {
    const std::string pool = spo.select();
    dout(0) << "Pool name: " << pool << dendl;
    int model_seed = rng();
    model = std::make_unique<ceph::io_exerciser::RadosIo>(
        rados, asio, pool, primary_object_name, secondary_object_name, sbs.select(), model_seed,
        1,  // 1 thread
        lock, cond, spo.is_replicated_pool(),
        spo.get_allow_pool_ec_optimizations(), balanced_read_percentage,
        data_generation_type);
  }
  model->configure_error_handling(continue_on_error, max_errors);

  while (!done) {
   try {
    const std::string op = get_token(true);
    if (op == "done" || op == "q" || op == "quit" || op == "exit") {
      ioop = ceph::io_exerciser::DoneOp::generate();
    } else if (op == "help" || op == "h" || op == "?") {
      std::cout << "Supported commands:" << std::endl;
      for (auto line : interactive_commands) {
        std::cout << line << std::endl;
      }
    } else if (op == "sleep") {
      uint64_t duration = get_numeric_token();
      dout(0) << "Sleep " << duration << dendl;
      sleep(duration);
    } else if (op == "swap") {
      ioop = ceph::io_exerciser::SwapOp::generate();
    } else if (op == "copy") {
      ioop = ceph::io_exerciser::CopyOp::generate();
    } else if (op == "remove" || op == "delete") {
      ioop = ceph::io_exerciser::RemoveOp::generate();
    } else if (auto sub = parse_primitive(op, std::nullopt)) {
      // Single primitive verb: read, sparseread, mapext, write, zero,
      // writezerodata, append, truncate, create. Short-circuit so the modifier is only consumed by
      // verbs that accept it.
      const bool balanced =
          accepts_balanced_modifier(sub->kind) && parse_balanced_modifier();
      ioop = make_single_op(*sub, balanced);
    } else if (op == "compose" || op == "composeread") {
      // Generic combo ops: an ordered list of primitive sub-ops applied in a
      // single RADOS transaction, terminated by "end".
      //   compose [fail] <write|zero|truncate|append|create|remove> <args> ... end
      //   composeread [balanced] <read|sparseread|mapext> <args> ... end
      const bool is_read = (op == "composeread");
      std::vector<ComposeSubOp> subops;
      bool expect_failure = false;
      std::optional<bool> balanced_read = std::nullopt;
      bool valid = true;

      // Optional leading modifier.
      std::string tok = get_token();
      if (is_read && (tok == "-b" || tok == "balanced")) {
        balanced_read = true;
        tok = get_token();
      } else if (!is_read && tok == "fail") {
        expect_failure = true;
        tok = get_token();
      }

      while (tok != "end") {
        std::optional<ComposeSubOp> sub = parse_primitive(tok, is_read);
        if (!sub) {
          dout(0) << fmt::format(
                         "Invalid {} sub-op '{}'. {} accepts {}, terminated "
                         "by 'end'. No action performed.",
                         op, tok, op,
                         is_read ? "read, sparseread and mapext"
                                 : "write, zero, writezerodata, truncate, "
                                   "append, create and remove")
                  << dendl;
          valid = false;
          break;
        }
        subops.push_back(*sub);
        tok = get_token();
      }

      if (valid && subops.empty()) {
        dout(0) << fmt::format("{} requires at least one sub-op. "
                               "No action performed.", op)
                << dendl;
        valid = false;
      }

      if (!valid) {
        clear_tokens();
        ioop.reset();
      } else if (is_read) {
        ioop = ComposeReadOp::generate(std::move(subops), balanced_read);
      } else {
        ioop = ComposeWriteOp::generate(std::move(subops), expect_failure);
      }
    } else if (op == "read2") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      ioop = DoubleReadOp::generate(offset1, length1, offset2, length2,
                                    parse_balanced_modifier());
    } else if (op == "read3") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      uint64_t offset3 = get_numeric_token();
      uint64_t length3 = get_numeric_token();
      const bool balanced = parse_balanced_modifier();
      ioop = TripleReadOp::generate(offset1, length1, offset2, length2, offset3,
                                    length3, balanced);
    } else if (op == "write2") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      ioop = DoubleWriteOp::generate(offset1, length1, offset2, length2);
    } else if (op == "write3") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      uint64_t offset3 = get_numeric_token();
      uint64_t length3 = get_numeric_token();
      ioop = TripleWriteOp::generate(offset1, length1, offset2, length2,
                                     offset3, length3);
    } else if (op == "truncatewrite") {
      uint64_t size = get_numeric_token();
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      ioop = SingleTruncateWriteOp::generate(size, offset, length);
    } else if (op == "truncatewrite2") {
      uint64_t size = get_numeric_token();
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      ioop = DoubleTruncateWriteOp::generate(size, offset1, length1, offset2, length2);
    } else if (op == "truncatewrite3") {
      uint64_t size = get_numeric_token();
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      uint64_t offset3 = get_numeric_token();
      uint64_t length3 = get_numeric_token();
      ioop = TripleTruncateWriteOp::generate(size, offset1, length1, offset2, length2,
                                             offset3, length3);
    } else if (op == "zero2") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      ioop = DoubleZeroOp::generate(offset1, length1, offset2, length2);
    } else if (op == "writeandzero") {
      uint64_t write_offset = get_numeric_token();
      uint64_t write_length = get_numeric_token();
      uint64_t zero_offset = get_numeric_token();
      uint64_t zero_length = get_numeric_token();
      ioop = WriteAndZeroOp::generate(write_offset, write_length,
                                       zero_offset, zero_length);
    } else if (op == "zeroandtruncate") {
      uint64_t zero_offset = get_numeric_token();
      uint64_t zero_length = get_numeric_token();
      uint64_t truncate_size = get_numeric_token();
      ioop = ZeroAndTruncateOp::generate(zero_offset, zero_length, truncate_size);
    } else if (op == "failedwrite") {
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      ioop = SingleFailedWriteOp::generate(offset, length);
    } else if (op == "failedwrite2") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      ioop = DoubleFailedWriteOp::generate(offset1, length1, offset2, length2);
    } else if (op == "failedwrite3") {
      uint64_t offset1 = get_numeric_token();
      uint64_t length1 = get_numeric_token();
      uint64_t offset2 = get_numeric_token();
      uint64_t length2 = get_numeric_token();
      uint64_t offset3 = get_numeric_token();
      uint64_t length3 = get_numeric_token();
      ioop = TripleFailedWriteOp::generate(offset1, length1, offset2, length2,
                                           offset3, length3);
    } else if (op == "writetruncate") {
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      uint64_t size = get_numeric_token();
      ioop = SingleWriteTruncateOp::generate(offset, length, size);
    } else if (op == "writetruncate2") {
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      uint64_t size1 = get_numeric_token();
      uint64_t size2 = get_numeric_token();
      ioop = DoubleWriteTruncateOp::generate(offset, length, size1, size2);
    } else if (op == "failedwritetruncate") {
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      uint64_t size = get_numeric_token();
      ioop = SingleFailedWriteTruncateOp::generate(offset, length, size);
    } else if (op == "failedwritetruncate2") {
      uint64_t offset = get_numeric_token();
      uint64_t length = get_numeric_token();
      uint64_t size1 = get_numeric_token();
      uint64_t size2 = get_numeric_token();
      ioop = DoubleFailedWriteTruncateOp::generate(offset, length, size1, size2);
    } else if (op == "injecterror") {
      std::string inject_type = get_token();
      int shard = get_numeric_token();
      std::optional<int> type = get_optional_numeric_token();
      std::optional<int> when = get_optional_numeric_token();
      std::optional<int> duration = get_optional_numeric_token();
      if (inject_type == "read") {
        ioop = ceph::io_exerciser::InjectReadErrorOp::generate(shard, type,
                                                               when, duration);
      } else if (inject_type == "write") {
        ioop = ceph::io_exerciser::InjectWriteErrorOp::generate(shard, type,
                                                                when, duration);
      } else {
        clear_tokens();
        ioop.reset();
        any_op_failed = true;
        derr << fmt::format(
                    "Invalid injecterror io_type '{}'. Expected: injecterror "
                    "<read|write> <shard> [type] [good_count] [fail_count]. "
                    "No action performed.",
                    inject_type)
             << dendl;
      }
    } else if (op == "clearinject") {
      std::string inject_type = get_token();
      int shard = get_numeric_token();
      std::optional<int> type = get_optional_numeric_token();
      if (inject_type == "read") {
        ioop =
            ceph::io_exerciser::ClearReadErrorInjectOp::generate(shard, type);
      } else if (inject_type == "write") {
        ioop =
            ceph::io_exerciser::ClearWriteErrorInjectOp::generate(shard, type);
      } else {
        clear_tokens();
        ioop.reset();
        any_op_failed = true;
        derr << fmt::format(
                    "Invalid clearinject io_type '{}'. Expected: clearinject "
                    "<read|write> <shard> [type]. No action performed.",
                    inject_type)
             << dendl;
      }
    } else {
      clear_tokens();
      ioop.reset();
      any_op_failed = true;
      derr << fmt::format(
                  "Invalid op '{}'. Type 'help' to list commands. "
                  "No action performed.",
                  op)
           << dendl;
    }
    // A command must consume its whole input line. Leftover tokens mean too
    // many arguments were supplied; reject the command rather than silently
    // running it and treating the extras as further (invalid) ops.
    if (ioop && tokens != split.end()) {
      derr << fmt::format("Too many arguments for op '{}'. No action performed.",
                          op)
           << dendl;
      any_op_failed = true;
      clear_tokens();
      ioop.reset();
    }
    if (ioop) {
      const std::string op_desc =
          fmt::format("{} {}", model->get_primary_oid(),
                      ioop->to_string(model->get_block_size()));
      const ceph::io_exerciser::OpType optype = ioop->getOpType();
      const bool expects_failure = op_expects_failure(*ioop);
      const size_t errors_before = model->error_count();

      // Apply the op (and its barrier). A thrown invariant violation means the
      // op FAILED; catch it here so we can report a verdict and keep the
      // session alive.
      bool threw = false;
      std::string throw_what;
      try {
        model->applyIoOp(*ioop);
        done = optype == ceph::io_exerciser::OpType::Done;
        if (!done) {
          ioop = ceph::io_exerciser::BarrierOp::generate();
          model->applyIoOp(*ioop);
        }
      } catch (const ceph::io_exerciser::IoException& e) {
        threw = true;
        throw_what = e.what();
        clear_tokens();
      }

      // A single result line per op carrying a clear OK / FAILED verdict.
      // Distinct wording is used for ops that are expected to fail,
      // so a legitimate "failed as expected" is never confused with a bug
      // (nor an expected-failure op that wrongly succeeds).
      if (optype != ceph::io_exerciser::OpType::Done) {
        const bool op_failed = threw || (model->error_count() > errors_before);
        any_op_failed |= op_failed;
        std::string status;
        if (op_failed) {
          if (threw) {
            status = fmt::format("FAILED ({})", throw_what);
          } else {
            status = expects_failure ? "FAILED (succeeded unexpectedly)"
                                     : "FAILED";
          }
          // Log failures at error level (-1) so they stand out in the log.
          derr << op_desc << ": " << status << dendl;
        } else {
          status = expects_failure ? "OK (failed as expected)" : "OK";
          dout(0) << op_desc << ": " << status << dendl;
        }
      }

      // Flush the async log so the result line is written before the detailed
      // error lines below (and before the next prompt).
      g_ceph_context->_log->flush();

      // Detailed runtime errors recorded against the model (e.g. async read
      // validation failures). These supplement the FAILED verdict above.
      auto errs = model->get_errors();
      for (size_t i = printed_errors; i < errs.size(); i++) {
        std::cerr << fmt::format("Error: {}: {}", errs[i].op_desc,
                                 errs[i].detail)
                  << std::endl;
      }
      printed_errors = errs.size();
    }
   } catch (const std::exception& e) {
      // Any parse or model error (malformed/overlapping op, a bad numeric
      // argument, an invalid op, etc.): report it and keep the interactive
      // session alive rather than aborting it.
      // Flush the async log first so the op echo precedes the error line.
      g_ceph_context->_log->flush();
      std::cerr << "Error: " << e.what() << std::endl;
      any_op_failed = true;
      clear_tokens();
    }
  }

  // Non-zero exit if any op failed (thrown invariant violation or a recorded
  // runtime error).
  return !(any_op_failed || model->has_errors());
}

namespace {
// One error, formatted for both the live output and the final summary.
// Primary errors (the first observed per object) are the trustworthy ones;
// errors recorded after a primary may be cascades from a diverged model.
std::string format_error(size_t n, const ceph::io_exerciser::IoError& e) {
  std::string seq = "unknown";
  if (e.seq_id >= 0 && e.seq_id < ceph::io_exerciser::sequence_count()) {
    seq = fmt::format("{} ({})",
                      ceph::io_exerciser::io_sequence_registry()[e.seq_id].name,
                      e.seq_id);
  }
  return fmt::format(
      "  [{}] oid={} seq={} step={}{}\n        op: {}\n        {}", n, e.oid,
      seq, e.step, e.primary ? "" : " (subsequent - model may have diverged)",
      e.op_desc.empty() ? "(unknown)" : e.op_desc, e.detail);
}

// What happened to one test object, for the final summary.
struct ObjectResult {
  std::string name;
  std::string outcome;
  int num_io = 0;
  // The exception that stopped the run, if this object raised it: either an
  // internal test error, or a cluster command the test needed failing
  // (harness_error_is_command_failure). Listed separately from the OSD/data
  // errors below.
  std::optional<ceph::io_exerciser::IoError> harness_error;
  bool harness_error_is_command_failure = false;
  std::vector<ceph::io_exerciser::IoError> errors;
};

// Print a summary of every object's outcome and errors, grouped by object.
void print_error_summary(const std::vector<ObjectResult>& results) {
  // Flush the async ceph log so the summary isn't interleaved with dout output.
  g_ceph_context->_log->flush();
  size_t total = 0;
  for (const auto& r : results) {
    total += r.errors.size() + (r.harness_error ? 1 : 0);
  }
  std::cerr << "\n==================== TEST FAILED ===================="
            << std::endl;
  std::cerr << fmt::format("{} error(s) recorded across {} object(s):", total,
                           results.size())
            << std::endl;
  for (const auto& r : results) {
    std::cerr << fmt::format("\nObject {}: {} error(s), {} IOs, {}", r.name,
                             r.errors.size() + (r.harness_error ? 1 : 0),
                             r.num_io, r.outcome)
              << std::endl;
    if (r.harness_error) {
      std::cerr << (r.harness_error_is_command_failure
                        ? "  Cluster command failed (stopped the test):"
                        : "  Internal test error (a bug in the test, not an "
                          "OSD failure):")
                << std::endl;
      std::cerr << format_error(1, *r.harness_error) << std::endl;
    }
    for (size_t i = 0; i < r.errors.size(); i++) {
      std::cerr << format_error(i + 1, r.errors[i]) << std::endl;
    }
  }
  std::cerr << "====================================================="
            << std::endl;
}

// Print the summary for a run in which no errors were recorded, in the same
// style as the failure summary.
void print_success_summary(const std::vector<ObjectResult>& results) {
  g_ceph_context->_log->flush();
  std::cout << "\n=================== TEST SUCCEEDED ==================="
            << std::endl;
  std::cout << fmt::format("No errors recorded across {} object(s):",
                           results.size())
            << std::endl;
  for (const auto& r : results) {
    std::cout << fmt::format("  Object {}: {} IOs, {}", r.name, r.num_io,
                             r.outcome)
              << std::endl;
  }
  std::cout << "====================================================="
            << std::endl;
}
}  // namespace

bool ceph::io_sequence::tester::TestRunner::run_automated_test() {
  // Create a test for each object
  std::vector<std::shared_ptr<ceph::io_sequence::tester::TestObject>>
      test_objects;
  // The name each object was created with. get_oid() can change during a run
  // (swap, or renaming with --dont_delete_objects), so use this in output.
  std::vector<std::string> object_names;

  for (int obj = 0; obj < num_object_pairs; obj++) {
    std::string primary_name;
    std::string secondary_name;
    if (obj == 0) {
      primary_name = primary_object_name;
      secondary_name = secondary_object_name;
    } else {
      primary_name = primary_object_name + std::to_string(obj);
      secondary_name = secondary_object_name + std::to_string(obj);
    }
    try {
      test_objects.push_back(
          std::make_shared<ceph::io_sequence::tester::TestObject>(
              primary_name, secondary_name, rados, asio, sbs, spo, sos, snt, ssr, rng, lock, cond,
              dryrun, verbose, seqseed, testrecovery, checkconsistency, delete_objects,
              balanced_read_percentage, data_generation_type));
      test_objects.back()->configure_error_handling(continue_on_error,
                                                    max_errors);
      object_names.push_back(primary_name);
    }
    catch (const std::runtime_error &e) {
      std::cerr << "Error: " << e.what() << std::endl;
      return false;
    }
    catch (const std::invalid_argument &e) {
      std::cerr << "Error: " << e.what() << std::endl;
      return false;
    }
  }
  if (!dryrun) {
    rados.wait_for_latest_osdmap();
  }

  // Main loop of test - while any test object is still active, check to see
  // if any are able to start a new I/O. If all active test objects are
  // waiting for I/O to complete then wait on a cond that is signalled each
  // time an I/O completes.
  //
  // Error limits are per object. When an object's model asks it to stop
  // (its first error in fail-fast mode, or --max_errors reached with
  // --continue_on_error), only that object stops issuing I/O; the others
  // keep running. The loop ends once every object has either completed its
  // sequences or stopped. Each object runs against its own pool and
  // configuration, so an error in one must not hide results from another.
  //
  // The exception is an IoException from the model or sequence generator:
  // either an internal test error (a bug in the test itself, not an OSD
  // finding) or a cluster command the test needs failing (IoCommandException).
  // Either way the test cannot carry on as intended, so it stops the whole
  // run.
  const size_t num_objects = test_objects.size();
  std::vector<std::optional<ceph::io_exerciser::IoError>> harness_errors(
      num_objects);
  std::vector<bool> harness_command_failure(num_objects, false);
  bool harness_stop = false;

  // Whether each object's stop has been announced. The errors themselves are
  // printed once, in the summary at the end (and, in verbose mode, also
  // logged by the model at the moment each one is detected).
  std::vector<bool> stop_announced(num_objects, false);

  auto is_active = [](ceph::io_sequence::tester::TestObject& to) {
    return !to.finished() && !to.should_stop();
  };

  // Announce once when object i stops because of its errors.
  auto report_stop = [&](size_t i) {
    auto& to = *test_objects[i];
    if (!stop_announced[i] && !to.finished() && to.should_stop()) {
      stop_announced[i] = true;
      dout(0) << fmt::format(
                     "{}: stopping I/O to this object after {} error(s) ({}); "
                     "other objects will continue",
                     object_names[i], to.error_count(),
                     continue_on_error
                         ? fmt::format("--max_errors {} reached", max_errors)
                         : "first error; pass --continue_on_error to keep "
                           "going")
              << dendl;
    }
  };

  while (!harness_stop) {
    bool any_active = false;
    bool started_io = false;
    for (size_t i = 0; i < num_objects; i++) {
      auto& to = *test_objects[i];
      report_stop(i);
      if (!is_active(to)) {
        continue;
      }
      any_active = true;
      lock.lock();
      bool ready = to.readyForIo();
      lock.unlock();
      if (!ready) {
        continue;
      }
      try {
        to.next();
        started_io = true;
      } catch (const ceph::io_exerciser::IoOpException& e) {
        harness_errors[i] = e.error;
        harness_command_failure[i] = e.command_failure;
        harness_stop = true;
        break;
      } catch (const ceph::io_exerciser::IoException& e) {
        harness_errors[i] = ceph::io_exerciser::IoError{
            .oid = to.get_oid(), .detail = e.what()};
        harness_command_failure[i] =
            dynamic_cast<const ceph::io_exerciser::IoCommandException*>(&e) !=
            nullptr;
        harness_stop = true;
        break;
      }
    }
    if (harness_stop || !any_active) {
      break;
    }
    if (!started_io) {
      std::unique_lock l(lock);
      // Recheck with lock in case anything has changed. Every active object
      // that is not ready has I/O in flight, whose completion signals cond.
      bool need_wait = true;
      for (auto& to : test_objects) {
        if (is_active(*to) && to->readyForIo()) {
          need_wait = false;
          break;
        }
      }
      if (need_wait) {
        cond.wait(l);
      }
    }
  }

  // Drain any outstanding asynchronous I/O before tearing the objects down, so
  // in-flight completion callbacks (which reference the model) do not run
  // against freed state. This also lets late errors be recorded.
  for (auto& to : test_objects) {
    to->drain();
  }

  // Build each object's result for the summary.
  std::vector<ObjectResult> results;
  int total_io = 0;
  bool any_errors = false;
  for (size_t i = 0; i < num_objects; i++) {
    auto& to = *test_objects[i];
    ObjectResult r;
    r.name = object_names[i];
    r.num_io = to.get_num_io();
    r.harness_error = harness_errors[i];
    r.harness_error_is_command_failure = harness_command_failure[i];
    r.errors = to.get_errors();
    if (r.harness_error) {
      r.outcome = r.harness_error_is_command_failure
                      ? "stopped because a cluster command failed"
                      : "stopped by an internal test error";
    } else if (to.finished()) {
      r.outcome = "completed all sequences";
    } else if (to.should_stop()) {
      r.outcome = continue_on_error
                      ? fmt::format("stopped after reaching --max_errors {}",
                                    max_errors)
                      : "stopped at its first error";
    } else {
      r.outcome = "interrupted because another object stopped the test";
    }
    total_io += r.num_io;
    any_errors |= r.harness_error.has_value() || !r.errors.empty();
    results.push_back(std::move(r));
  }
  dout(0) << "Total number of IOs = " << total_io << dendl;

  if (any_errors) {
    print_error_summary(results);
    return false;
  }

  print_success_summary(results);
  return true;
}

int main(int argc, char** argv) {
  auto args = argv_to_vec(argc, argv);
  env_to_vec(args);
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_UTILITY, 0);
  common_init_finish(cct.get());

  po::variables_map vm;
  int rc = parse_io_seq_options(vm, argc, argv);
  if (rc != 0) {
    return rc;
  }

  librados::Rados rados;
  if (!vm.contains("dryrun")) {
    rc = rados.init_with_context(g_ceph_context);
    if (rc != 0) {
      std::cerr << fmt::format("Error: Failed to initialise the RADOS client: "
                               "{} ({})",
                               cpp_strerror(rc), rc)
                << std::endl;
      return 1;
    }
    rc = rados.connect();
    if (rc != 0) {
      std::cerr << fmt::format("Error: Failed to connect to the cluster: {} "
                               "({}). Check the cluster is running and the "
                               "ceph.conf and keyring are correct.",
                               cpp_strerror(rc), rc)
                << std::endl;
      return 1;
    }
  }

  std::unique_ptr<ceph::io_sequence::tester::TestRunner> runner;
  try {
    runner =
        std::make_unique<ceph::io_sequence::tester::TestRunner>(cct, vm, rados);
  } catch (const std::exception& e) {
    std::cerr << "Error: " << e.what() << std::endl;
    return 1;
  }

  // Safety net: any IoException (or other std::exception) that escapes the
  // test loops is reported and turned into a non-zero exit rather than an
  // unhandled-exception terminate / core dump.
  try {
    if (!runner->run_test()) {
      return 1;
    }
  } catch (const std::exception& e) {
    std::cerr << "Error: " << e.what() << std::endl;
    return 1;
  }

  return 0;
}
