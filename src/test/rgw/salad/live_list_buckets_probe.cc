// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <curl/curl.h>
#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <fstream>
#include <iterator>
#include <optional>
#include <ostream>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

constexpr std::string_view default_endpoint = "http://127.0.0.1:8000";
constexpr std::string_view default_swift_user = "test:tester";
constexpr std::string_view default_swift_key = "testing";

std::string env_or(const char *name, const std::string_view fallback)
{
  if (const char *value = std::getenv(name); value && '\0' != *value) {
    return value;
  }

  return std::string { fallback };
}

std::uint64_t env_count(const char *name, const std::uint64_t fallback)
{
  const char *value = std::getenv(name);
  if (nullptr == value || '\0' == *value) {
    return fallback;
  }

  std::uint64_t out = 0;
  const std::string_view input { value };
  const auto first = std::data(input);
  const auto last = first + std::size(input);
  const auto [end, error] = std::from_chars(first, last, out);
  if (std::errc {} != error || end != last) {
    throw std::runtime_error {
      fmt::format("{} must be a non-negative integer", name)
    };
  }

  return out;
}

std::string utc_timestamp()
{
  const auto now = std::chrono::system_clock::to_time_t(
    std::chrono::system_clock::now());
  std::tm tm {};
  gmtime_r(&now, &tm);

  std::array<char, 64> out {};
  if (0 == std::strftime(std::data(out), std::size(out),
                         "%Y-%m-%dT%H:%M:%SZ", &tm)) {
    throw std::runtime_error { "failed to format UTC timestamp" };
  }

  return std::data(out);
}

std::string url_escape(const std::string_view input)
{
  std::string out;
  out.reserve(std::size(input));

  for (const auto ch : input) {
    const auto byte = static_cast<unsigned char>(ch);
    if (std::isalnum(byte) || '-' == ch || '_' == ch || '.' == ch ||
        '~' == ch) {
      out.push_back(ch);
      continue;
    }

    fmt::format_to(std::back_inserter(out), "%{:02X}", byte);
  }

  return out;
}

struct http_response final {
  long status = 0;
  std::string body;
  std::vector<std::string> headers;
};

std::size_t append_response(char *ptr, const std::size_t size,
                            const std::size_t nmemb, void *userdata)
{
  auto *body = static_cast<std::string*>(userdata);
  body->append(ptr, size * nmemb);

  return size * nmemb;
}

std::size_t append_header(char *ptr, const std::size_t size,
                          const std::size_t nmemb, void *userdata)
{
  auto *headers = static_cast<std::vector<std::string>*>(userdata);
  std::string header { ptr, size * nmemb };
  while (!std::empty(header) &&
         ('\r' == header.back() || '\n' == header.back())) {
    header.pop_back();
  }
  if (!std::empty(header)) {
    headers->push_back(std::move(header));
  }

  return size * nmemb;
}

struct upload_body final {
  std::string_view body;
  std::size_t offset = 0;
};

std::size_t read_upload(char *ptr, const std::size_t size,
                        const std::size_t nmemb, void *userdata)
{
  auto& upload = *static_cast<upload_body*>(userdata);
  const auto available = std::size(upload.body) - upload.offset;
  const auto count = std::min(available, size * nmemb);

  std::ranges::copy(upload.body.substr(upload.offset, count), ptr);
  upload.offset += count;

  return count;
}

struct request_view final {
  std::vector<std::string> headers;
  std::string_view body;
};

class http_client final {
 public:
  explicit http_client(std::string endpoint)
    : endpoint(std::move(endpoint))
  {
    if (CURLcode::CURLE_OK != curl_global_init(CURL_GLOBAL_DEFAULT)) {
      throw std::runtime_error { "curl_global_init failed" };
    }
  }

  ~http_client()
  {
    curl_global_cleanup();
  }

  http_client(const http_client&) = delete;
  http_client& operator=(const http_client&) = delete;

  http_response request(const std::string_view method,
                        const std::string_view path,
                        const request_view& request = {}) const
  {
    CURL *curl = curl_easy_init();
    if (nullptr == curl) {
      throw std::runtime_error { "curl_easy_init failed" };
    }

    struct curl_slist *headers = nullptr;
    for (const auto& header : request.headers) {
      headers = curl_slist_append(headers, header.c_str());
    }

    http_response response;
    upload_body upload { .body = request.body };
    char error[CURL_ERROR_SIZE] {};
    const auto url = fmt::format("{}{}", endpoint, path);
    const auto method_string = std::string { method };

    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_CUSTOMREQUEST, method_string.c_str());
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_ERRORBUFFER, error);
    curl_easy_setopt(curl, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, append_response);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response.body);
    curl_easy_setopt(curl, CURLOPT_HEADERFUNCTION, append_header);
    curl_easy_setopt(curl, CURLOPT_HEADERDATA, &response.headers);

    if ("PUT" == method) {
      curl_easy_setopt(curl, CURLOPT_UPLOAD, 1L);
      curl_easy_setopt(curl, CURLOPT_READFUNCTION, read_upload);
      curl_easy_setopt(curl, CURLOPT_READDATA, &upload);
      curl_easy_setopt(curl, CURLOPT_INFILESIZE_LARGE,
                       static_cast<curl_off_t>(std::size(request.body)));
    }

    const auto rc = curl_easy_perform(curl);
    curl_easy_getinfo(curl, CURLINFO_RESPONSE_CODE, &response.status);
    curl_slist_free_all(headers);
    curl_easy_cleanup(curl);

    if (CURLcode::CURLE_OK != rc) {
      throw std::runtime_error {
        fmt::format("curl request failed: {}", error[0] ? error
                                                        : curl_easy_strerror(rc))
      };
    }

    return response;
  }

 private:
  std::string endpoint;
};

void require_success(const http_response& response,
                     const std::string_view action)
{
  if (200 <= response.status && response.status < 300) {
    return;
  }

  throw std::runtime_error {
    fmt::format("{} failed with HTTP {}: {}", action, response.status,
                response.body)
  };
}

std::optional<std::string_view> header_value(const http_response& response,
                                             const std::string_view name)
{
  const auto prefix = fmt::format("{}:", name);
  const auto found = std::ranges::find_if(response.headers, [&](const auto& h) {
    if (std::size(h) < std::size(prefix)) {
      return false;
    }

    const auto header_prefix = std::string_view { h }.substr(
      0, std::size(prefix));
    return std::ranges::equal(prefix, header_prefix, [](const char lhs,
                                                        const char rhs) {
      return static_cast<char>(std::tolower(static_cast<unsigned char>(lhs))) ==
             static_cast<char>(std::tolower(static_cast<unsigned char>(rhs)));
    });
  });
  if (found == std::end(response.headers)) {
    return std::nullopt;
  }

  std::string_view value { *found };
  value.remove_prefix(std::size(prefix));
  while (!std::empty(value) && ' ' == value.front()) {
    value.remove_prefix(1);
  }

  return value;
}

struct swift_session final {
  std::string storage_url;
  std::string token;
};

swift_session swift_auth(const http_client& client,
                         const std::string_view user,
                         const std::string_view key)
{
  const auto response = client.request("GET", "/auth/v1.0", {
    .headers = {
      fmt::format("X-Auth-User: {}", user),
      fmt::format("X-Auth-Key: {}", key)
    }
  });
  require_success(response, "swift auth");

  const auto storage_url = header_value(response, "X-Storage-Url");
  const auto token = header_value(response, "X-Auth-Token");
  if (!storage_url || !token) {
    throw std::runtime_error { "swift auth response omitted storage URL or token" };
  }

  return {
    .storage_url = std::string { *storage_url },
    .token = std::string { *token }
  };
}

std::string swift_storage_path(const swift_session& session,
                               const std::string_view endpoint)
{
  if (!session.storage_url.starts_with(endpoint)) {
    throw std::runtime_error {
      fmt::format("swift storage URL {} does not start with endpoint {}",
                  session.storage_url, endpoint)
    };
  }

  return session.storage_url.substr(std::size(endpoint));
}

std::vector<std::string> bucket_names(const std::string_view base,
                                      const std::uint64_t count)
{
  std::vector<std::string> out;
  out.reserve(static_cast<std::size_t>(count));

  for (std::uint64_t i = 0; i < count; ++i) {
    out.push_back(1 == count ? std::string { base }
                             : fmt::format("{}-{:05}", base, i));
  }

  return out;
}

template <typename FunctionT>
std::chrono::nanoseconds measured(FunctionT&& function)
{
  const auto start = std::chrono::steady_clock::now();
  function();

  return std::chrono::steady_clock::now() - start;
}

double milliseconds(const std::chrono::nanoseconds duration)
{
  return std::chrono::duration<double, std::milli>(duration).count();
}

struct list_sample final {
  std::chrono::nanoseconds duration {};
};

std::uint64_t count_json_bucket_names(const std::string_view body)
{
  constexpr std::string_view name_field = "\"name\"";
  std::uint64_t count = 0;
  auto input = body;

  while (!std::empty(input)) {
    const auto next = input.find(name_field);
    if (std::string_view::npos == next) {
      return count;
    }
    input.remove_prefix(next + std::size(name_field));
    ++count;
  }

  return count;
}

http_response swift_list_buckets(const http_client& client,
                                 const swift_session& session,
                                 const std::string_view storage_path,
                                 const bool stats)
{
  return client.request("GET", fmt::format(
    "{}?format=json&stats={}", storage_path, stats ? "true" : "false"), {
    .headers = {
      fmt::format("X-Auth-Token: {}", session.token)
    }
  });
}

std::vector<list_sample> sample_list_buckets(const http_client& client,
                                             const swift_session& session,
                                             const std::string_view storage_path,
                                             const bool stats,
                                             const std::uint64_t repeats,
                                             const std::uint64_t expected_rows)
{
  std::vector<list_sample> samples;
  samples.reserve(static_cast<std::size_t>(repeats));

  for (std::uint64_t i = 0; i < repeats; ++i) {
    http_response response;
    const auto duration = measured([&] {
      response = swift_list_buckets(client, session, storage_path, stats);
    });
    require_success(response, stats ? "swift list buckets with stats"
                                    : "swift list buckets without stats");
    const auto rows = count_json_bucket_names(response.body);
    if (rows != expected_rows) {
      throw std::runtime_error {
        fmt::format("swift list buckets returned {} rows, expected {}",
                    rows, expected_rows)
      };
    }
    samples.push_back({ .duration = duration });
  }

  return samples;
}

std::chrono::nanoseconds total_duration(const std::vector<list_sample>& samples)
{
  std::chrono::nanoseconds total {};
  for (const auto& sample : samples) {
    total += sample.duration;
  }

  return total;
}

double mean_milliseconds(const std::vector<list_sample>& samples)
{
  return std::empty(samples)
    ? 0.0
    : milliseconds(total_duration(samples)) /
      static_cast<double>(std::size(samples));
}

std::vector<std::chrono::nanoseconds>
sorted_durations(const std::vector<list_sample>& samples)
{
  auto durations = samples |
                   std::views::transform(&list_sample::duration) |
                   std::ranges::to<std::vector>();
  std::ranges::sort(durations);

  return durations;
}

std::chrono::nanoseconds percentile(const std::vector<std::chrono::nanoseconds>& v,
                                    const std::size_t p)
{
  if (std::empty(v)) {
    return {};
  }

  return v[std::min(std::size(v) - 1, (std::size(v) * p) / 100)];
}

void print_samples(const std::string_view label,
                   const std::vector<list_sample>& samples)
{
  const auto durations = sorted_durations(samples);
  fmt::print("{}: {} samples, mean {:.3f} ms, min {:.3f} ms, "
             "p50 {:.3f} ms, p95 {:.3f} ms, max {:.3f} ms\n",
             label, std::size(samples), mean_milliseconds(samples),
             milliseconds(percentile(durations, 0)),
             milliseconds(percentile(durations, 50)),
             milliseconds(percentile(durations, 95)),
             milliseconds(percentile(durations, 100)));
}

void write_samples(std::ostream& out,
                   const std::string_view label,
                   const std::vector<list_sample>& samples)
{
  const auto durations = sorted_durations(samples);

  out << fmt::format("- {}_mean_ms: {:.6f}\n", label,
                     mean_milliseconds(samples));
  out << fmt::format("- {}_min_ms: {:.6f}\n", label,
                     milliseconds(percentile(durations, 0)));
  out << fmt::format("- {}_p50_ms: {:.6f}\n", label,
                     milliseconds(percentile(durations, 50)));
  out << fmt::format("- {}_p95_ms: {:.6f}\n", label,
                     milliseconds(percentile(durations, 95)));
  out << fmt::format("- {}_max_ms: {:.6f}\n", label,
                     milliseconds(percentile(durations, 100)));
  out << fmt::format("- {}_samples_ns:", label);
  for (const auto& sample : samples) {
    out << fmt::format(" {}", sample.duration.count());
  }
  out << " ns\n";
}

struct config final {
  std::string endpoint;
  std::string swift_user;
  std::string swift_key;
  std::vector<std::string> buckets;
  std::uint64_t repeats = 1;
  std::uint64_t warmup_repeats = 0;
  std::string metrics_path;
};

config config_from_env()
{
  const auto bucket_count = env_count("RGW_SALAD_BUCKETS", 32);
  const auto repeats = env_count("RGW_SALAD_BUCKET_LIST_REPEATS", 10);
  const auto warmup_repeats = env_count("RGW_SALAD_BUCKET_LIST_WARMUP", 0);
  if (0 == bucket_count) {
    throw std::runtime_error { "RGW_SALAD_BUCKETS must be at least 1" };
  }
  if (0 == repeats) {
    throw std::runtime_error {
      "RGW_SALAD_BUCKET_LIST_REPEATS must be at least 1"
    };
  }

  const auto bucket_base = env_or("RGW_SALAD_LIVE_BUCKET", fmt::format(
    "salad-swift-buckets-{}",
    std::chrono::steady_clock::now().time_since_epoch().count()));

  return {
    .endpoint = env_or("RGW_SALAD_ENDPOINT", default_endpoint),
    .swift_user = env_or("RGW_SALAD_SWIFT_USER", default_swift_user),
    .swift_key = env_or("RGW_SALAD_SWIFT_KEY", default_swift_key),
    .buckets = bucket_names(bucket_base, bucket_count),
    .repeats = repeats,
    .warmup_repeats = warmup_repeats,
    .metrics_path = env_or("RGW_SALAD_METRICS_FILE", "")
  };
}

void delete_buckets(const http_client& client,
                    const swift_session& session,
                    const std::string_view storage_path,
                    const std::vector<std::string>& buckets) noexcept
{
  try {
    for (const auto& bucket : std::views::reverse(buckets)) {
      client.request("DELETE", fmt::format("{}/{}", storage_path,
                                           url_escape(bucket)), {
        .headers = {
          fmt::format("X-Auth-Token: {}", session.token)
        }
      });
    }
  } catch (...) {
    // The vstart cluster is disposable; cleanup must not mask probe failures.
  }
}

struct bucket_cleanup final {
  const http_client& client;
  const swift_session& session;
  std::string_view storage_path;
  const std::vector<std::string>& buckets;

  ~bucket_cleanup()
  {
    delete_buckets(client, session, storage_path, buckets);
  }
};

void create_buckets(const http_client& client,
                    const swift_session& session,
                    const std::string_view storage_path,
                    const std::vector<std::string>& buckets)
{
  for (const auto& bucket : buckets) {
    require_success(client.request("PUT", fmt::format("{}/{}", storage_path,
                                                      url_escape(bucket)), {
      .headers = {
        fmt::format("X-Auth-Token: {}", session.token)
      }
    }), fmt::format("create swift bucket {}", bucket));
  }
}

void write_metrics(const config& cfg,
                   const std::string_view storage_path,
                   const std::vector<list_sample>& stats_off,
                   const std::vector<list_sample>& stats_on)
{
  if (std::empty(cfg.metrics_path)) {
    return;
  }

  std::ofstream out { cfg.metrics_path };
  if (!out) {
    throw std::runtime_error {
      fmt::format("failed to open metrics file {}", cfg.metrics_path)
    };
  }

  out << "# SALad Live ListBuckets Probe Metrics\n\n";
  out << fmt::format("- measured_at: {}\n", utc_timestamp());
  out << fmt::format("- endpoint: {}\n", cfg.endpoint);
  out << fmt::format("- storage_path: {}\n", storage_path);
  out << fmt::format("- cplusplus: {}\n", __cplusplus);
  out << fmt::format("- compiler: {}\n", __VERSION__);
  out << fmt::format("- buckets: {}\n", std::size(cfg.buckets));
  out << fmt::format("- repeats: {}\n", cfg.repeats);
  out << fmt::format("- warmup_repeats: {}\n", cfg.warmup_repeats);
  out << "\n## Samples\n\n";
  write_samples(out, "swift_list_buckets_stats_off", stats_off);
  write_samples(out, "swift_list_buckets_stats_on", stats_on);
}

void warm_list_buckets(const http_client& client,
                       const swift_session& session,
                       const std::string_view storage_path,
                       const bool stats,
                       const std::uint64_t repeats,
                       const std::uint64_t expected_rows)
{
  if (0 == repeats) {
    return;
  }

  (void) sample_list_buckets(client, session, storage_path, stats, repeats,
                             expected_rows);
}

int run()
{
  const auto cfg = config_from_env();
  const http_client client { cfg.endpoint };
  const auto session = swift_auth(client, cfg.swift_user, cfg.swift_key);
  const auto storage_path = swift_storage_path(session, cfg.endpoint);
  const bucket_cleanup cleanup { client, session, storage_path, cfg.buckets };

  create_buckets(client, session, storage_path, cfg.buckets);

  warm_list_buckets(client, session, storage_path, false, cfg.warmup_repeats,
                    std::size(cfg.buckets));
  warm_list_buckets(client, session, storage_path, true, cfg.warmup_repeats,
                    std::size(cfg.buckets));

  const auto stats_off = sample_list_buckets(client, session, storage_path,
                                             false, cfg.repeats,
                                             std::size(cfg.buckets));
  const auto stats_on = sample_list_buckets(client, session, storage_path,
                                            true, cfg.repeats,
                                            std::size(cfg.buckets));

  print_samples("Swift ListBuckets stats=false", stats_off);
  print_samples("Swift ListBuckets stats=true", stats_on);
  write_metrics(cfg, storage_path, stats_off, stats_on);

  return 0;
}

} // namespace

int main()
try {
  return run();
} catch (const std::exception& e) {
  fmt::print(stderr, "SALad live ListBuckets probe failed: {}\n", e.what());

  return 1;
}
