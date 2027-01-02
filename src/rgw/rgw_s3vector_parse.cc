// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

// parsing of the JSON payload of the s3vector PutVectors request.
// the payload holds the vectors, and may be large. so, it is parsed in a single
// pass into the arrow arrays that are written to the index, without building a
// tree of JSON objects, or keeping an intermediate representation of all the vectors.
// the payload is read by glaze, according to the fields of the structures below.
// each vector is read into a structure that is reused, and from it added to the arrays.
// a payload that is not valid JSON, or does not have the structure of the request,
// fails the parsing. vectors that are invalid in any other way are kept as
// validation errors, to be sent to the client.

#include "rgw_s3vector.h"
#include "common/dout.h"
#include "common/escape.h"
#include "common/ceph_context.h"
#include <arrow/api.h>
#include <fmt/format.h>
#include <glaze/json.hpp>
#include <algorithm>

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

namespace {

  // nothing may follow the JSON that is read, and there is no need for a null after it.
  // the metadata of a vector, and the values of the fields of the metadata, are skipped
  // and kept as is. by default, glaze only verifies the structure of what it skips,
  // here it is verified to be valid JSON
  struct json_opts_t : glz::opts {
    bool validate_skipped = true;
    bool validate_trailing_whitespace = true;
  };
  constexpr json_opts_t json_opts{{.null_terminated = false}};

  // the structures below are read by glaze, according to the fields that are listed in
  // their "glaze" structure. a field that is missing from the JSON is left as is, an unknown
  // field is an error, and when a field is repeated the last one is used.

  struct vector_data_t {
    std::vector<float> float32;

    struct glaze {
      static constexpr auto value = glz::object("float32", &vector_data_t::float32);
    };
  };

  // a vector: {"key": "string", "data": {"float32": [float, ...]}, "metadata": {...}}
  // fields may come in any order. the metadata is optional, it is either a JSON object,
  // or a string that holds a JSON object, and is read as is
  struct vector_t {
    std::string key;
    vector_data_t data;
    glz::raw_json_view metadata;

    struct glaze {
      static constexpr auto value = glz::object(
          "key", &vector_t::key,
          "data", &vector_t::data,
          "metadata", &vector_t::metadata);
    };
  };

  // the top level fields of the metadata of a vector, without parsing their values
  using metadata_fields_t = std::vector<std::pair<std::string, glz::raw_json_view>>;

  // reads a vector, and adds it to the arrays. a single one is used for all of the vectors
  struct vector_reader_t {
    vector_reader_t(put_vectors_data_t& _data, std::vector<validation_error_t>& _errors, size_t _max_vectors) :
      data(_data), errors(_errors), max_vectors(_max_vectors) {}
    // set the arrays in the result of the parsing. returns false on failure
    bool finish() {
      return keys.Finish(&data.keys).ok() &&
        values.Finish(&data.values).ok() &&
        metadata.Finish(&data.metadata).ok();
    }

  private:
    // the result of the parsing, other than the arrays
    put_vectors_data_t& data;
    // the validation error of the first invalid vector
    std::vector<validation_error_t>& errors;
    const size_t max_vectors;
    // the builders of the arrays that are filled while parsing
    arrow::StringBuilder keys;
    arrow::FloatBuilder values;
    arrow::StringBuilder metadata;
    // the vector that was read
    vector_t vector;
    // objects that are reused between the vectors, to avoid allocations
    std::string metadata_str;
    metadata_fields_t metadata_fields;

    // called by glaze with a vector that it read, and only if reading it did not fail.
    // vectors that are over the maximum, or follow a vector of a different dimension,
    // are only counted. returning false stops the parsing
    bool vector_read(vector_t&& _vector) {
      vector = std::move(_vector);
      const bool added = data.num_vectors >= max_vectors || data.dimension_mismatch || add_vector();
      ++data.num_vectors;
      return added;
    }

    // add a validation error
    void add_error(std::string path, std::string message) {
      errors.push_back({std::move(path), std::move(message)});
    }

    // verify the vector that was read, and add it to the arrays.
    // the first vector sets the dimension, the other vectors must match it.
    // returns false if the vector is invalid, after adding a validation error,
    // or on failure to add to the arrays
    bool add_vector() {
      const auto vi = data.num_vectors;
      const auto& vector_values = vector.data.float32;
      if (vector.key.empty()) {
        add_error(fmt::format("vectors[{}].key", vi), "must not be empty");
        return false;
      }
      if (vector_values.empty()) {
        add_error(fmt::format("vectors[{}].data", vi), "missing data");
        return false;
      }
      if (data.dimension == 0) {
        data.dimension = vector_values.size();
      } else if (vector_values.size() != data.dimension) {
        // reported once the dimension of the index is known, so the parsing goes on
        data.dimension_mismatch.emplace(vi, vector_values.size());
        return true;
      }
      if (!values.AppendValues(vector_values.data(), vector_values.size()).ok() ||
          !keys.Append(vector.key).ok() ||
          !add_vector_metadata()) {
        return false;
      }
      ++data.num_rows;
      return true;
    }

    // verify the metadata of the vector that was read, and add it to the array of metadata.
    // returns false if the metadata is invalid, after adding a validation error,
    // or on failure to add to the array
    bool add_vector_metadata() {
      const auto path = [this] { return fmt::format("vectors[{}].metadata", data.num_vectors); };
      std::string_view value = vector.metadata.str;
      if (value.empty()) {
        return metadata.AppendNull().ok();
      }
      if (value.size() > max_metadata_size) {
        add_error(path(), fmt::format("size ({}) must not exceed {} bytes", value.size(), max_metadata_size));
        return false;
      }
      if (value.front() == '"') {
        if (glz::read<json_opts>(metadata_str, value)) {
          add_error(path(), "invalid JSON");
          return false;
        }
        value = metadata_str;
        if (value.empty()) {
          return metadata.AppendNull().ok();
        }
      }
      const auto& fields = metadata_fields;
      if (glz::read<json_opts>(metadata_fields, value)) {
        add_error(path(), "invalid JSON");
        return false;
      }
      for (auto field = fields.begin(); field != fields.end(); ++field) {
        const auto& name = field->first;
        if (std::any_of(fields.begin(), field, [&name](const auto& other) { return other.first == name; })) {
          add_error(fmt::format("{}.{}", path(), name), "field name must not be duplicated");
          return false;
        }
        if (size_t(field - fields.begin()) >= max_metadata_keys) {
          add_error(path(), fmt::format("must not have more than {} fields", max_metadata_keys));
          return false;
        }
        if (const auto result = validate_metadata_key_name(name); !result) {
          add_error(fmt::format("{}.{}", path(), name), fmt::format("field name {}", result.error()));
          return false;
        }
        if (field->second.str == "null") {
          add_error(fmt::format("{}.{}", path(), name), "null values are not supported");
          return false;
        }
      }
      return metadata.Append(value).ok();
    }

  public:
    // glaze reads a vector, and then calls this with it. setting an error stops the parsing
    struct vector_read_t {
      void operator()(vector_reader_t& reader, vector_t&& vector, glz::context& ctx) const {
        if (!reader.vector_read(std::move(vector))) {
          ctx.error = glz::error_code::syntax_error;
        }
      }
    };

    struct glaze {
      static constexpr auto value = glz::custom<vector_read_t{}, nullptr>;
    };
  };

  // the vectors: [vector, ...]
  // glaze reads a JSON array into any container that has the interface of a standard one.
  // it has a single element that is used for all of the vectors
  struct vectors_t {
    vectors_t(put_vectors_data_t& data, std::vector<validation_error_t>& errors, size_t max_vectors) :
      reader{data, errors, max_vectors} {}

    // what glaze needs in order to read into it as a container. it always looks empty
    using value_type = vector_reader_t;
    using reference = vector_reader_t&;
    using iterator = vector_reader_t*;
    size_t size() const { return 0; }
    iterator begin() { return nullptr; }
    iterator end() { return nullptr; }

    reference emplace_back() {
      return reader;
    }
    vector_reader_t reader;
  };

  // the request: {"indexName": "string", "vectorBucketName": "string", "indexArn": "string", "vectors": [...]}
  struct request_t {
    request_t(put_vectors_data_t& data, std::vector<validation_error_t>& errors, size_t max_vectors) :
      vectors{data, errors, max_vectors} {}
    std::string index_name;
    std::string vector_bucket_name;
    std::string index_arn;
    vectors_t vectors;

    // the fields that glaze reads
    struct glaze {
      static constexpr auto value = glz::object(
          "indexName", &request_t::index_name,
          "vectorBucketName", &request_t::vector_bucket_name,
          "indexArn", &request_t::index_arn,
          "vectors", &request_t::vectors);
    };

    bool finish() {
      return vectors.reader.finish();
    }
  };

} // anonymous namespace

int parse_put_vectors(const DoutPrefixProvider* dpp, std::string_view payload, put_vectors_t& request,
    std::vector<validation_error_t>& errors) {
  auto& data = request.data;
  data = {};
  request.index_arn = boost::none;

  request_t parsed(data, errors, dpp->get_cct()->_conf->rgw_s3vector_max_put_vectors);

  if (const auto error = glz::read<json_opts>(parsed, payload); error) {
    if (errors.empty()) {
      ldpp_dout(dpp, 1) << "ERROR: failed to parse JSON s3vector PutVectors payload: "
        << json_stream_escaper(glz::format_error(error, payload)) << dendl;
    } else {
      // the parsing was stopped at an invalid vector
      ldpp_dout(dpp, 1) << "ERROR: s3vector invalid vector in PutVectors payload. "
        << json_stream_escaper(errors.front().path) << ": " << errors.front().message << dendl;
    }
    data = {};
    return -EINVAL;
  }
  if (!parsed.finish()) {
    ldpp_dout(dpp, 1) << "ERROR: failed to convert s3vector PutVectors payload to arrow arrays" << dendl;
    data = {};
    return -EINVAL;
  }
  // the number of vectors is verified in put_vectors()
  request.index_name = std::move(parsed.index_name);
  request.vector_bucket_name = std::move(parsed.vector_bucket_name);
  return resolve_index_name(dpp, parsed.index_arn, request.vector_bucket_name, request.index_name, request.index_arn);
}

} // namespace rgw::s3vector

