// Schema-directed input checks scalar bools and optional tags before creating bool objects
#ifndef CEPH_RGW_DATUM_CODEC_CHECKED_INPUT_H
 #define CEPH_RGW_DATUM_CODEC_CHECKED_INPUT_H

#include "datum/codec/zpp.h"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <utility>

namespace ceph::salad::datum {

// Other native containers retain the underlying archive's representation handling:
template <typename Archive>
class checked_record_input final
{
    Archive& archive;

    zpp::bits::errc decode_field(bool& value)
    {
        std::uint8_t byte = 0;

        if (const auto error = archive(byte); zpp::bits::failure(error)) {
            return error;
        }
        if (1 < byte) {
            throw std::invalid_argument {"noncanonical binary boolean"};
        }

        value = 0 != byte;

        return {};
    }

    template <typename T>
    zpp::bits::errc decode_field(std::optional<T>& value)
    {
        bool present = false;

        if (const auto error = decode_field(present); zpp::bits::failure(error)) {
            return error;
        }
        if (!present) {
            value.reset();
            return {};
        }

        value.emplace();

        return decode_field(*value);
    }

    template <typename First, typename Second>
    zpp::bits::errc decode_field(std::pair<First, Second>& value)
    {
        return (*this)(value.first, value.second);
    }

    template <typename T>
    zpp::bits::errc decode_field(T& value)
    {
        if constexpr (binary_record<T>) {
            using fields = typename binary_schema<T>::fields;

            return serialize_schema(*this, value, fields {});
        }

        if constexpr (requires { serialize(*this, value); }) {
            return serialize(*this, value);
        }

        return archive(value);
    }

public:
    explicit checked_record_input(Archive& archive)
      : archive(archive)
    {}

public:
    static constexpr auto kind() { return zpp::bits::kind::in; }
    std::size_t position() const { return archive.position(); }

    zpp::bits::errc operator()(auto& ...values)
    {
        zpp::bits::errc result {};

        (void)((!zpp::bits::failure(result = decode_field(values))) and ...);

        return result;
    }

};

} // ceph::salad::datum

#endif // CEPH_RGW_DATUM_CODEC_CHECKED_INPUT_H
