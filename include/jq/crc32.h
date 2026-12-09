#pragma once
// CRC-32 (IEEE 802.3, reflected, poly 0xEDB88320). Used to detect torn or
// corrupted write-ahead-log records.

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace jq {

namespace detail {
inline const std::array<uint32_t, 256>& crc_table() {
  static const std::array<uint32_t, 256> table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int k = 0; k < 8; ++k) c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
      t[i] = c;
    }
    return t;
  }();
  return table;
}
}  // namespace detail

inline uint32_t crc32(std::string_view data) {
  const auto& t = detail::crc_table();
  uint32_t c = 0xFFFFFFFFu;
  for (unsigned char ch : data) c = t[(c ^ ch) & 0xFFu] ^ (c >> 8);
  return c ^ 0xFFFFFFFFu;
}

}  // namespace jq
