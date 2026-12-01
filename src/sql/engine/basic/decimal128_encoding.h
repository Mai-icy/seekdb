/*
 * Copyright (c) 2026 OceanBase.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>

namespace oceanbase::sql {

// Arrow and Substrait require a little-endian two's-complement coefficient.
inline void append_little_endian(std::string &out, uint64_t value, unsigned width) {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
  out.append(reinterpret_cast<const char *>(&value), width);
#else
  for (unsigned i = 0; i < width; ++i) out.push_back(static_cast<char>(value >> (8 * i)));
#endif
}

inline void append_decimal128(std::string &out, const char *text, size_t length,
                                  unsigned precision, unsigned scale) {
  if (!length || !precision || precision > 38 || scale > precision)
    throw std::invalid_argument("Invalid Decimal128 shape");
  size_t pos = 0; bool negative = text[0] == '-';
  if (negative || text[0] == '+') ++pos;
  bool dot = false, digit = false; unsigned fractional = 0;
  unsigned __int128 value = 0, bound = 1;
  for (unsigned i = 0; i < precision; ++i) bound *= 10;
  for (; pos < length; ++pos) {
    const char c = text[pos];
    if (c == '.' && !dot) { dot = true; continue; }
    if (c < '0' || c > '9') throw std::invalid_argument("Invalid Decimal128 value");
    digit = true;
    if (dot && fractional >= scale) {
      if (c != '0') throw std::invalid_argument("Decimal128 scale mismatch");
      continue;
    }
    if (value > (bound - 1 - (c - '0')) / 10)
      throw std::overflow_error("Decimal128 precision exceeded");
    value = value * 10 + (c - '0');
    if (dot) ++fractional;
  }
  if (!digit) throw std::invalid_argument("Empty Decimal128 value");
  while (fractional++ < scale) {
    if (value > (bound - 1) / 10) throw std::overflow_error("Decimal128 precision exceeded");
    value *= 10;
  }
  if (negative) value = 0 - value;
  append_little_endian(out, static_cast<uint64_t>(value), 8);
  append_little_endian(out, static_cast<uint64_t>(value >> 64), 8);
}

} // namespace oceanbase::sql
