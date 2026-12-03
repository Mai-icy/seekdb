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

#include "arrow_c_data.h"

#include <charconv>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace oceanbase::sql::arrow {

struct ResultFormat {
  char kind;
  int decimal_bytes = 0;
  int scale = 0;
};

inline ResultFormat result_format(std::string_view format) {
  if (format == "tdD") return {'D'};
  if (format.size() == 1 && std::string_view("nbcsilCSILfguU").find(format.front()) != std::string_view::npos)
    return {format.front()};
  if (format.substr(0, 2) == "d:") {
    int precision = 0;
    int scale = 0;
    int bits = 128;
    const auto end = format.data() + format.size();
    auto parsed = std::from_chars(format.data() + 2, end, precision);
    if (parsed.ec == std::errc{} && parsed.ptr != end && *parsed.ptr == ',') {
      parsed = std::from_chars(parsed.ptr + 1, end, scale);
      if (parsed.ec == std::errc{} && parsed.ptr != end && *parsed.ptr == ',')
        parsed = std::from_chars(parsed.ptr + 1, end, bits);
      if (parsed.ec == std::errc{} && parsed.ptr == end && precision > 0 && precision <= 38
          && scale >= 0 && scale <= precision && (bits == 32 || bits == 64 || bits == 128))
        return {'d', bits / 8, scale};
    }
  }
  throw std::invalid_argument("Unsupported Sirius output Arrow format: " + std::string(format));
}

template <typename T>
T result_value(const void *buffer, int64_t row) {
  // SeekDB's supported Linux targets use Arrow's native byte order.
  T value;
  std::memcpy(&value, static_cast<const char *>(buffer) + row * sizeof(T), sizeof(T));
  return value;
}

inline bool result_bit(const void *buffer, int64_t row) {
  return (static_cast<const uint8_t *>(buffer)[row / 8] >> (row % 8)) & 1;
}

class ResultReader {
public:
  ResultReader() = default;
  ResultReader(const ResultReader &) = delete;
  ResultReader &operator=(const ResultReader &) = delete;
  ~ResultReader() { reset(); }

  ArrowArrayStream &stream() { return stream_; }

  void bind(size_t width) {
    if (!stream_.release || !stream_.get_schema || !stream_.get_next)
      throw std::runtime_error("Sirius did not return an Arrow result stream");
    struct Schema {
      ArrowSchema value{};
      ~Schema() { if (value.release) value.release(&value); }
    } schema;
    if (stream_.get_schema(&stream_, &schema.value))
      throw stream_error("Cannot obtain Sirius result schema");
    const auto &root = schema.value;
    if (!root.release || !root.format || std::strcmp(root.format, "+s") || root.dictionary
        || root.n_children != static_cast<int64_t>(width) || !root.children)
      throw std::invalid_argument("Unexpected Sirius result schema");
    formats_.reserve(width);
    for (size_t i = 0; i < width; ++i) {
      const auto *field = root.children[i];
      if (!field || !field->format || field->dictionary || field->n_children)
        throw std::invalid_argument("Sirius result requires flat Arrow columns");
      formats_.push_back(result_format(field->format));
    }
  }

  bool next_row() {
    while (++row_ >= batch_.length) {
      release_batch();
      if (stream_.get_next(&stream_, &batch_))
        throw stream_error("Cannot read Sirius Arrow result");
      if (!batch_.release) return false;
      if (batch_.offset != 0 || batch_.length < 0 || batch_.null_count != 0
          || batch_.n_children != static_cast<int64_t>(formats_.size()) || !batch_.children)
        throw std::invalid_argument("Invalid Sirius Arrow result batch");
      for (size_t i = 0; i < formats_.size(); ++i) {
        const auto *column = batch_.children[i];
        const auto kind = formats_[i].kind;
        const int buffers = kind == 'n' ? 0 : (kind == 'u' || kind == 'U' ? 3 : 2);
        if (!column || column->offset < 0 || column->length != batch_.length
            || column->offset > std::numeric_limits<int64_t>::max() - column->length
            || column->n_children || column->dictionary || column->n_buffers < buffers
            || (buffers && (!column->buffers
                            || (column->null_count > 0 && !column->buffers[0]))))
          throw std::invalid_argument("Invalid Sirius Arrow result column");
      }
      if (batch_.length > 0) {
        row_ = 0;
        break;
      }
    }
    return true;
  }

  const ResultFormat &format(size_t column) const { return formats_[column]; }
  const ArrowArray &column(size_t column) const { return *batch_.children[column]; }
  int64_t row() const { return row_; }

  void reset() {
    release_batch();
    if (stream_.release) stream_.release(&stream_);
    stream_ = {};
    formats_.clear();
  }

private:
  std::runtime_error stream_error(const char *fallback) {
    const auto *message = stream_.get_last_error ? stream_.get_last_error(&stream_) : nullptr;
    return std::runtime_error(message ? message : fallback);
  }

  void release_batch() {
    if (batch_.release) batch_.release(&batch_);
    batch_ = {};
    row_ = -1;
  }

  ArrowArrayStream stream_{};
  ArrowArray batch_{};
  std::vector<ResultFormat> formats_;
  int64_t row_ = -1;
};

} // namespace oceanbase::sql::arrow
