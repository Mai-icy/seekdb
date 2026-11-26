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
#include <atomic>
#include <cerrno>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace oceanbase { namespace sql { namespace arrow {

// Engine-independent flat Arrow input contract. The source owns storage/MVCC,
// projection and predicate semantics. Arrow data is already visibility-filtered.
struct Field {
  std::string name, format;
  bool nullable = true;
  size_t width() const {
    if (format == "u") return 0;
    if (format == "c") return 1;
    if (format == "s") return 2;
    if (format == "i" || format == "f" || format == "tdD") return 4;
    if (format == "l" || format == "g") return 8;
    if (format.compare(0, 2, "d:") == 0) {
      auto comma = format.find(',', 2);
      if (comma != std::string::npos) {
        const auto p = format.substr(2, comma - 2), s = format.substr(comma + 1);
        if (!p.empty() && !s.empty() && p.size() <= 2 && s.size() <= 2
            && p.find_first_not_of("0123456789") == std::string::npos
            && s.find_first_not_of("0123456789") == std::string::npos
            && std::stoi(p) >= 1 && std::stoi(p) <= 38 && std::stoi(s) <= std::stoi(p)) return 16;
      }
    }
    throw std::invalid_argument("Unsupported Arrow input format: " + format);
  }
};
struct Limits {
  size_t rows = 65536;
  size_t payload_bytes = 12 * 1024 * 1024;
  size_t retained_bytes = 32 * 1024 * 1024;
};
struct ColumnBuffers { std::string validity, offsets, values; };
struct Batch {
  size_t rows = 0;
  std::vector<ColumnBuffers> columns;
};

// All stream operations are serialized on the source/query thread. Only cancel()
// and exported array/schema release may run on other threads. Arrays own detached
// buffers and can outlive the reader, transaction and source. One outstanding
// root is allowed: EAGAIN never advances the source. Cancellation is sticky;
// callers must also interrupt their storage wait using the query cancellation.
// Source temporaries are NOT charged by this wrapper; source implementations
// must independently bound them. Limits cover each accepted batch's buffers.
class Reader {
public:
  using Next = std::function<bool(Batch &)>; // false = EOF; true may be zero rows
  Reader(std::vector<Field> fields, Limits limits, Next next)
      : fields_(std::move(fields)), limits_(limits), next_(std::move(next)) {
    if (fields_.empty() || fields_.size() > 1024 || !next_ || !limits.rows
        || limits.rows > INT32_MAX || !limits.payload_bytes || !limits.retained_bytes)
      throw std::invalid_argument("Invalid Arrow reader declaration");
    for (const auto &f : fields_) { f.width(); }
  }
  Reader(const Reader &) = delete;
  Reader &operator=(const Reader &) = delete;
  void cancel() noexcept { cancelled_.store(true); }
  // Ownership of the reader moves into the stream. This ABI is in-process only.
  static void export_stream(std::unique_ptr<Reader> reader, ArrowArrayStream &out) {
    if (!reader) throw std::invalid_argument("Null Arrow reader");
    out = {get_schema, get_next, last_error, release_stream, reader.release()};
  }
private:
  struct SchemaOwner {
    std::vector<ArrowSchema> children;
    std::vector<ArrowSchema *> pointers;
    ~SchemaOwner() { for (auto &c : children) if (c.release) c.release(&c); }
  };
  struct BatchStorage {
    Batch batch;
    std::shared_ptr<std::atomic<bool>> outstanding;
    ~BatchStorage() { if (outstanding) outstanding->store(false); }
  };
  struct ArrayChildOwner {
    std::shared_ptr<BatchStorage> storage;
    const void *buffers[3]{};
  };
  struct BatchOwner {
    std::shared_ptr<BatchStorage> storage = std::make_shared<BatchStorage>();
    std::vector<ArrowArray> children;
    std::vector<ArrowArray *> pointers;
    const void *root_buffer = nullptr;
    ~BatchOwner() { for (auto &c : children) if (c.release) c.release(&c); }
  };
  static void release_schema_child(ArrowSchema *s) noexcept {
    if (s && s->release) { s->release = nullptr; delete static_cast<Field *>(s->private_data); }
  }
  static void release_array_child(ArrowArray *a) noexcept {
    if (a && a->release) { a->release = nullptr; delete static_cast<ArrayChildOwner *>(a->private_data); }
  }
  static void release_schema(ArrowSchema *s) noexcept {
    if (s && s->release) { s->release = nullptr; delete static_cast<SchemaOwner *>(s->private_data); }
  }
  static void release_array(ArrowArray *a) noexcept {
    if (a && a->release) { a->release = nullptr; delete static_cast<BatchOwner *>(a->private_data); }
  }
  static uint32_t offset(const std::string &s, size_t i) {
    uint32_t n = 0;
    for (unsigned k = 0; k < 4; ++k) n |= uint32_t(static_cast<unsigned char>(s[i * 4 + k])) << (8 * k);
    return n;
  }
  void validate(const Batch &b) const {
    if (b.rows > limits_.rows) throw std::length_error("Arrow batch row budget exceeded");
    if (b.columns.size() != fields_.size()) throw std::invalid_argument("Arrow input schema width changed");
    size_t payload = 0, retained = 0;
    auto charge = [](size_t &used, size_t n, size_t limit) {
      if (n > limit - used) throw std::length_error("Arrow batch byte budget exceeded");
      used += n;
    };
    for (size_t i = 0; i < fields_.size(); ++i) {
      const auto &c = b.columns[i];
      for (const auto *s : {&c.validity, &c.offsets, &c.values}) {
        charge(payload, s->size(), limits_.payload_bytes);
        charge(retained, s->capacity(), limits_.retained_bytes);
      }
      if (c.validity.size() != (b.rows + 7) / 8) throw std::invalid_argument("Invalid Arrow validity size");
      if (!fields_[i].nullable) {
        for (size_t r = 0; r < b.rows; ++r)
          if (!(static_cast<unsigned char>(c.validity[r / 8]) & (1u << (r % 8))))
            throw std::invalid_argument("Null in non-nullable Arrow field");
      }
      const auto width = fields_[i].width();
      if (width) {
        if (!c.offsets.empty() || c.values.size() != b.rows * width)
          throw std::invalid_argument("Invalid Arrow fixed-width buffer");
      } else {
        if (c.offsets.size() != (b.rows + 1) * 4 || offset(c.offsets, 0) != 0
            || c.values.size() > INT32_MAX)
          throw std::invalid_argument("Invalid Arrow UTF8 offsets");
        uint32_t prior = 0;
        for (size_t r = 1; r <= b.rows; ++r) {
          const auto n = offset(c.offsets, r);
          if (n < prior || n > c.values.size()) throw std::invalid_argument("Invalid Arrow UTF8 extent");
          prior = n;
        }
        if (prior != c.values.size()) throw std::invalid_argument("Trailing Arrow UTF8 bytes");
      }
    }
  }
  int failure(int code, const char *message) noexcept {
    failure_ = code;
    // Do not allocate on the exception path (including bad_alloc).
    size_t i = 0;
    for (; message && message[i] && i + 1 < sizeof(error_); ++i) error_[i] = message[i];
    error_[i] = 0;
    return code;
  }
  static Reader &self(ArrowArrayStream *s) { return *static_cast<Reader *>(s->private_data); }
  static int get_schema(ArrowArrayStream *s, ArrowSchema *out) noexcept {
    *out = {};
    auto &r = self(s);
    try {
      auto owner = std::make_unique<SchemaOwner>();
      owner->children.resize(r.fields_.size());
      owner->pointers.resize(r.fields_.size());
      for (size_t i = 0; i < r.fields_.size(); ++i) {
        auto field = std::make_unique<Field>(r.fields_[i]);
        auto &f = *field; auto &c = owner->children[i];
        c = {f.format.c_str(), f.name.c_str(), nullptr, f.nullable ? 2 : 0, 0, nullptr,
             nullptr, release_schema_child, field.get()};
        field.release();
        owner->pointers[i] = &c;
      }
      *out = {"+s", "", nullptr, 0, static_cast<int64_t>(r.fields_.size()),
              owner->pointers.data(), nullptr, release_schema, owner.get()};
      owner.release(); return 0;
    } catch (const std::bad_alloc &) { return r.failure(ENOMEM, "Arrow schema allocation failed"); }
      catch (...) { return r.failure(EIO, "Arrow schema export failed"); }
  }
  static int get_next(ArrowArrayStream *s, ArrowArray *out) noexcept {
    *out = {};
    auto &r = self(s);
    if (r.failure_) return r.failure_;
    if (r.cancelled_.load()) return r.failure(ECANCELED, "Arrow input cancelled");
    if (r.outstanding_->load()) return EAGAIN;
    if (r.eof_) return 0;
    try {
      auto owner = std::make_unique<BatchOwner>();
      const bool available = r.next_(owner->storage->batch);
      if (r.cancelled_.load()) return r.failure(ECANCELED, "Arrow input cancelled");
      if (!available) { r.eof_ = true; return 0; }
      r.validate(owner->storage->batch);
      const auto n = r.fields_.size();
      owner->children.resize(n); owner->pointers.resize(n);
      for (size_t i = 0; i < n; ++i) {
        auto child = std::make_unique<ArrayChildOwner>();
        child->storage = owner->storage;
        auto &b = owner->storage->batch.columns[i];
        child->buffers[0] = b.validity.data();
        size_t count = 1;
        if (!r.fields_[i].width()) child->buffers[count++] = b.offsets.data();
        child->buffers[count++] = b.values.data();
        auto &c = owner->children[i];
        c = {static_cast<int64_t>(owner->storage->batch.rows), -1, 0, static_cast<int64_t>(count),
             0, child->buffers, nullptr, nullptr, release_array_child, child.get()};
        child.release();
        owner->pointers[i] = &c;
      }
      owner->storage->outstanding = r.outstanding_; r.outstanding_->store(true);
      *out = {static_cast<int64_t>(owner->storage->batch.rows), 0, 0, 1, static_cast<int64_t>(n),
              &owner->root_buffer, owner->pointers.data(), nullptr, release_array, owner.get()};
      owner.release(); return 0;
    } catch (const std::bad_alloc &) { return r.failure(ENOMEM, "Arrow batch allocation failed"); }
      catch (const std::length_error &e) { return r.failure(ENOMEM, e.what()); }
      catch (const std::invalid_argument &e) { return r.failure(EINVAL, e.what()); }
      catch (const std::exception &e) { return r.failure(EIO, e.what()); }
      catch (...) { return r.failure(EIO, "Arrow source failed"); }
  }
  static const char *last_error(ArrowArrayStream *s) noexcept {
    auto &r = self(s);
    return !r.failure_ && r.outstanding_->load() ? "Release the outstanding Arrow batch before reading again" : r.error_;
  }
  static void release_stream(ArrowArrayStream *s) noexcept {
    if (s && s->release) { s->release = nullptr; delete static_cast<Reader *>(s->private_data); }
  }
  std::vector<Field> fields_;
  Limits limits_;
  Next next_;
  std::shared_ptr<std::atomic<bool>> outstanding_ = std::make_shared<std::atomic<bool>>(false);
  std::atomic<bool> cancelled_{false};
  bool eof_ = false;
  int failure_ = 0;
  char error_[512]{};
};
} } } // namespace oceanbase::sql::arrow
