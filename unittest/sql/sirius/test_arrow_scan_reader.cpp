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
#include "arrow_scan_reader.h"
#include "sirius_binary_column.h"
#include <gtest/gtest.h>
#include <thread>
using namespace oceanbase::sql;
namespace {
struct Stream {
  ArrowArrayStream value{};
  ~Stream() { if (value.release) value.release(&value); }
};
arrow::Batch integer_batch(size_t rows = 3) {
  arrow::Batch batch; batch.rows = rows; batch.columns.resize(1);
  auto &c = batch.columns[0]; c.validity.assign((rows + 7) / 8, '\xff');
  for (size_t i = 0; i < rows; ++i) append_little_endian(c.values, i + 41, 8);
  return batch;
}
void open(Stream &s, arrow::Reader::Next next, arrow::Limits limits = {}) {
  arrow::Reader::export_stream(std::make_unique<arrow::Reader>(
      std::vector<arrow::Field>{{"key", "l", false}},
      limits, std::move(next)), s.value);
}
TEST(ArrowScanReader, OwnershipBackpressureAndEof) {
  Stream s; int reads = 0;
  open(s, [&](arrow::Batch &b) { if (reads++ == 2) return false; b = integer_batch(); return true; });
  ArrowArray first{}, second{};
  ASSERT_EQ(0, s.value.get_next(&s.value, &first));
  EXPECT_EQ(EAGAIN, s.value.get_next(&s.value, &second)); EXPECT_EQ(1, reads);
  std::thread release([&] { first.release(&first); }); release.join();
  ASSERT_EQ(0, s.value.get_next(&s.value, &second));
  second.release(&second);
  EXPECT_EQ(0, s.value.get_next(&s.value, &second)); EXPECT_EQ(nullptr, second.release);
  EXPECT_EQ(0, s.value.get_next(&s.value, &second)); EXPECT_EQ(3, reads);
}
TEST(ArrowScanReader, MovedChildOwnsBuffersAndCredit) {
  Stream s; open(s, [](arrow::Batch &b) { b = integer_batch(); return true; });
  ArrowArray root{}, next{};
  ASSERT_EQ(0, s.value.get_next(&s.value, &root));
  ArrowArray child = *root.children[0]; root.children[0]->release = nullptr;
  root.release(&root);
  EXPECT_EQ(EAGAIN, s.value.get_next(&s.value, &next));
  s.value.release(&s.value);
  int64_t n = 0; std::memcpy(&n, child.buffers[1], 8); EXPECT_EQ(41, n);
  std::thread release([&] { child.release(&child); }); release.join();
}
TEST(ArrowScanReader, SchemaOutlivesReaderAndParent) {
  Stream s; open(s, [](arrow::Batch &) { return false; });
  ArrowSchema root{}; ASSERT_EQ(0, s.value.get_schema(&s.value, &root));
  ArrowSchema child = *root.children[0]; root.children[0]->release = nullptr;
  root.release(&root); s.value.release(&s.value);
  EXPECT_STREQ("l", child.format); EXPECT_STREQ("key", child.name); EXPECT_EQ(0, child.flags);
  child.release(&child);
}
TEST(ArrowScanReader, ZeroRowBatchIsNotEof) {
  Stream s; int reads = 0;
  open(s, [&](arrow::Batch &b) { if (reads++) return false; b = integer_batch(0); return true; });
  ArrowArray a{}; ASSERT_EQ(0, s.value.get_next(&s.value, &a));
  ASSERT_NE(nullptr, a.release); EXPECT_EQ(0, a.length); a.release(&a);
  ASSERT_EQ(0, s.value.get_next(&s.value, &a)); EXPECT_EQ(nullptr, a.release);
}
TEST(ArrowScanReader, CancellationNeverReadsAgain) {
  Stream s; int reads = 0;
  auto reader = std::make_unique<arrow::Reader>(std::vector<arrow::Field>{{"x", "l"}},
      arrow::Limits{}, [&](arrow::Batch &b) { ++reads; b = integer_batch(); return true; });
  auto *control = reader.get(); arrow::Reader::export_stream(std::move(reader), s.value);
  std::thread cancel([&] { control->cancel(); }); cancel.join();
  ArrowArray a{};
  EXPECT_EQ(ECANCELED, s.value.get_next(&s.value, &a)); EXPECT_EQ(nullptr, a.release);
  EXPECT_EQ(ECANCELED, s.value.get_next(&s.value, &a)); EXPECT_EQ(0, reads);
}
TEST(ArrowScanReader, SourceFailureIsSticky) {
  Stream s; int reads = 0;
  open(s, [&](arrow::Batch &) -> bool { ++reads; throw std::runtime_error("snapshot expired"); });
  ArrowArray a{};
  EXPECT_EQ(EIO, s.value.get_next(&s.value, &a));
  EXPECT_STREQ("snapshot expired", s.value.get_last_error(&s.value));
  EXPECT_EQ(EIO, s.value.get_next(&s.value, &a)); EXPECT_EQ(1, reads);
}
TEST(ArrowScanReader, LimitsRejectBeforePublication) {
  for (int kind = 0; kind < 3; ++kind) {
    Stream s; arrow::Limits limits;
    if (kind == 0) limits.rows = 2;
    if (kind == 1) limits.payload_bytes = 24;
    if (kind == 2) limits.retained_bytes = 32;
    open(s, [=](arrow::Batch &b) {
      b = integer_batch(); if (kind == 2) b.columns[0].values.reserve(1024); return true;
    }, limits);
    ArrowArray a{}; EXPECT_EQ(ENOMEM, s.value.get_next(&s.value, &a)); EXPECT_EQ(nullptr, a.release);
  }
}
TEST(ArrowScanReader, MalformedBuffersAndNullabilityFail) {
  for (int kind = 0; kind < 3; ++kind) {
    Stream s;
    open(s, [=](arrow::Batch &b) {
      b = integer_batch();
      if (kind == 0) b.columns[0].values.pop_back();
      if (kind == 1) b.columns[0].validity.clear();
      if (kind == 2) b.columns[0].validity[0] = 0;
      return true;
    });
    ArrowArray a{}; EXPECT_EQ(EINVAL, s.value.get_next(&s.value, &a)); EXPECT_EQ(nullptr, a.release);
  }
}
TEST(ArrowScanReader, Utf8AndDecimalHaveStandardLayouts) {
  Stream s;
  arrow::Reader::export_stream(std::make_unique<arrow::Reader>(
      std::vector<arrow::Field>{{"text", "u"}, {"money", "d:20,2"}},
      arrow::Limits{}, [](arrow::Batch &b) {
        b.rows = 2; b.columns.resize(2);
        b.columns[0].validity = "\1"; b.columns[0].values = "hello";
        for (auto n : {0, 5, 5}) append_little_endian(b.columns[0].offsets, n, 4);
        b.columns[1].validity = "\3";
        append_decimal128(b.columns[1].values, "-1.23", 5, 20, 2);
        append_decimal128(b.columns[1].values, "999.00", 6, 20, 2);
        return true;
      }), s.value);
  ArrowSchema schema{}; ASSERT_EQ(0, s.value.get_schema(&s.value, &schema));
  EXPECT_STREQ("d:20,2", schema.children[1]->format); schema.release(&schema);
  ArrowArray a{}; ASSERT_EQ(0, s.value.get_next(&s.value, &a));
  EXPECT_EQ(3, a.children[0]->n_buffers); EXPECT_EQ(2, a.children[1]->n_buffers);
  EXPECT_EQ(2, a.length); a.release(&a);
}
TEST(ArrowScanReader, RejectsMalformedStringOffsetsAndUnsupportedSchema) {
  EXPECT_THROW((arrow::Reader({{"x", "d:39,2"}}, {}, [](arrow::Batch &) { return false; })),
               std::invalid_argument);
  Stream s;
  arrow::Reader::export_stream(std::make_unique<arrow::Reader>(
      std::vector<arrow::Field>{{"s", "u"}}, arrow::Limits{},
      [](arrow::Batch &b) {
        b.rows = 2; b.columns.resize(1); b.columns[0].validity = "\3";
        for (auto n : {0, 3, 1}) append_little_endian(b.columns[0].offsets, n, 4);
        b.columns[0].values = "abc"; return true;
      }), s.value);
  ArrowArray a{}; EXPECT_EQ(EINVAL, s.value.get_next(&s.value, &a));
}
} // namespace
