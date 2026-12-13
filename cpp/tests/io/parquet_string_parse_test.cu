/*
 * SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "compression_common.hpp"
#include "parquet_common.hpp"

#include <cudf_test/base_fixture.hpp>
#include <cudf_test/column_utilities.hpp>
#include <cudf_test/column_wrapper.hpp>
#include <cudf_test/iterator_utilities.hpp>
#include <cudf_test/table_utilities.hpp>

#include <cudf/column/column.hpp>
#include <cudf/column/column_view.hpp>
#include <cudf/copying.hpp>
#include <cudf/detail/utilities/vector_factories.hpp>
#include <cudf/io/datasource.hpp>
#include <cudf/io/parquet.hpp>
#include <cudf/io/parquet_schema.hpp>
#include <cudf/table/table.hpp>
#include <cudf/table/table_view.hpp>
#include <cudf/utilities/default_stream.hpp>
#include <cudf/utilities/error.hpp>
#include <cudf/utilities/span.hpp>

#include <rmm/device_uvector.hpp>

#include <cooperative_groups.h>
#include <cuda/stream>

#include <src/io/parquet/page_string_parse.cuh>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <utility>
#include <vector>

// Tests of the warp-parallel PLAIN string parser (src/io/parquet/page_string_parse.cuh) behind
// build_string_dictionary_index_kernel and preprocess_string_offsets_kernel. The kernel tests run
// the parser in both modes (speculative parallel and sequential window parse) on well-formed,
// malformed and edge-case pages and compare every output with a host transcription of the
// sequential loops the parser replaced. The round-trip tests drive it through the Parquet writer
// and reader with PLAIN and dictionary-encoded string pages.

struct ParquetStringParseTest : public cudf::test::BaseFixture {};

namespace {

namespace cg = cooperative_groups;
namespace sp = cudf::io::parquet::detail::string_parse;

// string_index_pair-like output of the dictionary index
struct index_pair {
  char const* first;
  int second;
};

__global__ void dict_index_kernel(
  uint8_t const* dict, int dict_size, int num_entries, index_pair* dict_index, bool parallel)
{
  __shared__ __align__(16) uint8_t window_g[2][sp::window_bytes + sp::window_pad];
  __shared__ int starts[sp::warp_lanes];
  auto const warp = cg::tiled_partition<sp::warp_lanes>(cg::this_thread_block());
  sp::build_dict_index_windows(
    warp, dict, dict_size, num_entries, dict_index, parallel, window_g, starts);
}

__global__ void flba_dict_index_kernel(
  uint8_t const* dict, int dict_size, int num_entries, int type_length, index_pair* dict_index)
{
  auto const warp = cg::tiled_partition<sp::warp_lanes>(cg::this_thread_block());
  sp::build_flba_dict_index(warp, dict, dict_size, num_entries, type_length, dict_index);
}

__global__ void string_offsets_kernel(uint8_t const* data,
                                      int data_size,
                                      int num_values,
                                      uint32_t* str_offsets,
                                      bool parallel,
                                      int* error)
{
  __shared__ __align__(16) uint8_t window_g[2][sp::window_bytes + sp::window_pad];
  __shared__ int starts[sp::warp_lanes];
  auto const warp = cg::tiled_partition<sp::warp_lanes>(cg::this_thread_block());
  int const err   = sp::read_string_offsets_windows(
    warp, data, data_size, num_values, str_offsets, parallel, window_g, starts);
  if (warp.thread_rank() == 0) { *error = err; }
}

// Report the predicate per lane so a tail or a single late mismatch cannot
// silently select two paths in one warp. Exercise both production parsers.
__global__ void check_stride_kernel(uint8_t const* data,
                                    int bytes,
                                    int count,
                                    index_pair* index,
                                    uint32_t* offsets,
                                    int* diagnostics)
{
  __shared__ __align__(16) uint8_t window_g[2][sp::window_bytes + sp::window_pad];
  __shared__ int starts[sp::warp_lanes];
  auto const warp = cg::tiled_partition<sp::warp_lanes>(cg::this_thread_block());
  diagnostics[warp.thread_rank()] = sp::uniform_entry_stride(warp, data, bytes, count);
  sp::build_dict_index_windows(warp, data, bytes, count, index, true, window_g, starts, true);
  warp.sync();  // reuse the shared windows for the other parser
  int const error = sp::read_string_offsets_windows(
    warp, data, bytes, count, offsets, true, window_g, starts, true);
  if (warp.thread_rank() == 0) { diagnostics[sp::warp_lanes] = error; }
}

// (data position, length) of every entry: the sequential loop of the former single-thread
// build_string_dictionary_index_kernel for BYTE_ARRAY dictionaries.
std::vector<std::pair<int, int>> reference_dict_index(std::vector<uint8_t> const& dict,
                                                      int num_entries)
{
  int const dict_size = static_cast<int>(dict.size());
  std::vector<std::pair<int, int>> out(num_entries);
  int pos = 0, cur = 0;
  for (int i = 0; i < num_entries; i++) {
    int len = 0;
    if (cur + 4 <= dict_size) {
      uint32_t const bits = static_cast<uint32_t>(dict[cur]) |
                            (static_cast<uint32_t>(dict[cur + 1]) << 8) |
                            (static_cast<uint32_t>(dict[cur + 2]) << 16) |
                            (static_cast<uint32_t>(dict[cur + 3]) << 24);
      len = static_cast<int32_t>(bits);
      if (len >= 0 && static_cast<int64_t>(cur) + 4 + len <= dict_size) {
        pos = cur + 4;
        cur = pos + len;
      } else {
        cur = dict_size;
      }
    }
    out[i] = {pos, len};
  }
  return out;
}

// The same loop for FIXED_LEN_BYTE_ARRAY dictionaries.
std::vector<std::pair<int, int>> reference_flba_dict_index(int dict_size,
                                                           int num_entries,
                                                           int type_length)
{
  std::vector<std::pair<int, int>> out(num_entries);
  int pos = 0, cur = 0;
  for (int i = 0; i < num_entries; i++) {
    int len = 0;
    if (cur + type_length <= dict_size) {
      len = type_length;
      pos = cur;
      cur += len;
    } else {
      cur = dict_size;
    }
    out[i] = {pos, len};
  }
  return out;
}

// The sequential loop of read_string_offsets_sequential (page_string_decode.cu); returns the
// STRING_DATA_OVERRUN flag.
int reference_string_offsets(std::vector<uint8_t> const& data,
                             int num_values,
                             std::vector<uint32_t>& str_offsets)
{
  auto const data_size = static_cast<uint32_t>(data.size());
  str_offsets.assign(num_values + 1, 0);
  int num_written        = num_values;
  uint32_t length_offset = 0;
  int error              = 0;
  for (int pos = 0; pos < num_values; pos++) {
    uint32_t const string_offset = length_offset + sizeof(int32_t);
    if (string_offset > data_size) {
      num_written = pos;
      break;
    }
    int32_t len;
    std::memcpy(&len, data.data() + length_offset, sizeof(int32_t));
    if (len < 0 || static_cast<int64_t>(string_offset) + len > static_cast<int64_t>(data_size)) {
      num_written = pos;
      error       = 1;
      break;
    }
    str_offsets[pos] = string_offset;
    length_offset    = string_offset + len;
  }
  uint32_t const last = length_offset + sizeof(int32_t);
  for (int pos = num_written; pos < num_values + 1; pos++) {
    str_offsets[pos] = last;
  }
  return error;
}

struct page_case {
  std::string name;
  std::vector<uint8_t> bytes;  // the page data
  int num_values;              // dictionary entries to index / values to process
};

void append_length(std::vector<uint8_t>& page, int32_t len)
{
  for (int b = 0; b < 4; ++b) {
    page.push_back(static_cast<uint8_t>((static_cast<uint32_t>(len) >> (8 * b)) & 0xffu));
  }
}

// num entries of len bytes each, filled with text (no zero bytes) or with random bytes
void append_entries(std::vector<uint8_t>& page, int num, int len, std::mt19937& engine, bool binary)
{
  std::uniform_int_distribution<int> text{'a', 'z'};
  std::uniform_int_distribution<int> any{0, 255};
  for (int i = 0; i < num; ++i) {
    append_length(page, len);
    for (int b = 0; b < len; ++b) {
      page.push_back(static_cast<uint8_t>(binary ? any(engine) : text(engine)));
    }
  }
}

void overwrite_length(std::vector<uint8_t>& page, size_t offset, int32_t len)
{
  for (size_t b = 0; b < 4; ++b) {
    page[offset + b] = static_cast<uint8_t>((static_cast<uint32_t>(len) >> (8 * b)) & 0xffu);
  }
}

std::vector<page_case> make_page_cases()
{
  std::mt19937 engine{20261105};
  std::vector<page_case> cases;
  auto add = [&](std::string name, std::vector<uint8_t> bytes, int num_values) {
    cases.push_back({std::move(name), std::move(bytes), num_values});
  };

  // ~1 MiB of 32-character entries (64 windows): the shape of a dictionary or PLAIN page of
  // UUID-like strings
  constexpr int num_hex32 = 29127;
  std::vector<uint8_t> hex32;
  append_entries(hex32, num_hex32, 32, engine, false);
  add("hex32", hex32, num_hex32);
  {
    std::vector<uint8_t> page;
    append_entries(page, 87381, 8, engine, false);
    add("short8", std::move(page), 87381);
  }
  {
    std::vector<uint8_t> page;
    append_entries(page, 209715, 1, engine, false);
    add("one_byte", std::move(page), 209715);
  }
  {
    // random lengths 0..64, zero-length entries included
    std::vector<uint8_t> page;
    std::uniform_int_distribution<int> len{0, 64};
    int num = 0;
    while (page.size() < size_t{1} << 20) {
      append_entries(page, 1, len(engine), engine, false);
      ++num;
    }
    add("random_0_64", std::move(page), num);
  }
  {
    // random bytes: zero bytes inside the entries defeat the candidate scan
    std::vector<uint8_t> page;
    append_entries(page, num_hex32, 32, engine, true);
    add("binary32", std::move(page), num_hex32);
  }
  {
    // a 70,000-byte entry (length >= 64 KiB: no candidate prefix) between short entries
    std::vector<uint8_t> page;
    append_entries(page, 5000, 8, engine, false);
    append_entries(page, 1, 70000, engine, false);
    append_entries(page, 5000, 8, engine, false);
    add("huge_entry", std::move(page), 10001);
  }
  {
    // average length above max_avg_len_for_parallel
    std::vector<uint8_t> page;
    append_entries(page, 3449, 300, engine, false);
    add("long300", std::move(page), 3449);
  }
  {
    std::vector<uint8_t> page;
    append_entries(page, 50000, 0, engine, false);
    add("zero_lengths", std::move(page), 50000);
  }
  {
    // exactly one window: 516 entries of 4 + 28 bytes
    std::vector<uint8_t> page;
    append_entries(page, 516, 28, engine, false);
    add("single_window", std::move(page), 516);
  }
  // a first entry sized so that the second length prefix straddles the end of the first window
  // (16510), starts exactly at it (16512) or ends exactly at it (16508)
  for (int first_len : {16506, 16508, 16504}) {
    std::vector<uint8_t> page;
    append_entries(page, 1, first_len, engine, false);
    append_entries(page, 2000, 32, engine, false);
    add("window_boundary_" + std::to_string(first_len), std::move(page), 2001);
  }
  {
    // the last entry claims more bytes than the page holds
    auto page = hex32;
    page.resize(page.size() - 10);
    add("truncated", std::move(page), num_hex32);
  }
  {
    auto page = hex32;
    overwrite_length(page, size_t{1000} * 36, -16);
    add("negative_length", std::move(page), num_hex32);
  }
  {
    // an entry in the middle claims more bytes than the page holds
    auto page = hex32;
    overwrite_length(page, size_t{1000} * 36, 2'000'000);
    add("overrun_length", std::move(page), num_hex32);
  }
  {
    // a valid 1,000,000-byte entry that swallows the following entries; the bytes after it are
    // text, read as a length past the page
    auto page = hex32;
    overwrite_length(page, size_t{1000} * 36, 1'000'000);
    add("huge_valid_then_garbage", std::move(page), num_hex32);
  }
  {
    // a corrupt length near INT_MAX: cur + 4 + len overflowed int32 in the former loop
    auto page = hex32;
    overwrite_length(page, size_t{1000} * 36, 0x7ffffff0);
    add("near_int_max_length", std::move(page), num_hex32);
  }
  add("tiny", std::vector<uint8_t>{1, 0, 0}, 5);
  add("empty", std::vector<uint8_t>{}, 7);
  add("fewer_values", hex32, 1000);
  add("more_values", hex32, num_hex32 + 100);
  return cases;
}

// Uploads the page at `misalign` bytes into a poisoned device buffer
rmm::device_uvector<uint8_t> upload_page(std::vector<uint8_t> const& bytes,
                                         int misalign,
                                         cuda::stream_ref stream)
{
  rmm::device_uvector<uint8_t> page(bytes.size() + 64, stream);
  CUDF_CUDA_TRY(cudaMemsetAsync(page.data(), 0xee, page.size(), stream.get()));
  if (!bytes.empty()) {
    CUDF_CUDA_TRY(cudaMemcpyAsync(
      page.data() + misalign, bytes.data(), bytes.size(), cudaMemcpyHostToDevice, stream.get()));
  }
  return page;
}

// Index of the first entry whose (position relative to `base`, length) differs from the
// reference, or -1
int first_dict_mismatch(std::vector<index_pair> const& got,
                        uint8_t const* base,
                        std::vector<std::pair<int, int>> const& ref)
{
  for (size_t i = 0; i < ref.size(); ++i) {
    auto const offset = static_cast<int64_t>(reinterpret_cast<uintptr_t>(got[i].first)) -
                        static_cast<int64_t>(reinterpret_cast<uintptr_t>(base));
    if (offset != ref[i].first || got[i].second != ref[i].second) { return static_cast<int>(i); }
  }
  return -1;
}

// Index of the first differing offset, -2 on a size mismatch, or -1
int first_offset_mismatch(std::vector<uint32_t> const& got, std::vector<uint32_t> const& ref)
{
  if (got.size() != ref.size()) { return -2; }
  auto const it = std::mismatch(got.begin(), got.end(), ref.begin());
  return it.first == got.end() ? -1 : static_cast<int>(it.first - got.begin());
}

std::vector<std::string> random_strings(std::mt19937& engine, int num, int len, bool binary)
{
  std::uniform_int_distribution<int> text{'a', 'z'};
  std::uniform_int_distribution<int> any{0, 255};
  std::vector<std::string> values(num);
  for (auto& value : values) {
    value.resize(len);
    for (auto& c : value) {
      c = static_cast<char>(binary ? any(engine) : text(engine));
    }
  }
  return values;
}

// `repeats` copies of each distinct value, interleaved
std::vector<std::string> repeat_values(std::vector<std::string> const& distinct, int repeats)
{
  std::vector<std::string> values;
  values.reserve(distinct.size() * repeats);
  for (int r = 0; r < repeats; ++r) {
    values.insert(values.end(), distinct.begin(), distinct.end());
  }
  return values;
}

std::unique_ptr<cudf::column> make_strings(std::vector<std::string> const& values,
                                           std::vector<cudf::size_type> const& null_rows)
{
  if (null_rows.empty()) {
    return cudf::test::strings_column_wrapper(values.begin(), values.end()).release();
  }
  auto const valid = cudf::test::iterators::nulls_at(null_rows);
  return cudf::purge_nonempty_nulls(
    cudf::test::strings_column_wrapper(values.begin(), values.end(), valid));
}

std::vector<cudf::size_type> every_nth_row(cudf::size_type num_rows, cudf::size_type n)
{
  std::vector<cudf::size_type> rows;
  for (cudf::size_type i = 0; i < num_rows; i += n) {
    rows.push_back(i);
  }
  return rows;
}

// Writes `col` as one column with the given dictionary policy, checks the encoding the file uses
// and reads it back in full and with row bounds.
void expect_round_trip(std::string const& filename,
                       cudf::column_view const& col,
                       cudf::io::dictionary_policy policy,
                       bool expect_dictionary)
{
  auto const filepath = temp_env->get_temp_filepath(filename);
  cudf::table_view const expected{{col}};
  auto const out_opts =
    cudf::io::parquet_writer_options::builder(cudf::io::sink_info{filepath}, expected)
      .compression(cudf::io::compression_type::NONE)
      .dictionary_policy(policy)
      .max_page_size_bytes(1024 * 1024)
      .max_page_size_rows(200'000)
      .row_group_size_rows(1'000'000)
      .build();
  cudf::io::write_parquet(out_opts);

  // PLAIN pages exercise the string offsets pre-pass, dictionary pages the dictionary index
  auto const source = cudf::io::datasource::create(filepath);
  cudf::io::parquet::FileMetaData fmd;
  read_footer(source, &fmd);
  auto const& encodings      = fmd.row_groups[0].columns[0].meta_data.encodings;
  bool const used_dictionary = std::any_of(encodings.begin(), encodings.end(), [](auto enc) {
    return enc == cudf::io::parquet::Encoding::PLAIN_DICTIONARY or
           enc == cudf::io::parquet::Encoding::RLE_DICTIONARY;
  });
  EXPECT_EQ(used_dictionary, expect_dictionary) << filename;

  auto const result = cudf::io::read_parquet(
    cudf::io::parquet_reader_options::builder(cudf::io::source_info{filepath}).build());
  CUDF_TEST_EXPECT_TABLES_EQUAL(expected, result.tbl->view());

  // a bounded read processes only the values up to the last requested row of each page
  if (col.size() > 100) {
    cudf::size_type const skip  = col.size() / 3;
    cudf::size_type const count = col.size() / 2;
    auto const bounded_opts =
      cudf::io::parquet_reader_options::builder(cudf::io::source_info{filepath})
        .skip_rows(skip)
        .num_rows(count)
        .build();
    auto const bounded = cudf::io::read_parquet(bounded_opts);
    std::vector<cudf::size_type> const indices{skip, skip + count};
    auto const sliced = cudf::slice(col, indices);
    CUDF_TEST_EXPECT_COLUMNS_EQUAL(sliced.front(), bounded.tbl->view().column(0));
  }
}

}  // namespace

TEST_F(ParquetStringParseTest, DictionaryIndexMatchesSequential)
{
  auto const stream = cudf::get_default_stream();
  for (auto const& c : make_page_cases()) {
    auto const ref = reference_dict_index(c.bytes, c.num_values);
    for (int misalign : {0, 1, 7}) {
      auto const page     = upload_page(c.bytes, misalign, stream);
      uint8_t const* dict = page.data() + misalign;
      for (bool parallel : {true, false}) {
        rmm::device_uvector<index_pair> dict_index(c.num_values, stream);
        CUDF_CUDA_TRY(cudaMemsetAsync(
          dict_index.data(), 0xff, dict_index.size() * sizeof(index_pair), stream.get()));
        dict_index_kernel<<<1, sp::warp_lanes, 0, stream.get()>>>(
          dict, static_cast<int>(c.bytes.size()), c.num_values, dict_index.data(), parallel);
        CUDF_CUDA_TRY(cudaGetLastError());
        auto const got = cudf::detail::make_std_vector(dict_index, stream);
        EXPECT_EQ(first_dict_mismatch(got, dict, ref), -1)
          << c.name << " misalign " << misalign << (parallel ? " parallel" : " sequential");
      }
    }
  }
}

TEST_F(ParquetStringParseTest, FixedLengthDictionaryIndexMatchesSequential)
{
  auto const stream = cudf::get_default_stream();
  struct flba_case {
    int dict_size;
    int num_entries;
    int type_length;
  };
  for (auto const& c : std::vector<flba_case>{{16 * 1000, 1000, 16},
                                              {16 * 1000 + 7, 1000, 16},
                                              {16 * 1000, 1100, 16},
                                              {4 * 37, 10, 4},
                                              {0, 5, 16},
                                              {100, 7, 0},
                                              {3, 4, 16}}) {
    std::vector<uint8_t> const bytes(static_cast<size_t>(c.dict_size), uint8_t{0x5a});
    auto const ref  = reference_flba_dict_index(c.dict_size, c.num_entries, c.type_length);
    auto const page = upload_page(bytes, 0, stream);
    rmm::device_uvector<index_pair> dict_index(c.num_entries, stream);
    flba_dict_index_kernel<<<1, sp::warp_lanes, 0, stream.get()>>>(
      page.data(), c.dict_size, c.num_entries, c.type_length, dict_index.data());
    CUDF_CUDA_TRY(cudaGetLastError());
    auto const got = cudf::detail::make_std_vector(dict_index, stream);
    EXPECT_EQ(first_dict_mismatch(got, page.data(), ref), -1)
      << "dict_size " << c.dict_size << " entries " << c.num_entries << " type_length "
      << c.type_length;
  }
}

TEST_F(ParquetStringParseTest, StringOffsetsMatchSequential)
{
  auto const stream = cudf::get_default_stream();
  for (auto const& c : make_page_cases()) {
    std::vector<uint32_t> ref;
    int const ref_error = reference_string_offsets(c.bytes, c.num_values, ref);
    for (int misalign : {0, 1, 7}) {
      auto const page = upload_page(c.bytes, misalign, stream);
      for (bool parallel : {true, false}) {
        rmm::device_uvector<uint32_t> offsets(c.num_values + 1, stream);
        CUDF_CUDA_TRY(cudaMemsetAsync(
          offsets.data(), 0xff, offsets.size() * sizeof(uint32_t), stream.get()));
        rmm::device_uvector<int> error(1, stream);
        string_offsets_kernel<<<1, sp::warp_lanes, 0, stream.get()>>>(
          page.data() + misalign,
          static_cast<int>(c.bytes.size()),
          c.num_values,
          offsets.data(),
          parallel,
          error.data());
        CUDF_CUDA_TRY(cudaGetLastError());
        auto const got       = cudf::detail::make_std_vector(offsets, stream);
        auto const got_error = cudf::detail::make_std_vector(error, stream);
        auto const label     = c.name + " misalign " + std::to_string(misalign) +
                           (parallel ? " parallel" : " sequential");
        EXPECT_EQ(got_error.front(), ref_error) << label;
        EXPECT_EQ(first_offset_mismatch(got, ref), -1) << label;
      }
    }
  }
}

TEST_F(ParquetStringParseTest, PlainPagesRoundTrip)
{
  std::mt19937 engine{7};
  auto const never = cudf::io::dictionary_policy::NEVER;

  // ~1 MiB pages of 32-character strings, 64 windows per page
  auto const hex32 = make_strings(random_strings(engine, 29127, 32, false), {});
  expect_round_trip("PlainHex32.parquet", *hex32, never, false);

  // random lengths 0..64 with nulls
  {
    std::uniform_int_distribution<int> len{0, 64};
    std::vector<std::string> values(40000);
    for (auto& value : values) {
      value = random_strings(engine, 1, len(engine), false).front();
    }
    auto const col = make_strings(values, every_nth_row(40000, 7));
    expect_round_trip("PlainRandomLengthsNulls.parquet", *col, never, false);
  }

  // a 70,000-character string between short ones
  {
    auto values           = random_strings(engine, 5000, 8, false);
    auto const tail       = random_strings(engine, 5000, 8, false);
    values.push_back(std::string(70000, 'x'));
    values.insert(values.end(), tail.begin(), tail.end());
    auto const col = make_strings(values, {});
    expect_round_trip("PlainHugeString.parquet", *col, never, false);
  }

  // 300-character strings: the sequential window parse
  {
    auto const col = make_strings(random_strings(engine, 3449, 300, false), every_nth_row(3449, 5));
    expect_round_trip("PlainLongStrings.parquet", *col, never, false);
  }

  // random bytes with embedded zero bytes: windows fall back to the sequential parse
  {
    auto const col = make_strings(random_strings(engine, 29127, 32, true), {});
    expect_round_trip("PlainBinaryStrings.parquet", *col, never, false);
  }

  // pages shorter than one window
  {
    auto const col = make_strings(random_strings(engine, 200, 12, false), every_nth_row(200, 9));
    expect_round_trip("PlainSmallPage.parquet", *col, never, false);
  }

  // list<string>: the pre-pass covers the leaf values of the requested rows
  {
    auto const col = make_parquet_string_list_col(engine, 20000, 5, 32, true);
    expect_round_trip("PlainStringList.parquet", *col, never, false);
  }
}

TEST_F(ParquetStringParseTest, DictionaryPagesRoundTrip)
{
  std::mt19937 engine{11};
  auto const always = cudf::io::dictionary_policy::ALWAYS;

  // 20,000 distinct 32-character strings: a 720 KiB dictionary page (44 windows)
  {
    auto const values = repeat_values(random_strings(engine, 20000, 32, false), 3);
    expect_round_trip("DictHex32.parquet", *make_strings(values, {}), always, true);
    expect_round_trip("DictHex32Nulls.parquet",
                      *make_strings(values, every_nth_row(60000, 11)),
                      always,
                      true);
  }

  // random lengths 0..64, zero-length entries included
  {
    std::uniform_int_distribution<int> len{0, 64};
    std::vector<std::string> distinct(20000);
    for (size_t i = 0; i < distinct.size(); ++i) {
      distinct[i] = std::to_string(i) + random_strings(engine, 1, len(engine), false).front();
    }
    auto const values = repeat_values(distinct, 2);
    expect_round_trip("DictRandomLengths.parquet", *make_strings(values, {}), always, true);
  }

  // a 70,000-character entry between short ones
  {
    auto distinct = random_strings(engine, 5000, 8, false);
    distinct.push_back(std::string(70000, 'y'));
    auto const values = repeat_values(distinct, 2);
    expect_round_trip("DictHugeEntry.parquet", *make_strings(values, {}), always, true);
  }

  // 300-character entries: the sequential window parse
  {
    auto const values = repeat_values(random_strings(engine, 3000, 300, false), 3);
    expect_round_trip("DictLongEntries.parquet", *make_strings(values, {}), always, true);
  }

  // random bytes with embedded zero bytes
  {
    auto const values = repeat_values(random_strings(engine, 20000, 32, true), 2);
    expect_round_trip("DictBinaryEntries.parquet", *make_strings(values, {}), always, true);
  }

  // a dictionary shorter than one window
  {
    auto const values = repeat_values(random_strings(engine, 100, 12, false), 4);
    expect_round_trip("DictSmall.parquet", *make_strings(values, {}), always, true);
  }
}

TEST_F(ParquetStringParseTest, UniformStrideAndFallback)
{
  auto const stream = cudf::get_default_stream();
  std::mt19937 engine{932};
  auto const check = [&](std::vector<uint8_t> const& data, int count, int expected_stride) {
    SCOPED_TRACE(::testing::Message() << "bytes " << data.size() << " count " << count);
    auto const reference = reference_dict_index(data, count);
    std::vector<uint32_t> expected;
    int const error = reference_string_offsets(data, count, expected);
    for (int misalign : {0, 1, 3, 15}) {
      SCOPED_TRACE(misalign);
      auto const page = upload_page(data, misalign, stream);
      auto const base = page.data() + misalign;
      rmm::device_uvector<index_pair> index(count, stream);
      rmm::device_uvector<uint32_t> offsets(count + 1, stream);
      rmm::device_uvector<int> diagnostics(sp::warp_lanes + 1, stream);
      check_stride_kernel<<<1, sp::warp_lanes, 0, stream.get()>>>(
        base, static_cast<int>(data.size()), count, index.data(), offsets.data(), diagnostics.data());
      CUDF_CUDA_TRY(cudaGetLastError());
      auto const got = cudf::detail::make_std_vector(diagnostics, stream);
      for (int i = 0; i < sp::warp_lanes; ++i) {
        EXPECT_EQ(got[i], expected_stride) << "lane " << i;
      }
      EXPECT_EQ(got.back(), error);
      EXPECT_EQ(first_offset_mismatch(cudf::detail::make_std_vector(offsets, stream), expected), -1);
      EXPECT_EQ(first_dict_mismatch(cudf::detail::make_std_vector(index, stream), base, reference),
                -1);
    }
  };

  check({}, 0, 0);
  check({}, 7, 0);
  for (int count : {1, 31, 32, 33, 4095, 4096, 4097, 10158}) {
    std::vector<uint8_t> page;
    append_entries(page, count, 36, engine, true);
    check(page, count, 40);
  }
  std::vector<uint8_t> empty_strings;
  append_entries(empty_strings, 65, 0, engine, false);
  check(empty_strings, 65, 4);

  // Same byte count and average as 65 uniform values, but the last two
  // lengths differ. The speculative path must reject the entire page.
  std::vector<uint8_t> mixed;
  append_entries(mixed, 63, 36, engine, false);
  append_entries(mixed, 1, 35, engine, false);
  append_entries(mixed, 1, 37, engine, false);
  check(mixed, 65, 0);
  std::vector<uint8_t> tail;
  append_entries(tail, 65, 36, engine, false);
  check(tail, 64, 0);  // bounded read
  check(tail, 66, 0);  // more rows than values (a null)
  overwrite_length(tail, 64 * 40, 37);
  check(tail, 65, 0);  // only lane 0 sees the overrun, on its final prefix
  tail.pop_back();
  check(tail, 65, 0);
}

TEST_F(ParquetStringParseTest, FastStringsDictionaryAndPlainRoundTrip)
{
  tmp_env_var const enabled{"LIBCUDF_PARQUET_FAST_STRING_DECODE", "ON"};
  std::mt19937 engine{315};
  auto const ids = make_strings(random_strings(engine, 4097, 36, false), {});
  expect_round_trip("FastPlainIds.parquet", *ids, cudf::io::dictionary_policy::NEVER, false);

  // A dictionary-only subpass must decode without a PLAIN offsets array.
  auto const values = repeat_values(random_strings(engine, 257, 36, false), 19);
  auto const dict   = make_strings(values, every_nth_row(257 * 19, 7));
  expect_round_trip("FastDictIds.parquet", *dict, cudf::io::dictionary_policy::ALWAYS, true);
  auto const nullable = make_strings(values, every_nth_row(257 * 19, 13));
  expect_round_trip("FastNullableIds.parquet",
                    *nullable,
                    cudf::io::dictionary_policy::NEVER,
                    false);
}

TEST_F(ParquetStringParseTest, MixedEncodingsKeepPlainOffsets)
{
  std::mt19937 engine{79};
  constexpr int rows = 257 * 23;
  auto const dictionary = make_strings(repeat_values(random_strings(engine, 257, 36, false), 23),
                                       every_nth_row(rows, 5));
  auto variable = random_strings(engine, rows, 36, false);
  variable[rows - 2].clear();
  variable.back().append(36, 'z');
  auto const plain = make_strings(variable, every_nth_row(rows, 7));
  cudf::table_view const expected{{*dictionary, *plain}};
  cudf::io::table_input_metadata metadata(expected);
  metadata.column_metadata[0].set_encoding(cudf::io::column_encoding::DICTIONARY);
  metadata.column_metadata[1].set_encoding(cudf::io::column_encoding::PLAIN);
  auto const path = temp_env->get_temp_filepath("FastMixed.parquet");
  cudf::io::write_parquet(
    cudf::io::parquet_writer_options::builder(cudf::io::sink_info{path}, expected)
      .metadata(metadata)
      .compression(cudf::io::compression_type::NONE)
      .build());
  auto const source = cudf::io::datasource::create(path);
  cudf::io::parquet::FileMetaData footer;
  read_footer(source, &footer);
  ASSERT_FALSE(footer.row_groups.empty());
  for (auto const& group : footer.row_groups) {
    ASSERT_EQ(group.columns.size(), 2);
    ASSERT_GT(group.columns[0].meta_data.dictionary_page_offset, 0);
    ASSERT_EQ(group.columns[1].meta_data.dictionary_page_offset, 0);
  }
  for (auto const* mode : {"OFF", "ON"}) {
    SCOPED_TRACE(mode);
    tmp_env_var const enabled{"LIBCUDF_PARQUET_FAST_STRING_DECODE", mode};
    auto const result = cudf::io::read_parquet(
      cudf::io::parquet_reader_options::builder(cudf::io::source_info{path}).build());
    CUDF_TEST_EXPECT_TABLES_EQUAL(expected, result.tbl->view());
  }
}
