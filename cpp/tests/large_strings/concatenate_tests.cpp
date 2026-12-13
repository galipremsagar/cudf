/*
 * SPDX-FileCopyrightText: Copyright (c) 2024, NVIDIA CORPORATION.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "large_strings_fixture.hpp"

#include <cudf_test/column_utilities.hpp>
#include <cudf_test/column_wrapper.hpp>
#include <cudf_test/iterator_utilities.hpp>

#include <cudf/concatenate.hpp>
#include <cudf/copying.hpp>
#include <cudf/hashing.hpp>
#include <cudf/strings/strings_column_view.hpp>
#include <cudf/table/table_view.hpp>
#include <cudf/utilities/default_stream.hpp>

#include <string>
#include <vector>

struct ConcatenateTest : public cudf::test::StringsLargeTest {};

TEST_F(ConcatenateTest, ConcatenateVertical)
{
  auto input = this->long_column();
  auto view  = cudf::column_view(input);
  std::vector<cudf::column_view> input_cols;
  std::vector<cudf::size_type> splits;
  int const multiplier = 10;
  for (int i = 0; i < multiplier; ++i) {  // 2500MB > 2GB
    input_cols.push_back(view);
    splits.push_back(view.size() * (i + 1));
  }
  splits.pop_back();  // remove last entry
  auto result = cudf::concatenate(input_cols);
  auto sv     = cudf::strings_column_view(result->view());
  EXPECT_EQ(sv.size(), view.size() * multiplier);
  EXPECT_EQ(sv.offsets().type(), cudf::data_type{cudf::type_id::INT64});

  // verify results in sections
  auto sliced = cudf::split(result->view(), splits);
  for (auto c : sliced) {
    CUDF_TEST_EXPECT_COLUMNS_EQUIVALENT(c, input);
  }

  // also test with large strings column as input
  input_cols.clear();
  input_cols.push_back(input);           // regular column
  input_cols.push_back(result->view());  // large column
  result = cudf::concatenate(input_cols);
  sv     = cudf::strings_column_view(result->view());
  EXPECT_EQ(sv.size(), view.size() * (multiplier + 1));
  EXPECT_EQ(sv.offsets().type(), cudf::data_type{cudf::type_id::INT64});
  splits.push_back(view.size() * multiplier);
  sliced = cudf::split(result->view(), splits);
  for (auto c : sliced) {
    CUDF_TEST_EXPECT_COLUMNS_EQUIVALENT(c, input);
  }
}

TEST_F(ConcatenateTest, ManyColumns)
{
  auto input           = this->wide_column();
  auto view            = cudf::column_view(input);
  int const multiplier = 1200000;
  std::vector<cudf::column_view> input_cols(multiplier, view);  // 2500MB > 2GB
  // this tests a unique path through the code
  auto result = cudf::concatenate(input_cols);
  auto sv     = cudf::strings_column_view(result->view());
  EXPECT_EQ(sv.size(), view.size() * multiplier);
  EXPECT_EQ(sv.offsets().type(), cudf::data_type{cudf::type_id::INT64});
}

namespace {
// 1024 strings of 256 bytes = 262,144 bytes of chars per column. This is below the
// 393,216 bytes/column (1,572,864 with nulls) under which cudf::concatenate copies the
// chars of all inputs with the fused kernel instead of one memcpy per column.
constexpr int small_column_rows  = 1024;
constexpr int small_string_bytes = 256;

std::vector<std::string> small_column_strings()
{
  std::vector<std::string> h_strings;
  h_strings.reserve(small_column_rows);
  for (int i = 0; i < small_column_rows; ++i) {
    auto row = std::to_string(i) + "-";  // every row is different
    row.append(small_string_bytes - row.size(), static_cast<char>('A' + (i % 26)));
    h_strings.push_back(std::move(row));
  }
  return h_strings;
}

// Verifies that `result` is `input` repeated `multiplier` times.
void expect_repeated(cudf::column_view const& result,
                     cudf::column_view const& input,
                     int multiplier)
{
  auto const sv = cudf::strings_column_view(result);
  ASSERT_EQ(sv.size(), input.size() * multiplier);
  EXPECT_EQ(sv.offsets().type(), cudf::data_type{cudf::type_id::INT64});
  // more than 2^31 bytes of chars: a 32-bit size is negative here
  EXPECT_GT(sv.chars_size(cudf::get_default_stream()), int64_t{1} << 31);

  // readable spot checks: first, middle, both sides of the 2^31st byte and last
  for (auto const segment : {0, multiplier / 2, 8190, 8191, 8192, multiplier - 1}) {
    auto const sliced =
      cudf::slice(result, {segment * input.size(), (segment + 1) * input.size()}).front();
    CUDF_TEST_EXPECT_COLUMNS_EQUIVALENT(sliced, input);
  }

  // every row, without building a second 2GB strings column: compare the row hashes
  auto const result_hash = cudf::hashing::xxhash_64(cudf::table_view{{result}});
  auto const input_hash  = cudf::hashing::xxhash_64(cudf::table_view{{input}});
  std::vector<cudf::column_view> hash_views(multiplier, input_hash->view());
  auto const expected_hash = cudf::concatenate(hash_views);
  CUDF_TEST_EXPECT_COLUMNS_EQUAL(result_hash->view(), expected_hash->view());
}
}  // namespace

// Many small columns whose chars add up to more than 2GB take the fused chars kernel,
// whose output size must not be a 32-bit value (the offsets were right, the chars were
// never copied).
TEST_F(ConcatenateTest, ManySmallColumnsOver2GB)
{
  auto const h_strings = small_column_strings();
  auto const input     = cudf::test::strings_column_wrapper(h_strings.begin(), h_strings.end());
  int const multiplier = 8300;  // x 262,144 bytes = 2,175,795,200 bytes > 2^31
  std::vector<cudf::column_view> input_cols(multiplier, cudf::column_view(input));
  auto const result = cudf::concatenate(input_cols);
  EXPECT_EQ(result->null_count(), 0);
  expect_repeated(result->view(), input, multiplier);
}

// Same with a null in every input: the fused kernel is used up to 1,572,864 bytes/column.
TEST_F(ConcatenateTest, ManySmallNullableColumnsOver2GB)
{
  auto const h_strings = small_column_strings();
  auto const input     = cudf::test::strings_column_wrapper(
    h_strings.begin(), h_strings.end(), cudf::test::iterators::null_at(7));
  int const multiplier = 8300;  // x 261,888 bytes = 2,173,670,400 bytes > 2^31
  std::vector<cudf::column_view> input_cols(multiplier, cudf::column_view(input));
  auto const result = cudf::concatenate(input_cols);
  EXPECT_EQ(result->null_count(), multiplier);
  expect_repeated(result->view(), input, multiplier);
}
