/*
 * SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * @file page_string_parse.cuh
 * @brief Warp-parallel parsing of PLAIN-encoded Parquet string data (4-byte little-endian length
 * followed by the bytes, repeated).
 *
 * The page is streamed through 16.5 KiB shared-memory windows loaded with cp.async. Inside a
 * window each of the 32 lanes parses its own 516-byte slice: lane 0 from the known entry position,
 * the others from the first candidate length prefix of their slice (two zero bytes at +2/+3
 * followed by a non-zero byte, i.e. a length < 64 KiB that ends a run of zero bytes; text data has
 * no zero bytes outside the length prefixes). The warp then verifies the chain of slices starting
 * at lane 0 (each slice's chain must exit exactly at the start of the next used slice; pointer
 * doubling over the 32 slices). On success every lane knows its entries and their global index;
 * otherwise (binary data with embedded zero bytes, lengths >= 64 KiB, invalid or truncated
 * entries) the window is parsed sequentially by lane 0 from shared memory, which keeps the
 * semantics of the sequential kernels this header replaces exactly.
 *
 * Shared by build_string_dictionary_index_kernel (page_hdr.cu) and
 * preprocess_string_offsets_kernel (page_string_decode.cu).
 */

#pragma once

#include <cooperative_groups.h>
#include <cuda/std/cstring>
#include <cuda_pipeline.h>

#include <cstdint>

namespace cudf::io::parquet::detail::string_parse {

constexpr int warp_lanes   = 32;
constexpr int slice_bytes  = 516;  // slice/4 == 1 (mod 32): the lanes walk distinct shared banks
constexpr int window_bytes = slice_bytes * warp_lanes;  // 16512
constexpr int window_pad   = 16;                        // read slack for the 8-byte length window
static_assert(slice_bytes % 4 == 0 && (slice_bytes / 4) % warp_lanes == 1,
              "slice size must be 4*(32m+1) bytes");
static_assert(window_bytes % 16 == 0, "window must be a multiple of 16 bytes");

/**
 * @brief Average entry length above which the speculative parallel parse is not worth it (each
 * lane would scan most of its slice for a candidate while holding only one or two entries): the
 * callers use the sequential window parse instead.
 */
constexpr int max_avg_len_for_parallel = 128;

// A constant stride is only a hypothesis until *every* prefix agrees. The
// quotient bounds all loads, including the last four bytes of a page of
// empty strings. No speculative offset is published. All lanes vote, even
// those with no work in the final group. Zero selects the original parser.
template <typename Warp>
__device__ __forceinline__ int uniform_entry_stride(Warp const& warp,
                                                   uint8_t const* data,
                                                   int bytes,
                                                   int count)
{
  if (count <= 0 || bytes / 4 < count || bytes % count != 0) { return 0; }
  int const stride = bytes / count;
  uint32_t mismatch = 0;
  // The data pointer and individual length prefixes can both be unaligned.
  // count <= INT_MAX / 4 and i * stride <= bytes - 4.
#pragma unroll 4
  for (int i = warp.thread_rank(); i < count; i += warp_lanes) {
    uint32_t len;
    cuda::std::memcpy(&len, data + i * stride, sizeof(len));
    mismatch |= len ^ static_cast<uint32_t>(stride - 4);
  }
  return warp.any(mismatch != 0) ? 0 : stride;
}

/**
 * @brief Starts the asynchronous copy of a window into shared memory (completes at
 * __pipeline_wait_prior(0)).
 *
 * Aligned sources are copied with cp.async 16-byte transfers (all in flight at once); unaligned
 * sources (the first window of a misaligned page) byte-wise.
 *
 * @param gsrc Global source (16-byte aligned when aligned16 is true)
 * @param win_len Bytes to copy
 * @param aligned16 Whether gsrc is 16-byte aligned
 * @param window Shared-memory destination (16-byte aligned)
 * @param lane Lane index within the warp
 */
__device__ __forceinline__ void issue_window_load(
  uint8_t const* gsrc, int win_len, bool aligned16, uint8_t* window, int lane)
{
  if (aligned16) {
    int const nvec = win_len >> 4;
    for (int v = lane; v < nvec; v += warp_lanes) {
      __pipeline_memcpy_async(window + (v << 4), gsrc + (v << 4), 16);
    }
    for (int b = (nvec << 4) + lane; b < win_len; b += warp_lanes) {
      window[b] = gsrc[b];
    }
  } else {
    for (int b = lane; b < win_len; b += warp_lanes) {
      window[b] = gsrc[b];
    }
  }
  __pipeline_commit();
}

/**
 * @brief Little-endian 4-byte length at window byte offset rel.
 *
 * Requires rel + 4 <= window_bytes; the window carries window_pad bytes of slack for the read of
 * the second word.
 */
__device__ __forceinline__ int read_len(uint32_t const* w32, int rel)
{
  uint32_t const lo = w32[rel >> 2];
  uint32_t const hi = w32[(rel >> 2) + 1];
  return static_cast<int>(__funnelshift_r(lo, hi, (rel & 3) * 8));
}

/** @brief Bit b set <=> byte b of w is zero. */
__device__ __forceinline__ unsigned zero_mask4(uint32_t w)
{
  unsigned const r = __vcmpeq4(w, 0u);
  return (r & 1u) | ((r >> 7) & 2u) | ((r >> 14) & 4u) | ((r >> 21) & 8u);
}

/**
 * @brief First candidate length prefix p in [lo, hi) with p + 4 <= win_len: bytes p+2, p+3 zero
 * and byte p+4 non-zero (bytes beyond the window count as non-zero).
 *
 * @return The candidate offset, or -1 if there is none. lo must be a multiple of 4.
 */
__device__ __forceinline__ int first_candidate(uint32_t const* w32, int lo, int hi, int win_len)
{
  int const limit = min(hi, win_len - 3);
  if (lo >= limit) { return -1; }
  int const q0 = lo >> 2;
  unsigned z   = zero_mask4(w32[q0]);
  for (int q = q0; 4 * q - 2 < limit; ++q) {
    unsigned const zn = zero_mask4(w32[q + 1]);
    unsigned const m  = z | (zn << 4);  // zero flags of bytes 4q .. 4q+7
    int cand          = -1;
    if (q > q0 && (m & 3u) == 3u && (!(m & 4u) || 4 * q + 2 >= win_len)) {
      cand = 4 * q - 2;
    } else if (q > q0 && (m & 6u) == 6u && (!(m & 8u) || 4 * q + 3 >= win_len)) {
      cand = 4 * q - 1;
    } else if ((m & 12u) == 12u && (!(m & 16u) || 4 * q + 4 >= win_len)) {
      cand = 4 * q;
    } else if ((m & 24u) == 24u && (!(m & 32u) || 4 * q + 5 >= win_len)) {
      cand = 4 * q + 1;
    }
    if (cand >= 0 && cand < limit) { return cand; }
    z = zn;
  }
  return -1;
}

/** @brief Result of a successful speculative parse of one window, per lane. */
struct window_chain {
  int start;   // window offset of this lane's first entry (-1: lane has no entries)
  int count;   // entries of this lane (0 if the lane's slice is not on the chain)
  int excl;    // number of chain entries before this lane's (exclusive prefix sum of count)
  int total;   // entries in the window's chain
  int e_exit;  // window offset where the chain leaves the window (the next length prefix)
};

/**
 * @brief Speculative parse of one window: every lane follows the entry chain inside its slice from
 * its (candidate) start, then the warp verifies the chain from lane 0.
 *
 * Preconditions: rel0 + 4 <= win_len and win_start + rel0 + 4 <= data_size.
 *
 * @param warp Cooperative-groups warp tile
 * @param w32 The window as 32-bit words (shared memory, window_pad bytes of slack)
 * @param win_start Page offset of the window
 * @param win_len Valid bytes in the window
 * @param data_size Size of the page data
 * @param rel0 Window offset of the next length prefix (the known entry position)
 * @param starts Shared scratch of warp_lanes ints
 * @param[out] out Per-lane result, valid for all lanes when the function returns true
 * @return True when the chain was established; false when the window must be parsed sequentially
 */
template <typename Warp>
__device__ __forceinline__ bool speculative_parse_window(Warp const& warp,
                                                         uint32_t const* w32,
                                                         int win_start,
                                                         int win_len,
                                                         int data_size,
                                                         int rel0,
                                                         int* starts,
                                                         window_chain& out)
{
  int const lane   = warp.thread_rank();
  int const sub_lo = lane * slice_bytes;
  int const sub_hi = min(sub_lo + slice_bytes, win_len);
  int start        = -1;
  if (lane == 0) {
    start = rel0;
  } else if (sub_lo < win_len) {
    start = first_candidate(w32, sub_lo, sub_hi, win_len);
  }
  int count = 0, ex = start;
  bool dirty = false;
  if (start >= 0) {
    int p         = start;
    int const rem = data_size - win_start;
    while (p < sub_hi) {
      if (p + 4 > win_len) { break; }  // next prefix not readable in this window: chain exits at p
      int const len = read_len(w32, p);
      if (static_cast<unsigned>(len) > static_cast<unsigned>(rem - p - 4)) {  // len < 0 or past end
        dirty = true;
        break;
      }
      p += 4 + len;
      ++count;
    }
    ex = p;
  }
  if (warp.any(dirty)) { return false; }
  starts[lane] = start;
  warp.sync();
  bool const terminal = (start < 0) || (ex + 4 > win_len);
  int const nxt       = terminal ? warp_lanes : (ex / slice_bytes);
  bool const linkok   = terminal || (starts[nxt] == ex);
  // pointer doubling from lane 0 over the slice links
  uint32_t M = 1u << lane;                                 // slices visited from this lane
  int S      = (linkok && !terminal) ? nxt : warp_lanes;  // successor slice
  bool V     = linkok;                                     // all links valid so far
#pragma unroll
  for (int r = 0; r < 5; ++r) {
    int const src     = S < warp_lanes ? S : lane;
    int const S2      = warp.shfl(S, src);
    uint32_t const M2 = warp.shfl(M, src);
    bool const V2     = warp.shfl(V, src);
    if (S < warp_lanes) {
      M |= M2;
      V = V && V2;
      S = S2;
    }
  }
  uint32_t const pathM = warp.shfl(M, 0);
  bool const pathV     = warp.shfl(V, 0);
  if (!pathV) { return false; }
  bool const on = (pathM >> lane) & 1u;
  int const c   = on ? count : 0;
  int incl      = c;
#pragma unroll
  for (int d = 1; d < warp_lanes; d <<= 1) {
    int const t = warp.shfl_up(incl, d);
    if (lane >= d) { incl += t; }
  }
  out.start  = c > 0 ? start : -1;
  out.count  = c;
  out.excl   = incl - c;
  out.total  = warp.shfl(incl, warp_lanes - 1);
  out.e_exit = warp.shfl(ex, 31 - __clz(pathM));
  return true;
}

/**
 * @brief Builds the string dictionary index of one BYTE_ARRAY dictionary page (4-byte length +
 * bytes per entry).
 *
 * Semantics of the sequential build_string_dictionary_index_kernel: dict_index[i] = (pointer to
 * entry data, length); an entry with an invalid length (negative or past the page) is recorded as
 * parsed with the previous data position and ends the page; entries past the end of the page get
 * (last data position, 0).
 *
 * @tparam Pair string_index_pair-like type with members first (char const*) and second (int)
 * @param warp Cooperative-groups warp tile (one warp per page)
 * @param dict Page data
 * @param dict_size Size of the page data
 * @param num_entries Number of dictionary entries to index
 * @param[out] dict_index Output, num_entries elements
 * @param parallel Use the speculative parallel parse (false: lane-0 parse from the windows)
 * @param window_g Shared memory: 2 windows of window_bytes + window_pad bytes, 16-byte aligned
 * @param starts Shared memory: warp_lanes ints
 * @param fast_strings Try the fully validated constant-stride path
 */
template <typename Warp, typename Pair>
__device__ __forceinline__ void build_dict_index_windows(Warp const& warp,
                                                         uint8_t const* dict,
                                                         int dict_size,
                                                         int num_entries,
                                                         Pair* dict_index,
                                                         bool parallel,
                                                         uint8_t (*window_g)[window_bytes +
                                                                             window_pad],
                                                         int* starts,
                                                         bool fast_strings = false)
{
  int const lane = warp.thread_rank();
  if (fast_strings) {
    int const stride = uniform_entry_stride(warp, dict, dict_size, num_entries);
    if (stride != 0) {
      for (int i = lane; i < num_entries; i += warp_lanes) {
        dict_index[i].first  = reinterpret_cast<char const*>(dict + i * stride + 4);
        dict_index[i].second = stride - 4;
      }
      return;
    }
  }
  int const dict_mis = static_cast<int>(reinterpret_cast<uintptr_t>(dict) & 15);
  int pos = 0, cur = 0, i = 0;
  int buf = 0, pf_start = -1;  // prefetched window (page offset) sitting in window_g[buf], if any
  while (i < num_entries) {
    int win_start = cur - ((cur + dict_mis) & 15);  // dict + win_start is 16-byte aligned (except
                                                    // at the page start)
    if (win_start < 0) { win_start = 0; }
    bool const use_pf = pf_start >= 0 && cur >= pf_start &&
                        cur + 4 <= pf_start + min(window_bytes, dict_size - pf_start);
    if (use_pf) { win_start = pf_start; }
    bool const aligned = ((win_start + dict_mis) & 15) == 0;
    int const win_len  = min(window_bytes, dict_size - win_start);
    uint8_t* window    = window_g[buf];
    warp.sync();
    if (use_pf) {
      __pipeline_wait_prior(0);
    } else {
      if (pf_start >= 0) {
        // drain a useless prefetch of this buffer before it is rewritten: every lane waits for
        // its own copies, then the warp syncs so that none of them is still landing
        __pipeline_wait_prior(0);
        warp.sync();
      }
      if (win_len > 0) {
        issue_window_load(dict + win_start, win_len, aligned, window, lane);
        __pipeline_wait_prior(0);
      }
    }
    pf_start = -1;
    warp.sync();
    uint32_t const* w32 = reinterpret_cast<uint32_t const*>(window);

    bool par_done  = false;
    int const rel0 = cur - win_start;
    if (parallel && rel0 + 4 <= win_len && cur + 4 <= dict_size) {
      window_chain ch;
      if (speculative_parse_window(warp, w32, win_start, win_len, dict_size, rel0, starts, ch)) {
        int const remaining = num_entries - i;
        int const emit      = min(ch.total, remaining);
        int const next_cur  = win_start + ch.e_exit;
        // prefetch the next (contiguous) window while this one is written out
        if (emit == ch.total && i + emit < num_entries) {
          int const nstart = win_start + window_bytes;
          if (next_cur >= nstart && nstart < dict_size && ((nstart + dict_mis) & 15) == 0) {
            issue_window_load(dict + nstart,
                              min(window_bytes, dict_size - nstart),
                              true,
                              window_g[buf ^ 1],
                              lane);
            pf_start = nstart;
          }
        }
        int p = ch.start, my_last = -1;
        for (int k = 0; k < ch.count; ++k) {
          int const gi = ch.excl + k;
          if (gi >= emit) { break; }
          int const len             = read_len(w32, p);
          dict_index[i + gi].first  = reinterpret_cast<char const*>(dict + win_start + p + 4);
          dict_index[i + gi].second = len;
          if (gi == emit - 1) { my_last = p + 4; }
          p += 4 + len;
        }
        unsigned const bal = warp.ballot(my_last >= 0);
        if (bal) { pos = win_start + warp.shfl(my_last, __ffs(bal) - 1); }
        i        = i + emit;
        cur      = next_cur;
        par_done = true;
      }
    }
    if (!par_done) {
      int stop = 0, reload = 0;
      if (lane == 0) {
        int rel = cur - win_start;
        while (i < num_entries) {
          if (cur + 4 > dict_size) {
            stop = 1;
            break;
          }
          if (rel + 4 > win_len) {
            reload = 1;
            break;
          }
          int const len = read_len(w32, rel);
          // widened: a corrupt length near INT_MAX must take the invalid path, not wrap
          if (len >= 0 && static_cast<int64_t>(cur) + 4 + len <= dict_size) {
            pos = cur + 4;
            cur = pos + len;
            rel += 4 + len;
          } else {
            cur = dict_size;  // nothing after an invalid length is decodable
            rel = dict_size - win_start;
          }
          dict_index[i].first  = reinterpret_cast<char const*>(dict + pos);
          dict_index[i].second = len;
          ++i;
        }
      }
      i      = warp.shfl(i, 0);
      cur    = warp.shfl(cur, 0);
      pos    = warp.shfl(pos, 0);
      stop   = warp.shfl(stop, 0);
      reload = warp.shfl(reload, 0);
      if (stop) {
        // remaining entries: the last complete position with length 0
        for (int j = i + lane; j < num_entries; j += warp_lanes) {
          dict_index[j].first  = reinterpret_cast<char const*>(dict + pos);
          dict_index[j].second = 0;
        }
        break;
      }
      if (!reload && i >= num_entries) { break; }
    }
    if (pf_start >= 0) { buf ^= 1; }
  }
  if (pf_start >= 0) { __pipeline_wait_prior(0); }
}

/**
 * @brief Builds the string dictionary index of one FIXED_LEN_BYTE_ARRAY dictionary page.
 *
 * Semantics of the sequential build_string_dictionary_index_kernel: entry i starts at
 * i * type_length; entries that would run past the page keep the position of the last complete
 * one with length 0.
 *
 * @tparam Pair string_index_pair-like type with members first (char const*) and second (int)
 * @param warp Cooperative-groups warp tile (one warp per page)
 * @param dict Page data
 * @param dict_size Size of the page data
 * @param num_entries Number of dictionary entries to index
 * @param type_length Length of every entry (schema type length, >= 0)
 * @param[out] dict_index Output, num_entries elements
 */
template <typename Warp, typename Pair>
__device__ __forceinline__ void build_flba_dict_index(Warp const& warp,
                                                      uint8_t const* dict,
                                                      int dict_size,
                                                      int num_entries,
                                                      int type_length,
                                                      Pair* dict_index)
{
  int const lane      = warp.thread_rank();
  int const num_valid = (type_length > 0)
                          ? static_cast<int>(min(static_cast<int64_t>(num_entries),
                                                 static_cast<int64_t>(dict_size) / type_length))
                          : (type_length == 0 ? num_entries : 0);
  int const last_pos  = num_valid > 0 ? (num_valid - 1) * type_length : 0;
  for (int i = lane; i < num_entries; i += warp_lanes) {
    bool const ok        = i < num_valid;
    dict_index[i].first  = reinterpret_cast<char const*>(dict + (ok ? i * type_length : last_pos));
    dict_index[i].second = ok ? type_length : 0;
  }
}

/**
 * @brief Computes the string data offsets of one PLAIN-encoded string page.
 *
 * Semantics of read_string_offsets_buffered / read_string_offsets_sequential
 * (page_string_decode.cu): str_offsets[i] = offset of entry i's bytes for the parsed entries;
 * parsing stops at the end of the page (no error) or at an invalid length (error); the remaining
 * entries and the extra element str_offsets[num_values] get the offset of the "next" string (last
 * length offset + 4).
 *
 * @param warp Cooperative-groups warp tile (one warp per page)
 * @param data Page string data
 * @param data_size Size of the page string data
 * @param num_values Number of values to process
 * @param[out] str_offsets Output, num_values + 1 elements
 * @param parallel Use the speculative parallel parse (false: lane-0 parse from the windows)
 * @param window_g Shared memory: 2 windows of window_bytes + window_pad bytes, 16-byte aligned
 * @param starts Shared memory: warp_lanes ints
 * @param fast_strings Try the fully validated constant-stride path
 * @return 1 when an invalid length was met (the caller sets decode_error::STRING_DATA_OVERRUN),
 * else 0
 */
template <typename Warp>
__device__ __forceinline__ int read_string_offsets_windows(Warp const& warp,
                                                           uint8_t const* data,
                                                           int data_size,
                                                           int num_values,
                                                           uint32_t* str_offsets,
                                                           bool parallel,
                                                           uint8_t (*window_g)[window_bytes +
                                                                               window_pad],
                                                           int* starts,
                                                           bool fast_strings = false)
{
  int const lane = warp.thread_rank();
  if (fast_strings) {
    int const stride = uniform_entry_stride(warp, data, data_size, num_values);
    if (stride != 0) {
      // The sentinel is four bytes past the payload, just like the general
      // parser's offset of the next string. Add four in unsigned arithmetic.
      for (int j = lane; j <= num_values; j += warp_lanes) {
        str_offsets[j] = static_cast<uint32_t>(j * stride) + 4U;
      }
      return 0;
    }
  }
  int const mis  = static_cast<int>(reinterpret_cast<uintptr_t>(data) & 15);
  int cur = 0, i = 0, error = 0;
  int buf = 0, pf_start = -1;
  while (i < num_values) {
    int win_start = cur - ((cur + mis) & 15);
    if (win_start < 0) { win_start = 0; }
    bool const use_pf = pf_start >= 0 && cur >= pf_start &&
                        cur + 4 <= pf_start + min(window_bytes, data_size - pf_start);
    if (use_pf) { win_start = pf_start; }
    bool const aligned = ((win_start + mis) & 15) == 0;
    int const win_len  = min(window_bytes, data_size - win_start);
    uint8_t* window    = window_g[buf];
    warp.sync();
    if (use_pf) {
      __pipeline_wait_prior(0);
    } else {
      if (pf_start >= 0) {
        // drain a useless prefetch of this buffer before it is rewritten: every lane waits for
        // its own copies, then the warp syncs so that none of them is still landing
        __pipeline_wait_prior(0);
        warp.sync();
      }
      if (win_len > 0) {
        issue_window_load(data + win_start, win_len, aligned, window, lane);
        __pipeline_wait_prior(0);
      }
    }
    pf_start = -1;
    warp.sync();
    uint32_t const* w32 = reinterpret_cast<uint32_t const*>(window);

    bool par_done  = false;
    int const rel0 = cur - win_start;
    if (parallel && rel0 + 4 <= win_len && cur + 4 <= data_size) {
      window_chain ch;
      if (speculative_parse_window(warp, w32, win_start, win_len, data_size, rel0, starts, ch)) {
        int const remaining = num_values - i;
        int const emit      = min(ch.total, remaining);
        int const next_cur  = win_start + ch.e_exit;
        if (emit == ch.total && i + emit < num_values) {
          int const nstart = win_start + window_bytes;
          if (next_cur >= nstart && nstart < data_size && ((nstart + mis) & 15) == 0) {
            issue_window_load(data + nstart,
                              min(window_bytes, data_size - nstart),
                              true,
                              window_g[buf ^ 1],
                              lane);
            pf_start = nstart;
          }
        }
        int p = ch.start, my_last_next = -1;
        for (int k = 0; k < ch.count; ++k) {
          int const gi = ch.excl + k;
          if (gi >= emit) { break; }
          int const len       = read_len(w32, p);
          str_offsets[i + gi] = win_start + p + 4;
          p += 4 + len;
          if (gi == emit - 1) { my_last_next = p; }
        }
        i = i + emit;
        if (emit == ch.total) {
          cur = next_cur;
        } else {  // stopped inside the window at num_values: the next prefix follows the last entry
          unsigned const bal = warp.ballot(my_last_next >= 0);
          cur                = win_start + warp.shfl(my_last_next, __ffs(bal) - 1);
        }
        par_done = true;
      }
    }
    if (!par_done) {
      int stop = 0, reload = 0;
      if (lane == 0) {
        int rel = cur - win_start;
        while (i < num_values) {
          if (cur + 4 > data_size) {  // natural end: the next length prefix does not exist
            stop = 1;
            break;
          }
          if (rel + 4 > win_len) {
            reload = 1;
            break;
          }
          int const len = read_len(w32, rel);
          if (len < 0 || static_cast<int64_t>(cur) + 4 + len > data_size) {  // corrupt length
            error = 1;
            break;
          }
          str_offsets[i] = cur + 4;
          cur += 4 + len;
          rel += 4 + len;
          ++i;
        }
      }
      i      = warp.shfl(i, 0);
      cur    = warp.shfl(cur, 0);
      stop   = warp.shfl(stop, 0);
      error  = warp.shfl(error, 0);
      reload = warp.shfl(reload, 0);
      if (stop || error) { break; }
      if (!reload && i >= num_values) { break; }
    }
    if (pf_start >= 0) { buf ^= 1; }
  }
  if (pf_start >= 0) { __pipeline_wait_prior(0); }
  // remaining entries and the +1 sentinel: the offset of the "next" string
  uint32_t const last = cur + 4;
  for (int pos = i + lane; pos < num_values + 1; pos += warp_lanes) {
    str_offsets[pos] = last;
  }
  return error;
}

}  // namespace cudf::io::parquet::detail::string_parse
