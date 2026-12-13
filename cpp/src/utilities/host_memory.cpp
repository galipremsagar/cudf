/*
 * SPDX-FileCopyrightText: Copyright (c) 2024-2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

#include <cudf/detail/utilities/getenv_or.hpp>
#include <cudf/logger.hpp>
#include <cudf/utilities/error.hpp>
#include <cudf/utilities/export.hpp>
#include <cudf/utilities/pinned_memory.hpp>

#include <rmm/cuda_device.hpp>
#include <rmm/detail/aligned.hpp>
#include <rmm/mr/pinned_host_memory_resource.hpp>
#include <rmm/mr/pool_memory_resource.hpp>
#include <rmm/resource_ref.hpp>

#include <cuda/stream>

#include <cuda_runtime_api.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace cudf {

namespace {

// Inlined from RMM internals after public MR definitions moved to source files:
// https://github.com/rapidsai/rmm/pull/2416
void* aligned_host_allocate(std::size_t bytes, std::size_t alignment)
{
  assert(rmm::is_supported_alignment(alignment));

  // allocate memory for bytes, plus potential alignment correction,
  // plus store of the correction offset
  std::size_t padded_allocation_size{bytes + alignment + sizeof(std::ptrdiff_t)};
  char* const original = static_cast<char*>(::operator new(padded_allocation_size));

  // account for storage of offset immediately prior to the aligned pointer
  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  void* aligned{original + sizeof(std::ptrdiff_t)};

  // std::align modifies `aligned` to point to the first aligned location
  std::align(alignment, bytes, aligned, padded_allocation_size);

  // Compute the offset between the original and aligned pointers
  std::ptrdiff_t const offset = static_cast<char*>(aligned) - original;

  // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
  *(static_cast<std::ptrdiff_t*>(aligned) - 1) = offset;

  return aligned;
}

void aligned_host_deallocate(void* ptr,
                             [[maybe_unused]] std::size_t bytes,
                             [[maybe_unused]] std::size_t alignment) noexcept
{
  assert(rmm::is_supported_alignment(alignment));

  if (ptr != nullptr) {
    // Get offset from the location immediately prior to the aligned pointer
    // NOLINTNEXTLINE
    std::ptrdiff_t const offset = *(reinterpret_cast<std::ptrdiff_t*>(ptr) - 1);

    // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    void* const original = static_cast<char*>(ptr) - offset;

    ::operator delete(original);
  }
}

/**
 * @brief Cache of small pinned blocks in front of the pinned pool.
 *
 * Most pinned allocations are tiny and short lived: the bounce buffer of a `device_scalar`, the
 * staging buffer of a `table_device_view`, the per-page vectors of the Parquet reader. Served by
 * the pool, every one of them takes the pool's only mutex twice, and the pool makes CUDA calls
 * while it holds that mutex (an event record on every deallocation, a stream wait on an event
 * whenever a block moves between streams). With tens of threads running libcudf calls the
 * threads queue up on that mutex.
 *
 * The cache hands out blocks in size classes (powers of two up to 1 MiB, four classes per
 * doubling above that, so that a large block wastes at most a quarter of its size):
 *
 * - Every thread has lists of clean blocks: blocks that are unused and that no work queued on
 *   any stream can refer to. An allocation pops one: no lock, no CUDA call.
 * - A deallocated block may still be read or written by work queued on the stream it is freed
 *   on (pinned memory is freed in stream order, like device memory). It is parked in the list of
 *   that stream, under that list's own mutex and without a CUDA call. Once enough bytes are
 *   parked for a stream, a thread that allocates or deallocates on it (so the handle is known to
 *   be alive) takes the list, waits for the stream with one `cudaStreamSynchronize` and owns the
 *   blocks as clean ones. A block is therefore never handed out again before the work queued on
 *   its stream at the time of the deallocation has finished: stronger than the pool, which lets
 *   the same stream reuse it at once and makes other streams wait for an event.
 * - Threads return surplus clean blocks to shared lists and take from them before new blocks are
 *   carved out of the pool. Blocks are never returned to the pool: the cache holds the
 *   high-water mark of each size class.
 *
 * Blocks above 1 MiB (staging buffers, serialized pages) are served the same way; a thread keeps
 * none of them for itself, they go through the shared lists.
 *
 * LIBCUDF_PINNED_SMALL_CACHE=0 disables the cache, LIBCUDF_PINNED_SMALL_CACHE_MAX_BLOCK sets the
 * largest cached block (default and upper limit 32 MiB), LIBCUDF_PINNED_SMALL_CACHE_RECYCLE_BYTES
 * the number of bytes parked for a stream that is worth one wait (default 512 KiB; four times as
 * much forces the wait), LIBCUDF_PINNED_SMALL_CACHE_STATS=1 prints counters to stderr at most
 * every 30 seconds.
 */
// Set when the calling thread's lists of the cache below have been destroyed (the thread is
// exiting). Trivially destructible, so later deallocations of the thread can still read it.
thread_local bool t_small_block_lists_gone{false};

class small_block_cache {
 public:
  using upstream_mr = rmm::mr::pinned_host_memory_resource;
  using pool_mr     = rmm::mr::pool_memory_resource;

  /**
   * @brief Returns the process-wide cache for `pool`, or nullptr if the cache is disabled or
   * already serves another pool.
   */
  static small_block_cache* attach(pool_mr* pool)
  {
    static small_block_cache* const instance = []() -> small_block_cache* {
      if (!cudf::detail::get_bool_env_or("LIBCUDF_PINNED_SMALL_CACHE", true)) { return nullptr; }
      // Never destroyed: threads may still return blocks while the process exits
      return new small_block_cache{};
    }();
    if (instance == nullptr) { return nullptr; }
    pool_mr* expected = nullptr;
    if (!instance->pool_.compare_exchange_strong(expected, pool) && expected != pool) {
      return nullptr;
    }
    return instance;
  }

  [[nodiscard]] bool handles(std::size_t bytes, std::size_t alignment) const noexcept
  {
    return bytes != 0 && bytes <= max_block_bytes_ && alignment <= rmm::CUDA_ALLOCATION_ALIGNMENT;
  }

  /**
   * @brief Returns a clean block of at least `bytes` bytes. `stream` is the stream of the
   * allocation: blocks parked for it may be recycled.
   */
  void* allocate(cudaStream_t stream, std::size_t bytes)
  {
    auto const cls = class_of(bytes);
    if (t_small_block_lists_gone) { return allocate_shared(cls); }
    auto& ts   = local();
    auto& list = ts.clean[cls];
    if (list.empty()) { refill(ts, cls, stream); }
    auto* const ptr = list.back();
    list.pop_back();
    ts.clean_bytes -= class_bytes(cls);
    ++ts.num_allocations;
    return ptr;
  }

  /**
   * @brief Takes back a block that work queued on `stream` may still be using.
   */
  void deallocate(cudaStream_t stream, void* ptr, std::size_t bytes) noexcept
  {
    if (ptr == nullptr) { return; }
    auto const cls = class_of(bytes);
    auto* const ts = t_small_block_lists_gone ? nullptr : &local();
    auto* const sp = ts == nullptr ? find_parked(stream) : ts->parked_for(*this, stream);
    if (sp == nullptr) {
      // No list to park the block in: wait for the stream now
      num_unparked_waits_.fetch_add(1, std::memory_order_relaxed);
      if (cudaStreamSynchronize(stream) == cudaSuccess) {
        release_shared(ptr, cls);
      } else {
        num_dropped_.fetch_add(1, std::memory_order_relaxed);
      }
      return;
    }
    std::size_t parked_bytes{0};
    {
      std::lock_guard const lock{sp->mutex};
      sp->blocks.push_back(block{ptr, static_cast<std::uint32_t>(cls)});
      sp->bytes += class_bytes(cls);
      parked_bytes = sp->bytes;
    }
    sp->bytes_hint.store(parked_bytes, std::memory_order_relaxed);
    // The thread that frees may never allocate: what it recycles goes to the shared lists
    if (parked_bytes >= max_parked_bytes_) { recycle(nullptr, *sp); }
  }

  /**
   * @brief Takes back a block that no queued work uses (a synchronous deallocation).
   */
  void deallocate_clean(void* ptr, std::size_t bytes) noexcept
  {
    if (ptr == nullptr) { return; }
    release_shared(ptr, class_of(bytes));
  }

 private:
  static constexpr std::size_t min_shift{8};    // 256 bytes, the CUDA allocation alignment
  static constexpr std::size_t pow2_shift{20};  // 1 MiB: the last power-of-two class
  static constexpr std::size_t max_shift{25};   // 32 MiB: the largest class
  // Classes 0 .. num_pow2_classes - 1 hold 256 B << class; above them every doubling has four
  // classes of 5/4, 6/4, 7/4 and 8/4 of its lower bound
  static constexpr std::size_t num_pow2_classes{pow2_shift - min_shift + 1};
  static constexpr std::size_t num_classes{num_pow2_classes + 4 * (max_shift - pow2_shift)};
  // Blocks smaller than this are carved several at a time
  static constexpr std::size_t batch_bytes{std::size_t{64} << 10};
  // Streams with a parked list. Blocks freed on further streams are waited for one by one.
  static constexpr std::size_t max_parked_streams{4096};
  // Slots of a thread's stream -> parked list memo
  static constexpr std::size_t memo_slots{64};

  struct block {
    void* ptr;
    std::uint32_t cls;
  };

  // The blocks freed on one stream that have not been waited for yet. Never destroyed.
  struct parked_list {
    cudaStream_t stream{};
    std::mutex mutex;
    std::vector<block> blocks;                 // guarded by mutex
    std::size_t bytes{0};                      // guarded by mutex
    std::atomic<std::size_t> bytes_hint{0};    // last value of bytes, read without the mutex
  };

  struct thread_state {
    explicit thread_state(small_block_cache* owner_) : owner{owner_} {}
    thread_state(thread_state const&)            = delete;
    thread_state& operator=(thread_state const&) = delete;
    ~thread_state()
    {
      t_small_block_lists_gone = true;
      owner->retire(*this);
    }

    // The parked list of `stream`, or nullptr if the stream cannot have one
    [[nodiscard]] parked_list* parked_for(small_block_cache& cache, cudaStream_t stream) noexcept
    {
      auto const hash = (reinterpret_cast<std::uintptr_t>(stream) >> 4) * 0x9E3779B97F4A7C15ULL;
      auto& slot      = memo[(hash >> 32) % memo_slots];
      if (slot != nullptr && slot->stream == stream) { return slot; }
      auto* const found = cache.find_parked(stream);
      if (found != nullptr) { slot = found; }
      return found;
    }

    small_block_cache* owner;
    std::array<std::vector<void*>, num_classes> clean;
    std::size_t clean_bytes{0};
    std::array<parked_list*, memo_slots> memo{};
    std::uint64_t num_allocations{0};
    std::uint64_t num_shared_refills{0};
    std::uint64_t num_carves{0};
  };

  small_block_cache()
    : max_block_bytes_{std::clamp<std::size_t>(
        cudf::detail::getenv_or<std::size_t>("LIBCUDF_PINNED_SMALL_CACHE_MAX_BLOCK",
                                             std::size_t{1} << max_shift),
        std::size_t{1} << min_shift,
        std::size_t{1} << max_shift)},
      recycle_bytes_{std::clamp<std::size_t>(
        cudf::detail::getenv_or<std::size_t>("LIBCUDF_PINNED_SMALL_CACHE_RECYCLE_BYTES",
                                             std::size_t{512} << 10),
        std::size_t{1} << min_shift,
        std::size_t{1} << 30)},
      max_parked_bytes_{4 * recycle_bytes_},
      max_clean_bytes_{2 * recycle_bytes_},
      stats_{cudf::detail::get_bool_env_or("LIBCUDF_PINNED_SMALL_CACHE_STATS", false)}
  {
    CUDF_LOG_INFO("Pinned small-block cache: blocks up to %zu bytes, %zu parked bytes per wait",
                  max_block_bytes_,
                  recycle_bytes_);
  }

  [[nodiscard]] static constexpr std::size_t class_bytes(std::size_t cls) noexcept
  {
    if (cls < num_pow2_classes) { return std::size_t{1} << (cls + min_shift); }
    auto const step    = cls - num_pow2_classes;       // 0 .. 4 * doublings - 1
    auto const quarter = std::size_t{1} << (pow2_shift + step / 4 - 2);
    return quarter * (5 + step % 4);
  }

  [[nodiscard]] static std::size_t class_of(std::size_t bytes) noexcept
  {
    auto const shift = static_cast<std::size_t>(std::bit_width(std::max<std::size_t>(bytes, 1) - 1));
    if (shift <= pow2_shift) { return std::max(shift, min_shift) - min_shift; }
    // 2^(shift - 1) < bytes <= 2^shift
    auto const lower   = std::size_t{1} << (shift - 1);
    auto const quarter = lower >> 2;
    auto const steps   = (bytes - lower + quarter - 1) / quarter;  // 1 .. 4
    return num_pow2_classes + 4 * (shift - 1 - pow2_shift) + (steps - 1);
  }

  // Number of blocks moved between a thread and the shared lists, or carved, at a time
  [[nodiscard]] static constexpr std::size_t batch_blocks(std::size_t cls) noexcept
  {
    auto const size = class_bytes(cls);
    return size >= batch_bytes ? 1 : std::min<std::size_t>(64, batch_bytes / size);
  }

  // A handle that names a different stream in every thread: blocks freed on it cannot be parked
  // for another thread to wait for
  [[nodiscard]] static bool is_per_thread_stream(cudaStream_t stream) noexcept
  {
#ifdef CUDA_API_PER_THREAD_DEFAULT_STREAM
    if (stream == nullptr) { return true; }
#endif
    return stream == cudaStreamPerThread;
  }

  thread_state& local()
  {
    thread_local thread_state ts{this};
    return ts;
  }

  // The parked list of `stream`, created on first use; nullptr if the stream cannot have one
  [[nodiscard]] parked_list* find_parked(cudaStream_t stream) noexcept
  {
    if (is_per_thread_stream(stream)) { return nullptr; }
    std::lock_guard const lock{mutex_};
    if (auto const it = parked_.find(stream); it != parked_.end()) { return it->second.get(); }
    if (parked_.size() >= max_parked_streams) { return nullptr; }
    try {
      auto sp          = std::make_unique<parked_list>();
      sp->stream       = stream;
      auto* const list = sp.get();
      parked_.emplace(stream, std::move(sp));
      return list;
    } catch (...) {
      return nullptr;
    }
  }

  // Makes `ts.clean[cls]` non-empty
  void refill(thread_state& ts, std::size_t cls, cudaStream_t stream)
  {
    auto& list = ts.clean[cls];
    // Clean blocks other threads have returned
    if (shared_count_[cls].load(std::memory_order_relaxed) != 0) {
      std::lock_guard const lock{mutex_};
      auto& shared = shared_clean_[cls];
      auto const n = std::min(shared.size(), batch_blocks(cls));
      if (n != 0) {
        list.insert(list.end(), shared.end() - n, shared.end());
        shared.resize(shared.size() - n);
        shared_count_[cls].store(shared.size(), std::memory_order_relaxed);
        ts.clean_bytes += n * class_bytes(cls);
        ++ts.num_shared_refills;
        return;
      }
    }
    // Blocks parked for the calling stream, once they are worth a wait
    if (auto* const sp = ts.parked_for(*this, stream);
        sp != nullptr && sp->bytes_hint.load(std::memory_order_relaxed) >= recycle_bytes_) {
      recycle(&ts, *sp);
      if (!list.empty()) { return; }
    }
    carve(ts, cls);
  }

  // Takes the blocks parked for the stream of `sp`, which the caller is allocating or
  // deallocating on, waits for the work queued on that stream and makes the blocks clean: in the
  // lists of the thread `ts` if it is given, else in the shared lists.
  void recycle(thread_state* ts, parked_list& sp) noexcept
  {
    std::vector<block> taken;
    {
      std::lock_guard const lock{sp.mutex};
      taken.swap(sp.blocks);
      sp.bytes = 0;
    }
    sp.bytes_hint.store(0, std::memory_order_relaxed);
    if (taken.empty()) { return; }
    num_recycles_.fetch_add(1, std::memory_order_relaxed);
    if (cudaStreamSynchronize(sp.stream) != cudaSuccess) {
      // The blocks can never be shown to be unused: they are dropped
      num_dropped_.fetch_add(taken.size(), std::memory_order_relaxed);
      return;
    }
    if (ts != nullptr) {
      for (auto const& b : taken) {
        ts->clean[b.cls].push_back(b.ptr);
        ts->clean_bytes += class_bytes(b.cls);
      }
      if (ts->clean_bytes > max_clean_bytes_) { spill(*ts, recycle_bytes_); }
    } else {
      std::lock_guard const lock{mutex_};
      for (auto const& b : taken) {
        shared_clean_[b.cls].push_back(b.ptr);
      }
      for (std::size_t cls = 0; cls < num_classes; ++cls) {
        shared_count_[cls].store(shared_clean_[cls].size(), std::memory_order_relaxed);
      }
    }
    report(ts);
  }

  // Moves clean blocks of the thread to the shared lists until at most `target` bytes are left
  void spill(thread_state& ts, std::size_t target) noexcept
  {
    std::lock_guard const lock{mutex_};
    for (auto const all : {false, true}) {
      for (auto cls = num_classes; cls-- > 0;) {
        if (ts.clean_bytes <= target) { return; }
        auto& list   = ts.clean[cls];
        auto const n = all ? list.size() : list.size() / 2;
        if (n == 0) { continue; }
        auto& shared = shared_clean_[cls];
        shared.insert(shared.end(), list.end() - n, list.end());
        list.resize(list.size() - n);
        shared_count_[cls].store(shared.size(), std::memory_order_relaxed);
        ts.clean_bytes -= n * class_bytes(cls);
      }
    }
  }

  // Adds new blocks to `ts.clean[cls]`
  void carve(thread_state& ts, std::size_t cls)
  {
    auto const size  = class_bytes(cls);
    auto const count = batch_blocks(cls);
    auto& list       = ts.clean[cls];
    list.reserve(list.size() + count);  // nothing may fail once the memory is taken
    auto* const base = static_cast<char*>(chunk(size * count));
    for (std::size_t i = 0; i < count; ++i) {
      list.push_back(base + i * size);
    }
    ts.clean_bytes += size * count;
    ++ts.num_carves;
    report(&ts);
  }

  // Pinned memory that nothing else refers to
  void* chunk(std::size_t bytes)
  {
    carved_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    if (auto const stream = arena_stream(); stream.has_value()) {
      void* ptr{nullptr};
      try {
        ptr = pool_.load()->allocate(cuda::stream_ref{*stream}, bytes, rmm::CUDA_ALLOCATION_ALIGNMENT);
      } catch (...) {
        ptr = nullptr;
      }
      if (ptr != nullptr) {
        // The pool may have taken the memory from the free list of another stream: it then only
        // makes the allocating stream wait for the work that was queued there. Nothing else is
        // ever queued on this stream, so this wait ends when that work has finished.
        if (cudaStreamSynchronize(*stream) == cudaSuccess) { return ptr; }
        // Cannot be shown to be unused: the memory is dropped
        num_dropped_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    // Memory straight from the driver has no earlier user
    return upstream_.allocate(cuda::stream_ref{cudaStream_t{cudaStreamDefault}},
                              bytes,
                              rmm::CUDA_ALLOCATION_ALIGNMENT);
  }

  // The stream the cache allocates from the pool on. No work is ever queued on it. Creation is
  // tried again on a later call if it fails.
  [[nodiscard]] std::optional<cudaStream_t> arena_stream()
  {
    if (auto* const stream = arena_stream_.load(std::memory_order_acquire); stream != nullptr) {
      return stream;
    }
    std::lock_guard const lock{mutex_};
    if (auto* const stream = arena_stream_.load(std::memory_order_relaxed); stream != nullptr) {
      return stream;
    }
    cudaStream_t created{nullptr};
    if (cudaStreamCreateWithFlags(&created, cudaStreamNonBlocking) != cudaSuccess ||
        created == nullptr) {
      return std::nullopt;
    }
    arena_stream_.store(created, std::memory_order_release);
    return created;
  }

  // The paths of a thread whose lists are gone (the thread is exiting)
  void* allocate_shared(std::size_t cls)
  {
    {
      std::lock_guard const lock{mutex_};
      auto& shared = shared_clean_[cls];
      if (!shared.empty()) {
        auto* const ptr = shared.back();
        shared.pop_back();
        shared_count_[cls].store(shared.size(), std::memory_order_relaxed);
        return ptr;
      }
    }
    return chunk(class_bytes(cls));
  }

  void release_shared(void* ptr, std::size_t cls) noexcept
  {
    std::lock_guard const lock{mutex_};
    auto& shared = shared_clean_[cls];
    shared.push_back(ptr);
    shared_count_[cls].store(shared.size(), std::memory_order_relaxed);
  }

  // Called when a thread exits: its clean blocks go to the shared lists
  void retire(thread_state& ts) noexcept
  {
    spill(ts, 0);
    flush(ts);
  }

  void flush(thread_state& ts) noexcept
  {
    num_allocations_.fetch_add(ts.num_allocations, std::memory_order_relaxed);
    num_shared_refills_.fetch_add(ts.num_shared_refills, std::memory_order_relaxed);
    num_carves_.fetch_add(ts.num_carves, std::memory_order_relaxed);
    ts.num_allocations = ts.num_shared_refills = ts.num_carves = 0;
  }

  // Called on the slow paths only; `ts` is the calling thread's state if it still has one
  void report(thread_state* ts) noexcept
  {
    if (!stats_) { return; }
    if (ts != nullptr) { flush(*ts); }
    using clock    = std::chrono::steady_clock;
    auto const now = std::chrono::duration_cast<std::chrono::seconds>(
                       clock::now().time_since_epoch())
                       .count();
    auto last = last_report_.load(std::memory_order_relaxed);
    if (now - last < 30 || !last_report_.compare_exchange_strong(last, now)) { return; }
    std::size_t streams{0};
    {
      std::lock_guard const lock{mutex_};
      streams = parked_.size();
    }
    std::fprintf(stderr,
                 "[libcudf pinned small-block cache] allocations %llu, shared refills %llu, "
                 "stream waits %llu, waits for one block %llu, carves %llu, carved bytes %llu, "
                 "streams %llu, dropped blocks %llu\n",
                 static_cast<unsigned long long>(num_allocations_.load()),
                 static_cast<unsigned long long>(num_shared_refills_.load()),
                 static_cast<unsigned long long>(num_recycles_.load()),
                 static_cast<unsigned long long>(num_unparked_waits_.load()),
                 static_cast<unsigned long long>(num_carves_.load()),
                 static_cast<unsigned long long>(carved_bytes_.load()),
                 static_cast<unsigned long long>(streams),
                 static_cast<unsigned long long>(num_dropped_.load()));
  }

  std::size_t max_block_bytes_;
  std::size_t recycle_bytes_;
  std::size_t max_parked_bytes_;
  std::size_t max_clean_bytes_;
  bool stats_;

  std::atomic<pool_mr*> pool_{nullptr};
  upstream_mr upstream_{};
  std::atomic<cudaStream_t> arena_stream_{nullptr};

  // Guards the shared lists and the table of parked lists. No CUDA call is made under it except
  // the one-time creation of the arena stream.
  std::mutex mutex_;
  std::array<std::vector<void*>, num_classes> shared_clean_;
  std::array<std::atomic<std::size_t>, num_classes> shared_count_{};
  std::unordered_map<cudaStream_t, std::unique_ptr<parked_list>> parked_;

  std::atomic<std::uint64_t> num_allocations_{0};
  std::atomic<std::uint64_t> num_shared_refills_{0};
  std::atomic<std::uint64_t> num_recycles_{0};
  std::atomic<std::uint64_t> num_unparked_waits_{0};
  std::atomic<std::uint64_t> num_carves_{0};
  std::atomic<std::uint64_t> carved_bytes_{0};
  std::atomic<std::uint64_t> num_dropped_{0};
  std::atomic<std::int64_t> last_report_{0};
};

class pinned_pool_with_fallback_memory_resource {
  using upstream_mr    = rmm::mr::pinned_host_memory_resource;
  using host_pooled_mr = rmm::mr::pool_memory_resource;

  struct fallback_state {
    mutable std::shared_mutex mutex;
    std::unordered_set<void*> allocations;
  };

 private:
  upstream_mr upstream_mr_{};
  size_t initial_pool_size_{0};
  size_t max_pool_size_{0};
  // Raw pointer to avoid a segfault when the pool is destroyed on exit
  host_pooled_mr* pool_{nullptr};
  // Serves the small allocations; nullptr if disabled. Process-wide and never destroyed.
  small_block_cache* small_cache_{nullptr};

  // Wrapped in shared_ptr so the outer class is copyable (required by any_resource)
  std::shared_ptr<fallback_state> fallback_{std::make_shared<fallback_state>()};

 public:
  pinned_pool_with_fallback_memory_resource(size_t initial_size, size_t max_size)
    :  // rmm requires the pool size to be a multiple of 256 bytes
      initial_pool_size_{rmm::align_up(initial_size, rmm::CUDA_ALLOCATION_ALIGNMENT)},
      max_pool_size_{rmm::align_up(max_size, rmm::CUDA_ALLOCATION_ALIGNMENT)},
      pool_{new host_pooled_mr(upstream_mr_, initial_pool_size_, max_pool_size_)},
      small_cache_{max_pool_size_ == 0 ? nullptr : small_block_cache::attach(pool_)}
  {
    CUDF_LOG_INFO(
      "Pinned pool initial size = %zu, max size = %zu", initial_pool_size_, max_pool_size_);
  }

  // clang-tidy will complain about this function because it is completely
  // unused at runtime and only exist for tag introspection by CCCL, so we
  // ignore linting. This masks a real issue if we ever want to compile with
  // clang, though, which is that the function will actually be compiled out by
  // clang. If cudf were ever to try to support clang as a compile we would
  // need to force the compiler to emit this symbol. The same goes for the
  // other get_property definitions in this file.
  friend void get_property(pinned_pool_with_fallback_memory_resource const&,  // NOLINT
                           cuda::mr::device_accessible) noexcept
  {
  }

  friend void get_property(pinned_pool_with_fallback_memory_resource const&,  // NOLINT
                           cuda::mr::host_accessible) noexcept
  {
  }

  void* allocate_sync(std::size_t bytes, std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT)
  {
    return allocate(cuda::stream_ref{cudaStream_t{cudaStreamDefault}}, bytes, alignment);
  }

  void deallocate_sync(void* ptr,
                       std::size_t bytes,
                       std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT) noexcept
  {
    if (max_pool_size_ != 0 && small_cache_ != nullptr &&
        small_cache_->handles(bytes, alignment)) {
      // A synchronous deallocation: the caller has no queued work that uses the memory
      small_cache_->deallocate_clean(ptr, bytes);
      return;
    }
    deallocate(cuda::stream_ref{cudaStream_t{cudaStreamDefault}}, ptr, bytes, alignment);
  }

  void* allocate(cuda::stream_ref stream,
                 std::size_t bytes,
                 std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT)
  {
    if (max_pool_size_ == 0) { return upstream_mr_.allocate(stream, bytes, alignment); }

    if (small_cache_ != nullptr && small_cache_->handles(bytes, alignment)) {
      return small_cache_->allocate(stream.get(), bytes);
    }

    try {
      return pool_->allocate(stream, bytes, alignment);
    } catch (...) {
      CUDF_LOG_INFO("Pinned pool exhausted, falling back to new pinned allocation for %zu bytes",
                    bytes);
      // fall back to upstream
      auto* ptr = upstream_mr_.allocate(stream, bytes, alignment);

      {
        std::unique_lock lock(fallback_->mutex);
        fallback_->allocations.insert(ptr);
      }

      return ptr;
    }
  }

  void deallocate(cuda::stream_ref stream,
                  void* ptr,
                  std::size_t bytes,
                  std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT) noexcept
  {
    if (max_pool_size_ == 0) {
      upstream_mr_.deallocate(stream, ptr, bytes, alignment);
      return;
    }

    if (small_cache_ != nullptr && small_cache_->handles(bytes, alignment)) {
      small_cache_->deallocate(stream.get(), ptr, bytes);
      return;
    }

    bool is_fallback{false};
    {
      std::shared_lock lock(fallback_->mutex);
      is_fallback = fallback_->allocations.find(ptr) != fallback_->allocations.end();
    }

    if (is_fallback) {
      {
        std::unique_lock lock(fallback_->mutex);
        fallback_->allocations.erase(ptr);
      }
      upstream_mr_.deallocate(stream, ptr, bytes, alignment);
    } else {
      pool_->deallocate(stream, ptr, bytes, alignment);
    }
  }

  bool operator==(pinned_pool_with_fallback_memory_resource const& other) const noexcept
  {
    return pool_ == other.pool_;
  }

  bool operator!=(pinned_pool_with_fallback_memory_resource const& other) const noexcept
  {
    return !(*this == other);
  }
};

static_assert(cuda::mr::resource_with<pinned_pool_with_fallback_memory_resource,
                                      cuda::mr::device_accessible,
                                      cuda::mr::host_accessible>,
              "Pinned pool mr must be accessible from both host and device");

CUDF_EXPORT rmm::host_device_async_resource_ref& make_default_pinned_mr(
  std::optional<size_t> config_size)
{
  static pinned_pool_with_fallback_memory_resource mr = [config_size]() {
    auto const initial_size = [&config_size]() -> size_t {
      if (auto const env_val = getenv("LIBCUDF_PINNED_POOL_SIZE"); env_val != nullptr) {
        return std::atol(env_val);
      }

      if (config_size.has_value()) { return *config_size; }

      auto const total = rmm::available_device_memory().second;
      // 0.5% of the total device memory, capped at 64MB
      return std::min(total / 200, size_t{64} * 1024 * 1024);
    }();

    auto const max_size = [&initial_size]() -> size_t {
      if (auto const env_val = getenv("LIBCUDF_PINNED_POOL_MAX_SIZE"); env_val != nullptr) {
        return std::atol(env_val);
      }
      return initial_size * 16;
    }();

    return pinned_pool_with_fallback_memory_resource{initial_size, max_size};
  }();

  static rmm::host_device_async_resource_ref mr_ref{mr};
  return mr_ref;
}

CUDF_EXPORT std::mutex& host_mr_mutex()
{
  static std::mutex map_lock;
  return map_lock;
}

// Must be called with the host_mr_mutex mutex held
CUDF_EXPORT rmm::host_device_async_resource_ref& make_host_mr(
  std::optional<pinned_mr_options> const& opts, bool* did_configure = nullptr)
{
  static rmm::host_device_async_resource_ref* mr_ref = nullptr;
  bool configured                                    = false;
  if (mr_ref == nullptr) {
    configured = true;
    mr_ref     = &make_default_pinned_mr(opts ? opts->pool_size : std::nullopt);
  }

  // If the user passed an out param to detect whether this call configured a resource
  // set the result
  if (did_configure != nullptr) { *did_configure = configured; }

  return *mr_ref;
}

// Must be called with the host_mr_mutex mutex held
CUDF_EXPORT rmm::host_device_async_resource_ref& host_mr()
{
  static rmm::host_device_async_resource_ref mr_ref = make_host_mr(std::nullopt);
  return mr_ref;
}

class new_delete_memory_resource {
 public:
  void* allocate_sync(std::size_t bytes, std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT)
  {
    try {
      return aligned_host_allocate(bytes, alignment);
    } catch (std::bad_alloc const& e) {
      CUDF_FAIL("Failed to allocate memory: " + std::string{e.what()}, rmm::out_of_memory);
    }
  }

  void* allocate([[maybe_unused]] cuda::stream_ref stream,
                 std::size_t bytes,
                 std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT)
  {
    return allocate_sync(bytes, alignment);
  }

  void deallocate_sync(void* ptr,
                       std::size_t bytes,
                       std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT) noexcept
  {
    aligned_host_deallocate(ptr, bytes, alignment);
  }

  void deallocate([[maybe_unused]] cuda::stream_ref stream,
                  void* ptr,
                  std::size_t bytes,
                  std::size_t alignment = rmm::CUDA_ALLOCATION_ALIGNMENT) noexcept
  {
    deallocate_sync(ptr, bytes, alignment);
  }

  bool operator==(new_delete_memory_resource const& other) const { return true; }

  bool operator!=(new_delete_memory_resource const& other) const { return !operator==(other); }

  // NOLINTBEGIN
  friend void get_property(new_delete_memory_resource const&, cuda::mr::host_accessible) noexcept {}
  // NOLINTEND
};

static_assert(cuda::mr::resource_with<new_delete_memory_resource, cuda::mr::host_accessible>,
              "Pageable pool mr must be accessible from the host");

}  // namespace

rmm::host_device_async_resource_ref set_pinned_memory_resource(
  rmm::host_device_async_resource_ref mr)
{
  std::scoped_lock lock{host_mr_mutex()};
  auto last_mr = host_mr();
  host_mr()    = mr;
  return last_mr;
}

rmm::host_device_async_resource_ref get_pinned_memory_resource()
{
  std::scoped_lock lock{host_mr_mutex()};
  return host_mr();
}

bool config_default_pinned_memory_resource(pinned_mr_options const& opts)
{
  std::scoped_lock lock{host_mr_mutex()};
  auto did_configure = false;
  make_host_mr(opts, &did_configure);
  return did_configure;
}

CUDF_EXPORT auto& kernel_pinned_copy_threshold()
{
  // use cudaMemcpyAsync for all pinned copies
  static std::atomic<size_t> threshold =
    cudf::detail::getenv_or("LIBCUDF_KERNEL_PINNED_COPY_THRESHOLD", 0);
  return threshold;
}

void set_kernel_pinned_copy_threshold(size_t threshold)
{
  kernel_pinned_copy_threshold() = threshold;
}

size_t get_kernel_pinned_copy_threshold() { return kernel_pinned_copy_threshold(); }

CUDF_EXPORT auto& allocate_host_as_pinned_threshold()
{
  // use pageable memory for all host allocations
  static std::atomic<size_t> threshold =
    cudf::detail::getenv_or("LIBCUDF_ALLOCATE_HOST_AS_PINNED_THRESHOLD", 0);
  return threshold;
}

void set_allocate_host_as_pinned_threshold(size_t threshold)
{
  allocate_host_as_pinned_threshold() = threshold;
}

size_t get_allocate_host_as_pinned_threshold() { return allocate_host_as_pinned_threshold(); }

namespace detail {

CUDF_EXPORT rmm::host_async_resource_ref get_pageable_memory_resource()
{
  static new_delete_memory_resource mr{};
  static rmm::host_async_resource_ref mr_ref{mr};
  return mr_ref;
}

}  // namespace detail

}  // namespace cudf
