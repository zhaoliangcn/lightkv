#ifndef LIGHTKV_ATOMIC_SHARED_PTR_H_
#define LIGHTKV_ATOMIC_SHARED_PTR_H_

#include <memory>
#include <mutex>
#include <utility>

namespace lightkv {

// Portable stand-in for std::atomic<std::shared_ptr<T>>. The std version needs
// GCC 11+ (libstdc++), which older toolchains reject at compile time. This
// wrapper only needs load/store with an optional memory-order argument, which
// is all the callers use. Contended fields (mem_/imm_) are swapped rarely;
// load() pins a reference count under a short lock, so a concurrent store can
// never leave a reader with a half-written control block.
template <typename T>
class AtomicSharedPtr {
 public:
  AtomicSharedPtr() = default;
  explicit AtomicSharedPtr(std::shared_ptr<T> v) : v_(std::move(v)) {}

  std::shared_ptr<T> load(std::memory_order = std::memory_order_seq_cst) const {
    std::lock_guard<std::mutex> lock(mu_);
    return v_;
  }

  void store(std::shared_ptr<T> v,
             std::memory_order = std::memory_order_seq_cst) {
    std::lock_guard<std::mutex> lock(mu_);
    v_ = std::move(v);
  }

 private:
  mutable std::mutex mu_;
  std::shared_ptr<T> v_;
};

}  // namespace lightkv

#endif  // LIGHTKV_ATOMIC_SHARED_PTR_H_
