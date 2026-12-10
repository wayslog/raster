// Minimal thread-safe `tbb::concurrent_queue<T>` shim used ONLY on macOS when
// Intel TBB is not installed, allowing unmodified upstream `FASTER/cc` (`f2.h`)
// to compile and run cross-language interop tests locally on macOS.
#pragma once

#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>

namespace tbb {

template <typename T>
class concurrent_queue {
 public:
  concurrent_queue() = default;

  void push(const T& value) {
    std::lock_guard<std::mutex> lock(mu_);
    q_.push_back(value);
  }

  void push(T&& value) {
    std::lock_guard<std::mutex> lock(mu_);
    q_.push_back(std::move(value));
  }

  bool try_pop(T& out) {
    std::lock_guard<std::mutex> lock(mu_);
    if (q_.empty()) {
      return false;
    }
    out = std::move(q_.front());
    q_.pop_front();
    return true;
  }

  bool empty() const {
    std::lock_guard<std::mutex> lock(mu_);
    return q_.empty();
  }

  size_t unsafe_size() const {
    std::lock_guard<std::mutex> lock(mu_);
    return q_.size();
  }

  void clear() {
    std::lock_guard<std::mutex> lock(mu_);
    q_.clear();
  }

 private:
  mutable std::mutex mu_;
  std::deque<T> q_;
};

}  // namespace tbb
