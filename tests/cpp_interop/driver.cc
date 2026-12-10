// Cross-language binary compatibility test driver against unmodified upstream
// C++ FASTER (`FasterKv` single-tier fixed/varlen and `F2Kv` multi-tier).
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#ifdef __APPLE__
// Apple libc's `::aligned_alloc` returns `nullptr` when `size % alignment != 0`,
// whereas Linux glibc permits non-multiple sizes (used by upstream C++ FASTER).
extern "C" void* aligned_alloc(size_t alignment, size_t size) {
  void* ptr = nullptr;
  size_t eff_align = alignment < sizeof(void*) ? sizeof(void*) : alignment;
  size_t eff_size = size == 0 ? eff_align : ((size + eff_align - 1) & ~(eff_align - 1));
  if (::posix_memalign(&ptr, eff_align, eff_size) != 0) {
    return nullptr;
  }
  return ptr;
}
#endif

#include "core/f2.h"
#include "core/faster.h"
#include "device/file_system_disk.h"

using namespace FASTER::core;

namespace {

void require(bool cond, const char* msg) {
  if (!cond) {
    std::fprintf(stderr, "cpp_interop driver check failed: %s\n", msg);
    std::exit(1);
  }
}

#ifdef __APPLE__
class PosixAsyncFile;

class PosixIoHandler {
 public:
  using async_file_t = PosixAsyncFile;

  struct CompletionItem {
    IAsyncContext* context;
    AsyncIOCallback callback;
    Status status;
    size_t bytes;
  };

  PosixIoHandler() = default;
  explicit PosixIoHandler(size_t /*max_threads*/) {}
  PosixIoHandler(PosixIoHandler&& other) noexcept {
    std::lock_guard<std::mutex> lock(other.mu_);
    queue_ = std::move(other.queue_);
  }

  void Enqueue(CompletionItem item) {
    std::lock_guard<std::mutex> lock(mu_);
    queue_.push_back(item);
  }

  bool TryComplete() {
    CompletionItem item{};
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (queue_.empty()) {
        return false;
      }
      item = queue_.front();
      queue_.pop_front();
    }
    item.callback(item.context, item.status, item.bytes);
    return true;
  }

 private:
  std::mutex mu_;
  std::deque<CompletionItem> queue_;
};

class PosixAsyncFile {
 public:
  PosixAsyncFile() = default;
  explicit PosixAsyncFile(const std::string& filename) : filename_(filename) {}

  ~PosixAsyncFile() {
    if (owner_ && fd_ >= 0) {
      ::close(fd_);
    }
  }

  PosixAsyncFile(const PosixAsyncFile&) = delete;
  PosixAsyncFile& operator=(const PosixAsyncFile&) = delete;

  PosixAsyncFile(PosixAsyncFile&& other) noexcept
      : fd_(other.fd_),
        filename_(std::move(other.filename_)),
        owner_(other.owner_),
        handler_(other.handler_) {
    other.fd_ = -1;
    other.owner_ = false;
    other.handler_ = nullptr;
  }

  PosixAsyncFile& operator=(PosixAsyncFile&& other) noexcept {
    if (this != &other) {
      if (owner_ && fd_ >= 0) {
        ::close(fd_);
      }
      fd_ = other.fd_;
      filename_ = std::move(other.filename_);
      owner_ = other.owner_;
      handler_ = other.handler_;
      other.fd_ = -1;
      other.owner_ = false;
      other.handler_ = nullptr;
    }
    return *this;
  }

  Status Open(FASTER::environment::FileCreateDisposition disposition,
              const FASTER::environment::FileOptions& /*options*/,
              PosixIoHandler* handler,
              bool* exists = nullptr) {
    int flags = O_RDWR;
    switch (disposition) {
      case FASTER::environment::FileCreateDisposition::CreateOrTruncate:
        flags |= O_CREAT | O_TRUNC;
        break;
      case FASTER::environment::FileCreateDisposition::OpenOrCreate:
        flags |= O_CREAT;
        break;
      case FASTER::environment::FileCreateDisposition::OpenExisting:
        break;
    }
    fd_ = ::open(filename_.c_str(), flags, S_IRUSR | S_IWUSR);
    if (exists) {
      *exists = (fd_ >= 0);
    }
    if (fd_ < 0) {
      if (exists && errno == ENOENT) {
        return Status::Ok;
      }
      return Status::IOError;
    }
    owner_ = true;
    handler_ = handler;
    return Status::Ok;
  }

  Status Close() {
    if (fd_ >= 0) {
      int r = ::close(fd_);
      fd_ = -1;
      owner_ = false;
      if (r != 0) {
        return Status::IOError;
      }
    }
    return Status::Ok;
  }

  Status Delete() {
    if (::unlink(filename_.c_str()) != 0 && errno != ENOENT) {
      return Status::IOError;
    }
    return Status::Ok;
  }

  size_t device_alignment() const { return 512; }

  Status Read(size_t offset,
              uint32_t length,
              uint8_t* buffer,
              IAsyncContext& context,
              AsyncIOCallback callback) const {
    IAsyncContext* copy = nullptr;
    Status st = context.DeepCopy(copy);
    if (st != Status::Ok) return st;

    size_t done = 0;
    while (done < length) {
      ssize_t n = ::pread(fd_, buffer + done, length - done, static_cast<off_t>(offset + done));
      if (n < 0) {
        if (errno == EINTR) continue;
        handler_->Enqueue({copy, callback, Status::IOError, 0});
        return Status::Ok;
      }
      if (n == 0) {
        break;
      }
      done += static_cast<size_t>(n);
    }
    handler_->Enqueue({copy, callback, Status::Ok, done});
    return Status::Ok;
  }

  Status Write(size_t offset,
               uint32_t length,
               const uint8_t* buffer,
               IAsyncContext& context,
               AsyncIOCallback callback) {
    IAsyncContext* copy = nullptr;
    Status st = context.DeepCopy(copy);
    if (st != Status::Ok) return st;

    size_t done = 0;
    while (done < length) {
      ssize_t n = ::pwrite(fd_, buffer + done, length - done, static_cast<off_t>(offset + done));
      if (n < 0) {
        if (errno == EINTR) continue;
        handler_->Enqueue({copy, callback, Status::IOError, 0});
        return Status::Ok;
      }
      done += static_cast<size_t>(n);
    }
    handler_->Enqueue({copy, callback, Status::Ok, done});
    return Status::Ok;
  }

 private:
  int fd_ = -1;
  std::string filename_;
  bool owner_ = false;
  PosixIoHandler* handler_ = nullptr;
};

using IoHandler = PosixIoHandler;
#else
using IoHandler = FASTER::environment::QueueIoHandler;
#endif

using BaseDisk = FASTER::device::FileSystemDisk<IoHandler, 1_GiB>;

class Disk : public BaseDisk {
 public:
  Disk(const std::string& path, LightEpoch& epoch, const std::string& config = "")
      : BaseDisk(path, epoch, config, false, /*unbuffered=*/false) {}
};

// ---------------------------------------------------------------------------
// 1. Fixed-size u64 Key & Value (matching Rust `u64` / `AtomicU64`)
// ---------------------------------------------------------------------------

struct U64Key {
  uint64_t key;
  static constexpr uint32_t size() { return sizeof(U64Key); }
  KeyHash GetHash() const { return KeyHash{Utility::FasterHash::compute(key)}; }
  bool operator==(const U64Key& other) const { return key == other.key; }
  bool operator!=(const U64Key& other) const { return key != other.key; }
};

struct U64Value {
  union {
    uint64_t value;
    std::atomic<uint64_t> atomic_value;
  };
  static constexpr uint32_t size() { return sizeof(U64Value); }
};

struct U64Completion {
  Status status = Status::Pending;
  uint64_t value = 0;
};

class U64Context : public IAsyncContext {
 public:
  using key_t = U64Key;
  using value_t = U64Value;

  U64Key key_;
  uint64_t input_;
  uint64_t output_ = 0;
  U64Completion* completion_ = nullptr;

  U64Context(uint64_t k, uint64_t in, U64Completion* comp = nullptr)
      : key_{k}, input_(in), completion_(comp) {}

  const U64Key& key() const { return key_; }
  static constexpr uint32_t value_size() { return sizeof(U64Value); }
  static constexpr uint32_t value_size(const U64Value&) { return sizeof(U64Value); }

  void Get(const U64Value& v) { output_ = v.value; }
  void GetAtomic(const U64Value& v) { output_ = v.atomic_value.load(); }

  void Put(U64Value& v) { v.value = input_; }
  bool PutAtomic(U64Value& v) {
    v.atomic_value.store(input_);
    return true;
  }

  void RmwInitial(U64Value& v) { v.value = input_; }
  void RmwCopy(const U64Value& old_v, U64Value& new_v) { new_v.value = old_v.value + input_; }
  bool RmwAtomic(U64Value& v) {
    v.atomic_value.fetch_add(input_);
    return true;
  }

 protected:
  Status DeepCopy_Internal(IAsyncContext*& copy) final {
    return IAsyncContext::DeepCopy_Internal(*this, copy);
  }
};

static void u64_async_cb(IAsyncContext* ctxt, Status result) {
  CallbackContext<U64Context> context{ctxt};
  if (context->completion_) {
    context->completion_->status = result;
    context->completion_->value = context->output_;
  }
}

// Deterministic collision keys in bucket 7 for `table_size` (identical in Rust & C++).
std::vector<uint64_t> bucket7_collision_keys(uint64_t table_size, size_t count) {
  std::vector<uint64_t> out;
  out.reserve(count);
  for (uint64_t cand = 1'000'000; out.size() < count; ++cand) {
    if ((Utility::FasterHash::compute(cand) & (table_size - 1)) == 7) {
      out.push_back(cand);
    }
  }
  return out;
}

template <typename Store>
void kv_upsert(Store& store, uint64_t k, uint64_t v, uint64_t& serial) {
  U64Completion comp;
  U64Context ctx{k, v, &comp};
  Status st = store.Upsert(ctx, u64_async_cb, ++serial);
  if (st == Status::Pending) {
    store.CompletePending(true);
    st = comp.status;
  }
  require(st == Status::Ok, "Upsert failed");
}

template <typename Store>
void kv_rmw(Store& store, uint64_t k, uint64_t delta, uint64_t& serial) {
  U64Completion comp;
  U64Context ctx{k, delta, &comp};
  Status st = store.Rmw(ctx, u64_async_cb, ++serial);
  if (st == Status::Pending) {
    store.CompletePending(true);
    st = comp.status;
  }
  require(st == Status::Ok, "Rmw failed");
}

template <typename Store>
void kv_delete(Store& store, uint64_t k, uint64_t& serial) {
  U64Completion comp;
  U64Context ctx{k, 0, &comp};
  Status st = store.Delete(ctx, u64_async_cb, ++serial);
  if (st == Status::Pending) {
    store.CompletePending(true);
    st = comp.status;
  }
  require(st == Status::Ok || st == Status::NotFound, "Delete failed");
}

template <typename Store>
std::pair<Status, uint64_t> kv_read(Store& store, uint64_t k, uint64_t& serial) {
  U64Completion comp;
  U64Context ctx{k, 0, &comp};
  Status st = store.Read(ctx, u64_async_cb, ++serial);
  if (st == Status::Pending) {
    store.CompletePending(true);
    return {comp.status, comp.value};
  }
  return {st, ctx.output_};
}

// ---------------------------------------------------------------------------
// 2. Variable-length SpanKey & SpanValue (matching Rust `SpanByteKey` & `SpanByte`)
// ---------------------------------------------------------------------------

class SpanKey {
 public:
  uint32_t len_;

  static uint32_t size(uint32_t byte_len) {
    return static_cast<uint32_t>(sizeof(uint32_t) + byte_len);
  }
  static void Create(SpanKey* dst, uint32_t byte_len, const uint8_t* data) {
    dst->len_ = byte_len;
    if (byte_len > 0) {
      std::memcpy(dst->buffer(), data, byte_len);
    }
  }
  uint32_t size() const { return size(len_); }
  const uint8_t* buffer() const { return reinterpret_cast<const uint8_t*>(this + 1); }
  uint8_t* buffer() { return reinterpret_cast<uint8_t*>(this + 1); }

  KeyHash GetHash() const { return KeyHash{Utility::FasterHash::compute(buffer(), len_)}; }
  bool operator==(const SpanKey& other) const {
    return len_ == other.len_ && (len_ == 0 || std::memcmp(buffer(), other.buffer(), len_) == 0);
  }
  bool operator!=(const SpanKey& other) const { return !(*this == other); }
};

class ShallowSpanKey {
 public:
  const uint8_t* data_;
  uint32_t len_;

  ShallowSpanKey(const uint8_t* data, uint32_t len) : data_(data), len_(len) {}
  uint32_t size() const { return SpanKey::size(len_); }
  KeyHash GetHash() const { return KeyHash{Utility::FasterHash::compute(data_, len_)}; }
  void write_deep_key_at(SpanKey* dst) const { SpanKey::Create(dst, len_, data_); }
  bool operator==(const SpanKey& other) const {
    return len_ == other.len_ && (len_ == 0 || std::memcmp(data_, other.buffer(), len_) == 0);
  }
  bool operator!=(const SpanKey& other) const { return !(*this == other); }
};

class SpanValue {
 public:
  uint32_t len_;

  uint32_t size() const { return static_cast<uint32_t>(sizeof(uint32_t) + len_); }
  const uint8_t* buffer() const { return reinterpret_cast<const uint8_t*>(this + 1); }
  uint8_t* buffer() { return reinterpret_cast<uint8_t*>(this + 1); }
};

struct VarCompletion {
  Status status = Status::Pending;
  std::string value;
};

class VarContext : public IAsyncContext {
 public:
  using key_t = SpanKey;
  using value_t = SpanValue;

  std::string key_buf_;
  std::string val_buf_;
  ShallowSpanKey shallow_key_;
  VarCompletion* completion_;

  VarContext(std::string k, std::string v, VarCompletion* comp)
      : key_buf_(std::move(k)),
        val_buf_(std::move(v)),
        shallow_key_(reinterpret_cast<const uint8_t*>(key_buf_.data()),
                     static_cast<uint32_t>(key_buf_.size())),
        completion_(comp) {}

  VarContext(const VarContext& other)
      : key_buf_(other.key_buf_),
        val_buf_(other.val_buf_),
        shallow_key_(reinterpret_cast<const uint8_t*>(key_buf_.data()),
                     static_cast<uint32_t>(key_buf_.size())),
        completion_(other.completion_) {}

  const ShallowSpanKey& key() const { return shallow_key_; }

  uint32_t value_size() const {
    return static_cast<uint32_t>(sizeof(uint32_t) + val_buf_.size());
  }

  void Get(const SpanValue& v) {
    completion_->value.assign(reinterpret_cast<const char*>(v.buffer()), v.len_);
  }
  void GetAtomic(const SpanValue& v) { Get(v); }

  void Put(SpanValue& v) {
    v.len_ = static_cast<uint32_t>(val_buf_.size());
    if (!val_buf_.empty()) {
      std::memcpy(v.buffer(), val_buf_.data(), val_buf_.size());
    }
  }
  bool PutAtomic(SpanValue&) { return false; }

 protected:
  Status DeepCopy_Internal(IAsyncContext*& copy) final {
    return IAsyncContext::DeepCopy_Internal(*this, copy);
  }
};

static void var_async_cb(IAsyncContext* ctxt, Status result) {
  CallbackContext<VarContext> context{ctxt};
  context->completion_->status = result;
}

std::string make_var_key(uint64_t k) {
  return "varlen-key-" + std::to_string(k) + "-" + std::string(k % 37, static_cast<char>('a' + (k % 26)));
}

std::string make_var_val(uint64_t k, uint64_t tag) {
  size_t extra = (k * 13 + tag) % 240;
  return "val:" + std::to_string(k) + ":" + std::to_string(tag) + ":" +
         std::string(extra, static_cast<char>('A' + (k % 26)));
}

// ---------------------------------------------------------------------------
// Subcommands
// ---------------------------------------------------------------------------

static std::atomic<bool> g_ckpt_done{false};
static std::atomic<Status> g_ckpt_status{Status::Pending};
static std::atomic<uint64_t> g_ckpt_serial{0};

static void ckpt_log_cb(Status st, uint64_t psn) {
  g_ckpt_status.store(st);
  g_ckpt_serial.store(psn);
  g_ckpt_done.store(true);
}

template <typename Store>
Guid run_single_checkpoint(Store& store) {
  g_ckpt_done.store(false);
  g_ckpt_status.store(Status::Pending);
  g_ckpt_serial.store(0);
  Guid token;
  require(store.Checkpoint(nullptr, ckpt_log_cb, token), "FasterKv::Checkpoint start failed");
  while (!g_ckpt_done.load()) {
    store.CompletePending(false);
    store.Refresh();
    std::this_thread::yield();
  }
  store.CompletePending(true);
  require(g_ckpt_status.load() == Status::Ok, "FasterKv::Checkpoint status != Ok");
  return token;
}

template <typename F2Store>
Guid run_f2_checkpoint(F2Store& store) {
  g_ckpt_done.store(false);
  g_ckpt_status.store(Status::Pending);
  g_ckpt_serial.store(0);
  Guid token;
  require(store.Checkpoint(ckpt_log_cb, token, /*lazy=*/false), "F2Kv::Checkpoint start failed");
  while (!g_ckpt_done.load()) {
    store.CompletePending(false);
    store.Refresh();
    std::this_thread::yield();
  }
  require(g_ckpt_status.load() == Status::Ok, "F2Kv::Checkpoint status != Ok");
  return token;
}

void cmd_single_fixed_create(const std::string& dir, uint64_t table_size) {
  using Store = FasterKv<U64Key, U64Value, Disk>;
  std::filesystem::create_directories(dir);
  Store store{table_size, 256_MiB, dir, 0.5};

  Guid session_guid = store.StartSession();
  uint64_t serial = 0;

  // 1. Base keys 0..1000 => k * 17 + 3.
  for (uint64_t k = 0; k < 1000; ++k) {
    kv_upsert(store, k, k * 17 + 3, serial);
  }
  // 2. RMW keys 0..50 (+1000).
  for (uint64_t k = 0; k < 50; ++k) {
    kv_rmw(store, k, 1000, serial);
  }
  // 3. Delete keys 100..130 (tombstones).
  for (uint64_t k = 100; k < 130; ++k) {
    kv_delete(store, k, serial);
  }
  // 4. Overflow chain in bucket 7 (20 colliding keys -> 2+ overflow buckets in ofb.dat).
  auto collisions = bucket7_collision_keys(table_size, 20);
  for (size_t i = 0; i < collisions.size(); ++i) {
    kv_upsert(store, collisions[i], 900'000 + i, serial);
  }

  Guid token = run_single_checkpoint(store);
  require(g_ckpt_serial.load() == serial, "persisted serial mismatch");
  store.StopSession();
  std::cout << token.ToString() << " " << session_guid.ToString() << " " << serial << std::endl;
}

// Recovers a Rust-checkpointed single-tier `FasterKv`, continues `session_guid`,
// verifies Rust's mutations, performs a new round of C++ mutations, and checkpoints!
void cmd_single_fixed_recover_mutate(const std::string& dir,
                                     uint64_t table_size,
                                     const std::string& in_token_str,
                                     const std::string& guid_str,
                                     uint64_t expected_serial) {
  using Store = FasterKv<U64Key, U64Value, Disk>;
  Store store{table_size, 256_MiB, dir, 0.5};

  Guid in_token = Guid::Parse(in_token_str);
  Guid expected_guid = Guid::Parse(guid_str);
  uint32_t version = 0;
  std::vector<Guid> session_ids;
  require(store.Recover(in_token, in_token, version, session_ids) == Status::Ok,
          "FasterKv::Recover failed on Rust checkpoint");
  require(std::find(session_ids.begin(), session_ids.end(), expected_guid) != session_ids.end(),
          "expected session GUID missing in recovered session_ids");

  uint64_t serial = store.ContinueSession(expected_guid);
  require(serial == expected_serial, "FasterKv::ContinueSession serial mismatch");

  // Verify dataset after Rust round:
  // - keys 0..50: (k * 17 + 3) + 1000 (C++) + 2000 (Rust RMW)
  // - keys 50..100: k * 17 + 3
  // - keys 100..130: deleted by C++, re-inserted for 100..110 by Rust => k * 100
  // - keys 130..150: deleted by Rust => NotFound
  // - keys 150..1000: k * 17 + 3
  // - keys 2000..2200: inserted by Rust => k * 31 + 7
  // - bucket 7 collision keys 0..20: 900'000 + i + 55 (Rust RMW +55)
  uint64_t read_serial = serial;
  for (uint64_t k = 0; k < 1000; ++k) {
    auto [st, val] = kv_read(store, k, read_serial);
    if (k < 50) {
      require(st == Status::Ok && val == k * 17 + 3 + 3000, "key 0..50 mismatch");
    } else if (k >= 100 && k < 110) {
      require(st == Status::Ok && val == k * 100, "re-inserted key 100..110 mismatch");
    } else if ((k >= 110 && k < 150)) {
      require(st == Status::NotFound, "deleted key 110..150 unexpectedly found");
    } else {
      require(st == Status::Ok && val == k * 17 + 3, "base key mismatch");
    }
  }
  for (uint64_t k = 2000; k < 2200; ++k) {
    auto [st, val] = kv_read(store, k, read_serial);
    require(st == Status::Ok && val == k * 31 + 7, "Rust-inserted key 2000..2200 mismatch");
  }
  auto collisions = bucket7_collision_keys(table_size, 20);
  for (size_t i = 0; i < collisions.size(); ++i) {
    auto [st, val] = kv_read(store, collisions[i], read_serial);
    require(st == Status::Ok && val == 900'000 + i + 55, "collision chain key mismatch");
  }
  serial = read_serial;

  // Mutate in C++ before handing back to Rust:
  // - RMW keys 2000..2050 (+500)
  // - Delete keys 2050..2070
  // - Insert keys 3000..3100 => k * 41 + 9
  for (uint64_t k = 2000; k < 2050; ++k) {
    kv_rmw(store, k, 500, serial);
  }
  for (uint64_t k = 2050; k < 2070; ++k) {
    kv_delete(store, k, serial);
  }
  for (uint64_t k = 3000; k < 3100; ++k) {
    kv_upsert(store, k, k * 41 + 9, serial);
  }

  Guid out_token = run_single_checkpoint(store);
  require(g_ckpt_serial.load() == serial, "C++ persisted serial mismatch");
  store.StopSession();
  std::cout << out_token.ToString() << " " << expected_guid.ToString() << " " << serial << std::endl;
}

// Recovers a Rust-created variable-length `FasterKv<SpanByteKey, SpanByte>`,
// verifies all variable-length records and tombstones, mutates in C++, and checkpoints!
void cmd_single_varlen_recover_mutate(const std::string& dir,
                                      uint64_t table_size,
                                      const std::string& in_token_str,
                                      const std::string& guid_str,
                                      uint64_t expected_serial) {
  using Store = FasterKv<SpanKey, SpanValue, Disk>;
  Store store{table_size, 256_MiB, dir, 0.5};

  Guid in_token = Guid::Parse(in_token_str);
  Guid expected_guid = Guid::Parse(guid_str);
  uint32_t version = 0;
  std::vector<Guid> session_ids;
  require(store.Recover(in_token, in_token, version, session_ids) == Status::Ok,
          "Varlen FasterKv::Recover failed on Rust checkpoint");

  uint64_t serial = store.ContinueSession(expected_guid);
  require(serial == expected_serial, "Varlen ContinueSession serial mismatch");

  // Verify Rust-created varlen keys 0..300 (keys 50..70 deleted, key 0 has empty value "").
  for (uint64_t k = 0; k < 300; ++k) {
    VarCompletion comp;
    VarContext ctx{make_var_key(k), "", &comp};
    Status st = store.Read(ctx, var_async_cb, ++serial);
    if (st == Status::Pending) {
      store.CompletePending(true);
      st = comp.status;
    }
    if (k >= 50 && k < 70) {
      require(st == Status::NotFound, "varlen deleted key unexpectedly found");
    } else if (k == 0) {
      require(st == Status::Ok && comp.value.empty(), "varlen empty value mismatch");
    } else {
      require(st == Status::Ok && comp.value == make_var_val(k, 1), "varlen value mismatch");
    }
  }

  // Mutate in C++: overwrite keys 1..30 with tag=2 (different payload length!),
  // delete keys 70..80, insert keys 300..360 with tag=2.
  for (uint64_t k = 1; k < 30; ++k) {
    VarCompletion comp;
    VarContext ctx{make_var_key(k), make_var_val(k, 2), &comp};
    Status st = store.Upsert(ctx, var_async_cb, ++serial);
    if (st == Status::Pending) {
      store.CompletePending(true);
      st = comp.status;
    }
    require(st == Status::Ok, "varlen overwrite failed");
  }
  for (uint64_t k = 70; k < 80; ++k) {
    VarCompletion comp;
    VarContext ctx{make_var_key(k), "", &comp};
    Status st = store.Delete(ctx, var_async_cb, ++serial);
    if (st == Status::Pending) {
      store.CompletePending(true);
      st = comp.status;
    }
    require(st == Status::Ok, "varlen delete failed");
  }
  for (uint64_t k = 300; k < 360; ++k) {
    VarCompletion comp;
    VarContext ctx{make_var_key(k), make_var_val(k, 2), &comp};
    Status st = store.Upsert(ctx, var_async_cb, ++serial);
    if (st == Status::Pending) {
      store.CompletePending(true);
      st = comp.status;
    }
    require(st == Status::Ok, "varlen insert failed");
  }

  Guid out_token = run_single_checkpoint(store);
  store.StopSession();
  std::cout << out_token.ToString() << " " << expected_guid.ToString() << " " << serial << std::endl;
}

std::unique_ptr<F2Kv<U64Key, U64Value, Disk>> open_f2_store(const std::string& hot_dir,
                                                            const std::string& cold_dir,
                                                            uint64_t hot_buckets,
                                                            uint64_t cold_buckets) {
  using Store = F2Kv<U64Key, U64Value, Disk>;
  std::filesystem::create_directories(hot_dir);
  std::filesystem::create_directories(cold_dir);
  auto policy = DEFAULT_F2_COMPACTION_CONFIG;
  policy.hot_store.enabled = false;
  policy.cold_store.enabled = false;
  typename Store::ColdIndexConfig cold_idx{cold_buckets, 256_MiB, 0.5};
  return std::make_unique<Store>(typename Store::HotIndexConfig{hot_buckets},
                                 256_MiB,
                                 hot_dir,
                                 cold_idx,
                                 256_MiB,
                                 cold_dir,
                                 0.5,
                                 0.5,
                                 DEFAULT_READ_CACHE_CONFIG,
                                 policy);
}

// Creates a multi-tier C++ `F2Kv` store, compacts keys 0..600 from hot -> cold
// (populating ColdStore + ColdIndex 320B chunks + 8-slot ColdLogIndexHashBucket),
// writes hot keys, shadows cold keys with hot updates/tombstones, and checkpoints!
void cmd_f2_create(const std::string& hot_dir,
                   const std::string& cold_dir,
                   uint64_t hot_buckets,
                   uint64_t cold_buckets) {
  auto owner = open_f2_store(hot_dir, cold_dir, hot_buckets, cold_buckets);
  auto& store = *owner;

  Guid session_guid = store.StartSession();
  uint64_t serial = 0;

  // Insert keys 0..600 into hot, then shift read-only & compact hot -> cold!
  for (uint64_t k = 0; k < 600; ++k) {
    kv_upsert(store, k, k * 10 + 1, serial);
  }
  Address ro = store.hot_store.hlog.ShiftReadOnlyToTail();
  while (store.hot_store.hlog.safe_read_only_address.load() < ro ||
         store.hot_store.hlog.flushed_until_address.load() < ro) {
    store.Refresh();
    store.CompletePending(false);
    std::this_thread::yield();
  }
  require(store.CompactHotLog(ro.control(), /*shift_begin_address=*/true, 1),
          "C++ F2Kv::CompactHotLog failed");

  // After migrating 0..600 to cold:
  // - Hot overwrite 0..40 => k * 100 + 7
  // - Cross-tier RMW 40..80 (+500 => k * 10 + 501)
  // - Hot delete shadowing cold 80..110 => NotFound
  // - Fresh hot-only keys 600..800 => k * 20 + 3
  for (uint64_t k = 0; k < 40; ++k) {
    kv_upsert(store, k, k * 100 + 7, serial);
  }
  for (uint64_t k = 40; k < 80; ++k) {
    kv_rmw(store, k, 500, serial);
  }
  for (uint64_t k = 80; k < 110; ++k) {
    kv_delete(store, k, serial);
  }
  for (uint64_t k = 600; k < 800; ++k) {
    kv_upsert(store, k, k * 20 + 3, serial);
  }

  Guid token = run_f2_checkpoint(store);
  store.StopSession();
  std::cout << token.ToString() << " " << session_guid.ToString() << " " << serial << std::endl;
}

// Opens a Rust-checkpointed `F2Kv` store in C++ `F2Kv`, calls `Recover(token)`
// and `ContinueSession(guid)`, verifies hot + cold + ColdIndex state, optionally
// mutates + compacts + checkpoints in C++, and prints the new token!
void cmd_f2_recover_mutate(const std::string& hot_dir,
                           const std::string& cold_dir,
                           uint64_t hot_buckets,
                           uint64_t cold_buckets,
                           const std::string& in_token_str,
                           const std::string& guid_str,
                           uint64_t expected_serial,
                           const std::string& mode) {
  auto owner = open_f2_store(hot_dir, cold_dir, hot_buckets, cold_buckets);
  auto& store = *owner;

  Guid in_token = Guid::Parse(in_token_str);
  Guid expected_guid = Guid::Parse(guid_str);
  uint32_t version = 0;
  std::vector<Guid> session_ids;
  require(store.Recover(in_token, version, session_ids) == Status::Ok,
          "C++ F2Kv::Recover failed on Rust F2 checkpoint");
  require(std::find(session_ids.begin(), session_ids.end(), expected_guid) != session_ids.end(),
          "expected session GUID missing in F2Kv::Recover");

  uint64_t serial = store.ContinueSession(expected_guid);
  require(serial == expected_serial, "C++ F2Kv::ContinueSession serial mismatch");

  if (mode == "verify-after-rust-round1") {
    // Verify state after C++ create -> Rust recover/mutate/compact_hot/checkpoint:
    // - 0..40: k * 100 + 7
    // - 40..80: k * 10 + 501
    // - 80..90: re-inserted by Rust => k * 1000
    // - 90..130: deleted (90..110 by C++, 110..130 by Rust) => NotFound
    // - 130..200: cross-tier RMW by Rust (+777 => k * 10 + 778)
    // - 200..600: k * 10 + 1 (in cold!)
    // - 600..800: k * 20 + 3 (compacted to cold by Rust!)
    // - 800..950: inserted into hot by Rust => k * 30 + 9
    for (uint64_t k = 0; k < 950; ++k) {
      auto [st, val] = kv_read(store, k, serial);
      if (k < 40) {
        require(st == Status::Ok && val == k * 100 + 7, "F2 key 0..40 mismatch");
      } else if (k < 80) {
        require(st == Status::Ok && val == k * 10 + 501, "F2 key 40..80 mismatch");
      } else if (k < 90) {
        require(st == Status::Ok && val == k * 1000, "F2 key 80..90 mismatch");
      } else if (k < 130) {
        require(st == Status::NotFound, "F2 deleted key 90..130 unexpectedly found");
      } else if (k < 200) {
        require(st == Status::Ok && val == k * 10 + 778, "F2 key 130..200 mismatch");
      } else if (k < 600) {
        require(st == Status::Ok && val == k * 10 + 1, "F2 key 200..600 mismatch");
      } else if (k < 800) {
        require(st == Status::Ok && val == k * 20 + 3, "F2 key 600..800 mismatch");
      } else {
        require(st == Status::Ok && val == k * 30 + 9, "F2 key 800..950 mismatch");
      }
    }
    store.StopSession();
    std::cout << in_token.ToString() << " " << expected_guid.ToString() << " " << serial << std::endl;
    return;
  }

  require(mode == "mutate-from-rust-origin", "unknown f2-recover-mutate mode");
  // Verify Rust-originated F2 dataset:
  // - 0..500: compacted to cold by Rust => k * 13 + 5 (except 50..70 deleted => NotFound,
  //           and 0..30 RMW +200 => k * 13 + 205)
  // - 500..700: in hot => k * 19 + 2
  for (uint64_t k = 0; k < 700; ++k) {
    auto [st, val] = kv_read(store, k, serial);
    if (k < 30) {
      require(st == Status::Ok && val == k * 13 + 205, "Rust-origin F2 0..30 mismatch");
    } else if (k >= 50 && k < 70) {
      require(st == Status::NotFound, "Rust-origin F2 deleted 50..70 found");
    } else if (k < 500) {
      require(st == Status::Ok && val == k * 13 + 5, "Rust-origin F2 cold 30..500 mismatch");
    } else {
      require(st == Status::Ok && val == k * 19 + 2, "Rust-origin F2 hot 500..700 mismatch");
    }
  }

  // Mutate & compact hot -> cold in C++, then checkpoint (without touching f2-checkpoints!):
  // - RMW cold keys 100..130 (+900 => k * 13 + 905)
  // - Delete cold keys 130..145
  // - Insert new keys 700..850 => k * 23 + 11
  for (uint64_t k = 100; k < 130; ++k) {
    kv_rmw(store, k, 900, serial);
  }
  for (uint64_t k = 130; k < 145; ++k) {
    kv_delete(store, k, serial);
  }
  for (uint64_t k = 700; k < 850; ++k) {
    kv_upsert(store, k, k * 23 + 11, serial);
  }
  Address ro = store.hot_store.hlog.ShiftReadOnlyToTail();
  while (store.hot_store.hlog.safe_read_only_address.load() < ro ||
         store.hot_store.hlog.flushed_until_address.load() < ro) {
    store.Refresh();
    store.CompletePending(false);
    std::this_thread::yield();
  }
  require(store.CompactHotLog(ro.control(), /*shift_begin_address=*/true, 1),
          "C++ F2Kv::CompactHotLog after Rust recovery failed");

  // Also add fresh hot keys 850..900 after compaction.
  for (uint64_t k = 850; k < 900; ++k) {
    kv_upsert(store, k, k * 29 + 4, serial);
  }

  Guid out_token = run_f2_checkpoint(store);
  store.StopSession();
  std::cout << out_token.ToString() << " " << expected_guid.ToString() << " " << serial << std::endl;
}

}  // namespace

int main(int argc, char** argv) {
  require(argc >= 2, "missing subcommand");
  std::string cmd = argv[1];
  if (cmd == "single-fixed-create") {
    require(argc == 4, "usage: single-fixed-create <dir> <table_size>");
    cmd_single_fixed_create(argv[2], std::stoull(argv[3]));
  } else if (cmd == "single-fixed-recover-mutate") {
    require(argc == 7,
            "usage: single-fixed-recover-mutate <dir> <table_size> <token> <guid> <serial>");
    cmd_single_fixed_recover_mutate(
        argv[2], std::stoull(argv[3]), argv[4], argv[5], std::stoull(argv[6]));
  } else if (cmd == "single-varlen-recover-mutate") {
    require(argc == 7,
            "usage: single-varlen-recover-mutate <dir> <table_size> <token> <guid> <serial>");
    cmd_single_varlen_recover_mutate(
        argv[2], std::stoull(argv[3]), argv[4], argv[5], std::stoull(argv[6]));
  } else if (cmd == "f2-create") {
    require(argc == 6, "usage: f2-create <hot_dir> <cold_dir> <hot_buckets> <cold_buckets>");
    cmd_f2_create(argv[2], argv[3], std::stoull(argv[4]), std::stoull(argv[5]));
  } else if (cmd == "f2-recover-mutate") {
    require(argc == 10,
            "usage: f2-recover-mutate <hot_dir> <cold_dir> <hot_buckets> <cold_buckets> "
            "<token> <guid> <serial> <mode>");
    cmd_f2_recover_mutate(argv[2],
                          argv[3],
                          std::stoull(argv[4]),
                          std::stoull(argv[5]),
                          argv[6],
                          argv[7],
                          std::stoull(argv[8]),
                          argv[9]);
  } else {
    require(false, "unknown subcommand");
  }
  return 0;
}
