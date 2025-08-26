#pragma once

#include <atomic>
#include <optional>
#include <string>
#include <vector>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <deque>
#include <chrono>

#include "mini_redis/config.hpp"

namespace mini_redis {

class KeyValueStore;

class AofLogger {
 public:
  AofLogger();
  ~AofLogger();

  bool init(const AofOptions& opts, std::string& err);
  void shutdown();

  // Replay existing AOF into store. Returns true on success.
  bool load(KeyValueStore& store, std::string& err);

  // Append a RESP array command like {"SET","k","v"}
  bool appendCommand(const std::vector<std::string>& parts);

  bool isEnabled() const { return opts_.enabled; }
  AofMode mode() const { return opts_.mode; }
  std::string path() const;

 private:
  int fd_ = -1;
  AofOptions opts_;
  std::atomic<bool> running_{false};
  int timer_fd_ = -1;  // used for everysec fsync

  // async writer
  struct AofItem { std::string data; long long seq; };
  std::thread writer_thread_;
  std::mutex mtx_;
  std::condition_variable cv_;
  std::condition_variable cv_commit_;
  std::deque<AofItem> queue_;
  std::atomic<bool> stop_{false};
  size_t pending_bytes_ = 0;
  std::chrono::steady_clock::time_point last_sync_tp_{std::chrono::steady_clock::now()};
  std::atomic<long long> seq_gen_{0};
  long long last_synced_seq_ = 0;

  void writerLoop();
};

// helpers
std::string toRespArray(const std::vector<std::string>& parts);

}  // namespace mini_redis


