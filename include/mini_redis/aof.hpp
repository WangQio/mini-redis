#pragma once

#include <atomic>
#include <optional>
#include <string>
#include <vector>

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
};

// helpers
std::string toRespArray(const std::vector<std::string>& parts);

}  // namespace mini_redis


