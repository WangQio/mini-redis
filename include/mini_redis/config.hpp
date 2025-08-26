#pragma once

#include <string>

namespace mini_redis {

enum class AofMode { kNo, kEverySec, kAlways };

struct AofOptions {
  bool enabled = false;
  AofMode mode = AofMode::kEverySec;
  std::string dir = "./data";
  std::string filename = "appendonly.aof";
};

struct RdbOptions {
  bool enabled = true;
  std::string dir = "./data";
  std::string filename = "dump.rdb";
};

struct ReplicaOptions {
  bool enabled = false;
  std::string master_host = "";
  int master_port = 0;
};

struct ServerConfig {
  int port = 6379;
  std::string bind_address = "0.0.0.0";
  AofOptions aof;
  RdbOptions rdb;
  ReplicaOptions replica;
};

}  // namespace mini_redis


