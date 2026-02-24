#pragma once

#include <string>
#include <thread>

#include "mini_redis/config.hpp"

namespace mini_redis
{
  /*
    设计亮点：仅保留核心状态 —— 配置、线程、运行标记、复制偏移量，无冗余逻辑；
    核心思想：用独立线程处理主从同步，避免阻塞 Mini-Redis 主线程的事件循环。
  */

  class ReplicaClient
  {
  public:
    explicit ReplicaClient(const ServerConfig &cfg); // 接收主从配置
    ~ReplicaClient();
    void start();// 启动复制线程
    void stop(); // 停止复制线程

  private:
    void threadMain();// 复制主循环（核心）

  private:
    const ServerConfig &cfg_; // 主节点地址/端口等配置
    std::thread th_; // 复制独立线程（避免阻塞主线程）
    bool running_ = false; // 运行状态
    int64_t last_offset_ = 0; // 复制偏移量（断点续传关键）
  };

} // namespace mini_redis
