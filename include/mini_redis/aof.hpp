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

namespace mini_redis
{

  class KeyValueStore;

  class AofLogger
  {
  public:
    AofLogger();
    ~AofLogger();

    bool init(const AofOptions &opts, std::string &err);
    void shutdown();

    //将现有的AOF复制到存储中。成功时返回true。
    bool load(KeyValueStore &store, std::string &err);

    //附加RESP数组命令，如{“SET”、“k”、“v”}
    bool appendCommand(const std::vector<std::string> &parts);

    //直接附加原始RESP命令字节（如接收到的），避免重新序列化
    bool appendRaw(const std::string &raw_resp);

    bool isEnabled() const { return opts_.enabled; }
    AofMode mode() const { return opts_.mode; }
    std::string path() const;

    //触发后台AOF重写（BGREWRITEAOF）。如果已运行或AOF已禁用，则返回false。
    bool bgRewrite(KeyValueStore &store, std::string &err);

  private:
    int fd_ = -1;
    AofOptions opts_;
    std::atomic<bool> running_{false};
    int timer_fd_ = -1;   // 每秒触发一次的定时器（everysec模式）
    // async writer
    struct AofItem
    {
      std::string data; // 待写入的RESP格式命令字节
      int64_t seq; // 全局唯一序列号，跟踪写入/刷盘进度
    };
    std::thread writer_thread_;// 异步写线程
    std::mutex mtx_; // 队列互斥锁
    std::condition_variable cv_;// 队列非空通知
    std::condition_variable cv_commit_;
    std::deque<AofItem> queue_; // 待写命令队列（主线程生产，写线程消费）
    std::atomic<bool> stop_{false};
    size_t pending_bytes_ = 0;// 队列中待写字节数（监控用）
    std::chrono::steady_clock::time_point last_sync_tp_{std::chrono::steady_clock::now()};
    std::atomic<int64_t> seq_gen_{0}; // 序列号生成器（自增）
    int64_t last_synced_seq_ = 0;  // 最后刷盘成功的序列号（断点续刷）

    // BGREWRITEAOF state
    std::atomic<bool> rewriting_{false};
    std::thread rewriter_thread_;// 重写线程
    std::mutex incr_mtx_;  // 增量命令队列锁
    std::vector<std::string> incr_cmds_;// 重写过程中产生的新命令（避免丢失）

    // Pause writer to safely swap file descriptors
    std::atomic<bool> pause_writer_{false};
    std::mutex pause_mtx_;
    std::condition_variable cv_pause_;
    bool writer_is_paused_ = false;

    void writerLoop();
    void rewriterLoop(KeyValueStore *store);
  };

  // helpers
  std::string toRespArray(const std::vector<std::string> &parts);

} // namespace mini_redis
