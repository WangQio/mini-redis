#include "mini_redis/aof.hpp"

#include "mini_redis/kv.hpp"
#include "mini_redis/log.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <filesystem>
#include <optional>
#include <sys/uio.h>
#include <sys/stat.h>
#include <errno.h>


namespace mini_redis
{

  static std::string joinPath(const std::string &dir, const std::string &file)
  {
    if (dir.empty())
      return file;
    if (dir.back() == '/')
      return dir + file;
    return dir + "/" + file;
  }

  static bool writeAllFD(int fd, const char *data, size_t len)
  {
    size_t off = 0;
    while (off < len)
    {
      ssize_t w = ::write(fd, data + off, len - off);
      if (w > 0)
      {
        off += static_cast<size_t>(w);
        continue;
      }
      if (w < 0 && (errno == EINTR || errno == EAGAIN))
      {
        continue;
      }
      return false;
    }
    return true;
  }

  std::string toRespArray(const std::vector<std::string> &parts)
  {
    std::string out;
    out.reserve(16 * parts.size());
    out.append("*").append(std::to_string(parts.size())).append("\r\n");
    for (const auto &p : parts)
    {
      out.append("$").append(std::to_string(p.size())).append("\r\n");
      out.append(p).append("\r\n");
    }
    return out;
  }

  std::optional<AofMode> parseAofMode(const std::string &s)
  {
    if (s == "no")
      return AofMode::kNo;
    if (s == "everysec")
      return AofMode::kEverySec;
    if (s == "always")
      return AofMode::kAlways;
    return std::nullopt;
  }

  AofLogger::AofLogger() = default;
  AofLogger::~AofLogger() { shutdown(); }

  std::string AofLogger::path() const { return joinPath(opts_.dir, opts_.filename); }

  bool AofLogger::init(const AofOptions &opts, std::string &err)
  {
    opts_ = opts;
    if (!opts_.enabled)
      return true;
    std::error_code ec;
    std::filesystem::create_directories(opts_.dir, ec);
    if (ec)
    {
      err = "mkdir failed: " + opts_.dir;
      return false;
    }
    fd_ = ::open(path().c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
    if (fd_ < 0)
    {
      err = "open AOF failed: " + path();
      return false;
    }
    // 预分配，降低元数据更新成本
#ifdef __linux__
    if (opts_.prealloc_bytes > 0)
    {
      posix_fallocate(fd_, 0, static_cast<off_t>(opts_.prealloc_bytes));
    }
#endif
    running_.store(true);
    stop_.store(false);
    writer_thread_ = std::thread(&AofLogger::writerLoop, this);
    return true;
  }

  void AofLogger::shutdown()
  {
    running_.store(false);
    stop_.store(true);
    cv_.notify_all();
    if (writer_thread_.joinable())
      writer_thread_.join();
    if (fd_ >= 0)
    {
      ::fdatasync(fd_);
      ::close(fd_);
      fd_ = -1;
    }
  }

  bool AofLogger::appendCommand(const std::vector<std::string> &parts)
  {
    if (!opts_.enabled || fd_ < 0)
      return true;
    std::string line = toRespArray(parts);
    std::string line_copy;
    bool need_incr = rewriting_.load();
    if (need_incr)
      line_copy = line; // 复制一份用于增量缓冲
    int64_t my_seq = 0;
    {
      std::lock_guard<std::mutex> lg(mtx_);
      pending_bytes_ += line.size();
      my_seq = ++seq_gen_;
      queue_.push_back(AofItem{std::move(line), my_seq});
    }
    if (need_incr)
    {
      std::lock_guard<std::mutex> lk(incr_mtx_);
      incr_cmds_.emplace_back(std::move(line_copy));
    }
    cv_.notify_one();
    if (opts_.mode == AofMode::kAlways)
    {
      std::unique_lock<std::mutex> lk(mtx_);
      cv_commit_.wait(lk, [&]
                      { return last_synced_seq_ >= my_seq || stop_.load(); });
    }
    return true;
  }

  bool AofLogger::appendRaw(const std::string &raw_resp)
  {
    if (!opts_.enabled || fd_ < 0)
      return true;
    std::string line_copy;
    bool need_incr = rewriting_.load();
    if (need_incr)
      line_copy = raw_resp; // 复制用于增量缓冲
    int64_t my_seq = 0;
    {
      std::lock_guard<std::mutex> lg(mtx_);
      pending_bytes_ += raw_resp.size();
      my_seq = ++seq_gen_;
      queue_.push_back(AofItem{std::string(raw_resp), my_seq});
    }
    if (need_incr)
    {
      std::lock_guard<std::mutex> lk(incr_mtx_);
      incr_cmds_.emplace_back(std::move(line_copy));
    }
    cv_.notify_one();
    if (opts_.mode == AofMode::kAlways)
    {
      std::unique_lock<std::mutex> lk(mtx_);
      cv_commit_.wait(lk, [&]
                      { return last_synced_seq_ >= my_seq || stop_.load(); });
    }
    return true;
  }

  bool AofLogger::load(KeyValueStore &store, std::string &err)
  {
    if (!opts_.enabled)
      return true;
    int rfd = ::open(path().c_str(), O_RDONLY);
    if (rfd < 0)
    {
      // not fatal if file does not exist
      return true;
    }
    std::string buf;
    buf.resize(1 << 20);
    std::string data;
    while (true)
    {
      ssize_t r = ::read(rfd, buf.data(), buf.size());
      if (r < 0)
      {
        err = "read AOF failed";
        ::close(rfd);
        return false;
      }
      if (r == 0)
        break;
      data.append(buf.data(), static_cast<size_t>(r));
    }
    ::close(rfd);
    // very simple replay: parse by lines; expect only SET/DEL/EXPIRE subset
    // For robustness, reuse RespParser (not included here to avoid dependency circle). Minimal parse:
    size_t pos = 0;
    auto readLine = [&](std::string &out) -> bool
    {
    size_t e = data.find("\r\n", pos);
    if (e == std::string::npos) return false;
    out.assign(data.data() + pos, e - pos); pos = e + 2; return true; };
    while (pos < data.size())
    {
      if (data[pos++] != '*')
        break;
      std::string line;
      if (!readLine(line))
        break;
      int n = std::stoi(line);
      std::vector<std::string> parts;
      parts.reserve(n);
      for (int i = 0; i < n; ++i)
      {
        if (data[pos++] != '$')
        {
          err = "bad bulk";
          return false;
        }
        if (!readLine(line))
        {
          err = "bad bulk len";
          return false;
        }
        int len = std::stoi(line);
        if (pos + static_cast<size_t>(len) + 2 > data.size())
        {
          err = "trunc";
          return false;
        }
        parts.emplace_back(data.data() + pos, static_cast<size_t>(len));
        pos += static_cast<size_t>(len) + 2; // skip CRLF
      }
      if (parts.empty())
        continue;
      std::string cmd;
      cmd.reserve(parts[0].size());
      for (char c : parts[0])
        cmd.push_back(static_cast<char>(::toupper(c)));
      if (cmd == "SET" && parts.size() == 3)
      {
        store.set(parts[1], parts[2]);
      }
      else if (cmd == "DEL" && parts.size() >= 2)
      {
        std::vector<std::string> keys(parts.begin() + 1, parts.end());
        store.del(keys);
      }
      else if (cmd == "EXPIRE" && parts.size() == 3)
      {
        int64_t sec = std::stoll(parts[2]);
        store.expire(parts[1], sec);
      }
    }
    return true;
  }

} // namespace mini_redis

namespace mini_redis
{

  void AofLogger::writerLoop()
  {
    /*
    核心设计：“批量写” 是 AOF 高性能的关键 ——Redis 原生也采用 “批量写缓冲区”，避免每次写命令都调用 write（系统调用开销大）；
    参数意义：
    kBatchBytes：累计 64KB 数据才写入，平衡 “延迟” 和 “系统调用次数”；
    kWaitNs：队列空时等待 1ms，避免线程空转消耗 CPU。
    */
    // 批量写的阈值：默认64KB，达到阈值才写入，减少系统调用
    const size_t kBatchBytes = opts_.batch_bytes > 0 ? opts_.batch_bytes : (64 * 1024);
    // 最多组装64个iovec，避免栈溢出
    const int kMaxIov = 64;
    // 队列空时的等待时间：默认1ms，避免忙等，同时保证低延迟
    const auto kWaitNs = std::chrono::microseconds(opts_.batch_wait_us > 0 ? opts_.batch_wait_us : 1000);

    std::vector<AofItem> local;
    local.reserve(256);// 预分配本地队列，减少内存分配

    while (!stop_.load())
    {
      // 若需要暂停以进行原子切换，则进入暂停状态
      /*
        核心场景：BGREWRITEAOF 完成后，需要替换 AOF 文件描述符，此时必须暂停写线程，避免 “新命令写入旧文件” 导致数据丢失；
        交互逻辑：
        重写线程设置 pause_writer_ = true；
        写线程检测到后，标记 writer_is_paused_ = true，并通知重写线程；
        写线程阻塞等待，直到重写线程完成文件替换，设置 pause_writer_ = false。
      */
      if (pause_writer_.load())
      {
        std::unique_lock<std::mutex> lk(pause_mtx_);
        writer_is_paused_ = true;
        cv_pause_.notify_all(); // 通知重写线程：写线程已暂停
        cv_pause_.wait(lk, [&]{ return !pause_writer_.load() || stop_.load(); });
        writer_is_paused_ = false;
        if (stop_.load())
          break;
      }


      /*
        核心优化：
        用 std::move 转移 AofItem 数据，避免字符串拷贝（AOF 命令字节可能很大）；
        加锁后只做 “拉取数据” 的最小操作，减少锁持有时间（主线程频繁写队列，锁竞争要最小化）；
        拉取条件：同时满足 “未到批量字节”“未到 iovec 上限”，避免单次写入过多阻塞。
      */
      local.clear();
      size_t bytes = 0;
      {
        std::unique_lock<std::mutex> lk(mtx_);
        //队列空时，等待 kWaitNs 或被唤醒
        if (queue_.empty())
        {
          cv_.wait_for(lk, kWaitNs, [&]{ return stop_.load() || !queue_.empty(); });
        }
         // 拉取命令：直到达到批量阈值/队列空/达到iovec上限
        while (!queue_.empty() && (bytes < kBatchBytes) && (int)local.size() < kMaxIov)
        {
          local.emplace_back(std::move(queue_.front()));// 移动语义，避免拷贝
          bytes += local.back().data.size();
          queue_.pop_front();
        }
         // 更新待写字节数
        if (pending_bytes_ >= bytes)
          pending_bytes_ -= bytes;
        else
          pending_bytes_ = 0;
      }

      /*
        队列空时处理 everysec 刷盘（周期性刷盘）
        核心逻辑：everysec 模式下，即使没有新命令，也保证每秒至少刷盘一次 —— 这是 Redis 原生 everysec 模式的核心逻辑，
        平衡 “性能” 和 “数据丢失不超过 1 秒”
      */
      if (local.empty())
      {
        // everysec 模式周期性刷盘
        if (opts_.mode == AofMode::kEverySec)
        {
          auto now = std::chrono::steady_clock::now();
          auto interval = std::chrono::milliseconds(opts_.sync_interval_ms > 0 ? opts_.sync_interval_ms : 1000);
          // 距离上次刷盘超过1秒，执行刷盘
          if (now - last_sync_tp_ >= interval)
          {
            if (fd_ >= 0)
              ::fdatasync(fd_);
            last_sync_tp_ = now;
          }
        }
        continue;
      }

      /*
        组装 iovec + 批量写入（高性能写文件）
        核心优化：writev（分散 - 聚合 IO）—— 把多个独立的命令字节数组，通过一次系统调用写入文件，比多次 write 减少系统调用开销；
        容错处理：处理 “部分写”（writev 可能只写入部分数据），记录偏移量下次继续，保证数据完整写入；
        和 Redis 对齐：Redis 原生也用 writev 批量写入 AOF，是高性能 IO 的核心技巧。
      */
      // 组装 iovec（分散-聚合IO）
      struct iovec iov[kMaxIov];
      int iovcnt = 0;
      for (auto &it : local)
      {
        if (iovcnt >= kMaxIov)
          break;
        iov[iovcnt].iov_base = const_cast<char *>(it.data.data());
        iov[iovcnt].iov_len = it.data.size();
        ++iovcnt;
      }

      // 2. 处理部分写，保证数据完整写入
      int start_idx = 0;
      size_t start_off = 0;
      while (start_idx < iovcnt)
      {
        ssize_t w = ::writev(fd_, &iov[start_idx], iovcnt - start_idx);
        if (w < 0)
        {
          // 出错：简单退让，避免忙等
          ::usleep(1000);
          break;
        }
        size_t rem = static_cast<size_t>(w);
        // 处理部分写：比如writev只写了部分iovec，记录偏移量下次继续
        while (rem > 0 && start_idx < iovcnt)
        {
          size_t avail = iov[start_idx].iov_len - start_off;
          if (rem < avail)
          {
            start_off += rem;
            iov[start_idx].iov_base = static_cast<char *>(iov[start_idx].iov_base) + rem;
            iov[start_idx].iov_len = avail - rem;
            rem = 0;
          }
          else
          {
            rem -= avail;
            ++start_idx;
            start_off = 0;
          }
        }
        if (w == 0)
          break; // 不太可能，但防止死循环
      }

      // Linux 可选：触发后台回写，平滑尾部写放大
      /*
        Linux 特有优化（平滑磁盘 IO）
        核心作用：sync_file_range 是 Linux 特有的系统调用，提示内核 “异步回写指定区间的脏页”—— 既保证数据最终落盘，又不阻塞当前线程（比 fdatasync 轻量）；
        Redis 对齐：Redis 原生也会用 sync_file_range 优化 AOF 刷盘，减少 fdatasync 的阻塞时间。
      */
#ifdef __linux__
      if (opts_.use_sync_file_range && bytes >= opts_.sfr_min_bytes)
      {
        // 对最近写入的区间进行提示。这里为了简化，使用整个文件范围（可能较重），可进一步优化记录 offset
        off_t cur = ::lseek(fd_, 0, SEEK_END);
        if (cur > 0)
        {
          // 提示内核把 [cur-bytes, cur) 写回磁盘
          off_t start = cur - static_cast<off_t>(bytes);
          if (start < 0)
            start = 0;
          // 提示内核异步回写数据，不阻塞当前线程
          (void)::sync_file_range(fd_, start, static_cast<off_t>(bytes), SYNC_FILE_RANGE_WRITE);
        }
      }
#endif
      
      
      //步骤 7：按刷盘模式执行 fdatasync（可靠性保障）
      /*
      always 模式（强可靠，性能最低）
      核心逻辑：
      写入后立即调用 fdatasync，保证数据 100% 落盘；
      更新 last_synced_seq_（最后刷盘的序列号），并唤醒主线程（appendCommand 中 cv_commit_.wait）；
      posix_fadvise 优化：通知内核 “该文件数据已落盘，可释放页缓存”，减少内存占用。
      */
      if (opts_.mode == AofMode::kAlways)
      {
        ::fdatasync(fd_);  // 同步数据到磁盘（只刷数据页，比fsync快）
        // Linux优化：通知内核释放页缓存，减少内存占用
#ifdef __linux__
        if (opts_.fadvise_dontneed_after_sync)
        {
          off_t cur2 = ::lseek(fd_, 0, SEEK_END);
          if (cur2 > 0)
          {
            (void)::posix_fadvise(fd_, 0, cur2, POSIX_FADV_DONTNEED);
          }
        }
#endif
        // 更新已刷盘的最大序列号，唤醒主线程（always模式等待刷盘完成）
        int64_t max_seq = 0;
        for (auto &it : local)
          max_seq = std::max(max_seq, it.seq);
        {
          std::lock_guard<std::mutex> lg(mtx_);
          last_synced_seq_ = std::max(last_synced_seq_, max_seq);
        }
        cv_commit_.notify_all(); // 唤醒appendCommand中等待的主线程
      }
      /*
        everysec 模式（平衡性能和可靠性）
        核心逻辑：每 1 秒刷盘一次，即使写入了多批命令，也只刷盘一次 ——Redis 原生 everysec 模式的核心，
        性能比 always 高一个数量级，数据丢失不超过 1 秒。

      */
      else if (opts_.mode == AofMode::kEverySec)
      {
        auto now = std::chrono::steady_clock::now();
        auto interval = std::chrono::milliseconds(opts_.sync_interval_ms > 0 ? opts_.sync_interval_ms : 1000);
        if (now - last_sync_tp_ >= interval)
        {
          ::fdatasync(fd_);
          last_sync_tp_ = now;
          // 同上：释放页缓存优化
#ifdef __linux__
          if (opts_.fadvise_dontneed_after_sync)
          {
            off_t cur3 = ::lseek(fd_, 0, SEEK_END);
            if (cur3 > 0)
            {
              (void)::posix_fadvise(fd_, 0, cur3, POSIX_FADV_DONTNEED);
            }
          }
#endif
        }
      }
    }
    //步骤 8：退出前的优雅清理（避免数据丢失）
    //核心价值：线程退出 / 进程关闭时，写完所有剩余命令并刷盘 —— 避免 “队列中还有命令没写入” 导致数据丢失，是生产级程序的必备逻辑。
    // 退出循环后，处理剩余队列
    if (fd_ >= 0)
    {
      // 1. 写完队列中剩余的所有命令
      while (true)
      {
        std::vector<AofItem> rest;
        // 拉取剩余命令（最多64个）
        size_t bytes = 0;
        {
          std::lock_guard<std::mutex> lg(mtx_);
          while (!queue_.empty() && (int)rest.size() < 64)
          {
            rest.emplace_back(std::move(queue_.front()));
            bytes += rest.back().data.size();
            queue_.pop_front();
          }
          if (pending_bytes_ >= bytes)
            pending_bytes_ -= bytes;
          else
            pending_bytes_ = 0;
        }
        if (rest.empty())
          break;
        // 2. 用writev写入剩余命令（处理部分写）
        struct iovec iov2[64];
        int n = 0;
        for (auto &it : rest)
        {
          iov2[n].iov_base = const_cast<char *>(it.data.data());
          iov2[n].iov_len = it.data.size();
          ++n;
        }
        int start_idx2 = 0;
        size_t start_off2 = 0;
        while (start_idx2 < n)
        {
          ssize_t w2 = ::writev(fd_, &iov2[start_idx2], n - start_idx2);
          if (w2 < 0)
          {
            if (errno == EINTR || errno == EAGAIN)
              continue;
            else
              break;
          }
          size_t rem2 = static_cast<size_t>(w2);
          while (rem2 > 0 && start_idx2 < n)
          {
            size_t avail2 = iov2[start_idx2].iov_len - start_off2;
            if (rem2 < avail2)
            {
              start_off2 += rem2;
              iov2[start_idx2].iov_base = static_cast<char *>(iov2[start_idx2].iov_base) + rem2;
              iov2[start_idx2].iov_len = avail2 - rem2;
              rem2 = 0;
            }
            else
            {
              rem2 -= avail2;
              ++start_idx2;
              start_off2 = 0;
            }
          }
          if (w2 == 0)
            break;
        }
      }
      // 3. 最后一次刷盘，保证所有数据落盘
      ::fdatasync(fd_);
    }
  }

  /*
    bgRewrite() 辅助逻辑（触发 AOF 重写）
    核心设计：
    compare_exchange_strong（CAS）：原子操作检查并设置 rewriting_，避免多个线程同时触发 BGREWRITEAOF；
    启动独立 rewriter_thread_ 执行 rewriterLoop，不阻塞主线程 / 写线程 ——Redis 原生用 “子进程”（避免线程共享内存），这里用线程简化实现。
  */
  bool AofLogger::bgRewrite(KeyValueStore &store, std::string &err)
  {
    if (!opts_.enabled)
    {
      err = "aof disabled";
      return false;
    }
    // CAS操作：保证只有一个重写线程在运行（避免并发重写）
    bool expected = false;
    if (!rewriting_.compare_exchange_strong(expected, true))
    {
      err = "rewrite already running";
      return false;
    }
     // 启动重写线程，执行rewriterLoop
    rewriter_thread_ = std::thread(&AofLogger::rewriterLoop, this, &store);
    return true;
  }

  static std::string joinPath(const std::string &dir, const std::string &file);

  void AofLogger::rewriterLoop(KeyValueStore *store)
  {
    /*
    步骤 1：创建临时重写文件（避免污染原文件）
    - **核心设计**：重写过程写入**临时文件**，而非直接修改原 AOF 文件 —— 即使重写出错，原文件依然可用，保证数据安全；
    - **Redis 对齐**：Redis 原生 AOF 重写也会先写入临时文件（`appendonly.aof.rewrite`），完成后再替换。
    */
    // 生成临时文件路径：原文件名 + .rewrite.tmp
    std::string tmp_path = joinPath(opts_.dir, opts_.filename + ".rewrite.tmp");
    // 打开临时文件：O_TRUNC 清空已有内容，O_CREAT 不存在则创建
    int wfd = ::open(tmp_path.c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (wfd < 0) {
      rewriting_.store(false);
      return;
    }

    // 2) 遍历快照，输出最小命令集
    // String
    {
      auto snap = store->snapshot(); // 获取String全量快照
      for (const auto &kv : snap)
      {
        const std::string &k = kv.first;
        const auto &r = kv.second;
        // 用一条SET命令替代所有对该key的写命令
        std::vector<std::string> parts = {"SET", k, r.value};
        std::string line = toRespArray(parts);
        writeAllFD(wfd, line.data(), line.size());
         // 若有过期时间，追加EXPIRE命令
        if (r.expire_at_ms > 0)
        {
          int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
          int64_t ttl = (r.expire_at_ms - now) / 1000;
          if (ttl < 1)
            ttl = 1; // 保证TTL至少1秒，避免立即过期
          std::vector<std::string> e = {"EXPIRE", k, std::to_string(ttl)};
          std::string el = toRespArray(e);
          writeAllFD(wfd, el.data(), el.size());
        }
      }
    }
    /*处理 Hash/ZSet 类型
    - 核心价值
      1. 冗余命令合并：比如 100 次 `HSET user name xxx` + `HSET user age 18` 合并为 2 条 HSET 命令；
      2. 只保留最终状态：删除已被覆盖 / 删除的 key 相关命令，大幅缩小 AOF 文件体积；
    - **简化点**：Redis 原生会对批量数据做进一步优化（比如 `MSET`/`HMSET` 批量写入），这里用单条命令简化实现。
    */
    {
      // Hash：遍历每个field，用HSET命令写入
      auto snap = store->snapshotHash();
      for (const auto &kv : snap)
      {
        const std::string &key = kv.first;
        const auto &h = kv.second;
        for (const auto &fv : h.fields)
        {
          std::vector<std::string> parts = {"HSET", key, fv.first, fv.second};
          std::string line = toRespArray(parts);
          writeAllFD(wfd, line.data(), line.size());
        }
          // 过期时间处理同上
        if (h.expire_at_ms > 0)
        {
          int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
          int64_t ttl = (h.expire_at_ms - now) / 1000;
          if (ttl < 1)
            ttl = 1;
          std::vector<std::string> e = {"EXPIRE", key, std::to_string(ttl)};
          std::string el = toRespArray(e);
          writeAllFD(wfd, el.data(), el.size());
        }
      }
    }
    // ZSet
    {
      // ZSet：遍历每个元素，用ZADD命令写入
      auto snap = store->snapshotZSet();
      for (const auto &flat : snap)
      {
        for (const auto &it : flat.items)
        {
          std::vector<std::string> parts = {"ZADD", flat.key, std::to_string(it.first), it.second};
          std::string line = toRespArray(parts);
          writeAllFD(wfd, line.data(), line.size());
        }
         // 过期时间处理同上
        if (flat.expire_at_ms > 0)
        {
          int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
          int64_t ttl = (flat.expire_at_ms - now) / 1000;
          if (ttl < 1)
            ttl = 1;
          std::vector<std::string> e = {"EXPIRE", flat.key, std::to_string(ttl)};
          std::string el = toRespArray(e);
          writeAllFD(wfd, el.data(), el.size());
        }
      }
    }

    /*
      步骤 3：暂停写线程，准备原子替换（数据一致性关键）
      - **核心目的**：暂停写线程，避免在 “替换文件” 过程中，新命令写入旧文件导致数据丢失；
      - 交互逻辑
        - 重写线程设置 `pause_writer_ = true`；
        - 写线程（`writerLoop`）检测到后，标记 `writer_is_paused_ = true`，并通知重写线程；
        - 重写线程等待 `writer_is_paused_` 为 true，确保写线程已暂停。
    */ 
    // 1. 标记暂停写线程
    pause_writer_.store(true);
    // 2. 等待写线程进入暂停状态（writerLoop中检测pause_writer_并阻塞）
    {
      std::unique_lock<std::mutex> lk(pause_mtx_);
      cv_pause_.wait(lk, [&]
                     { return writer_is_paused_; });
    }
    /*
      在 writer 暂停期间，阻塞增量缓冲追加，确保没有遗漏
      步骤 4：追加增量命令（避免重写过程中丢失新命令）
      // 加锁读取incr_cmds_（重写过程中主线程写入的新命令）
      - 核心逻辑

      1. `incr_cmds_` 是重写过程中，主线程通过 `appendCommand/appendRaw` 记录的新命令；
      2. 暂停写线程后，将这些增量命令追加到临时文件，保证 “全量快照 + 增量命令” 完整覆盖所有数据；
    - **Redis 对齐**：Redis 原生用 `aof_rewrite_buf` 存储增量命令，逻辑完全一致。
    */
    {
      std::lock_guard<std::mutex> lg(incr_mtx_);
      for (const auto &s : incr_cmds_)
      {
        writeAllFD(wfd, s.data(), s.size()); // 追加到临时文件
      }
      incr_cmds_.clear(); // 清空增量队列
    }
    ::fdatasync(wfd);  // 刷盘，保证增量命令落盘


    /*
    步骤 5：原子替换 AOF 文件（无缝切换）
    - 核心设计
    1. `rename` 系统调用是**原子操作**—— 要么替换成功，要么失败，不会出现 “文件一半是旧的、一半是新的” 的中间状态；
    2. `fsync` 目录 ——Linux 中 `rename` 只修改目录项，`fsync` 目录保证目录项落盘，避免系统崩溃后 rename 失效；
  - **Redis 对齐**：这是 Redis 原生 AOF 重写替换文件的核心逻辑，原子性是数据一致性的关键。
    */ 
    {
      std::string final_path = path(); // 原AOF文件路径
      ::close(fd_);// 关闭旧文件描述符
      ::close(wfd);// 关闭临时文件描述符
      // 原子重命名：rename是原子操作，保证文件切换不丢数据
      ::rename(tmp_path.c_str(), final_path.c_str());
      // 重新打开新的AOF文件，更新fd_
      fd_ = ::open(final_path.c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
      // fsync目录：保证rename操作持久化（避免系统崩溃后rename失效）
      int dfd = ::open(opts_.dir.c_str(), O_RDONLY);
      if (dfd >= 0)
      {
        ::fsync(dfd);
        ::close(dfd);
      }
    }
    /*
      步骤 6：恢复写线程，清理状态
      核心逻辑

      1. 取消暂停标记，唤醒写线程，写线程继续消费队列、写入新命令到替换后的 AOF 文件；
      2. 清空增量队列，标记重写完成，允许下次触发 `BGREWRITEAOF`。
    */
   // 1. 恢复写线程
    pause_writer_.store(false); 
    cv_pause_.notify_all();// 通知写线程继续运行
    // 2. 清空增量队列
    {
      std::lock_guard<std::mutex> lg(incr_mtx_);
      incr_cmds_.clear();
    }
    // 3. 标记重写完成
    rewriting_.store(false);
  }

}
