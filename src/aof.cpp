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

namespace mini_redis {

static std::string joinPath(const std::string& dir, const std::string& file) {
  if (dir.empty()) return file;
  if (dir.back() == '/') return dir + file;
  return dir + "/" + file;
}

std::string toRespArray(const std::vector<std::string>& parts) {
  std::string out;
  out.reserve(16 * parts.size());
  out.append("*").append(std::to_string(parts.size())).append("\r\n");
  for (const auto& p : parts) {
    out.append("$").append(std::to_string(p.size())).append("\r\n");
    out.append(p).append("\r\n");
  }
  return out;
}

std::optional<AofMode> parseAofMode(const std::string& s) {
  if (s == "no") return AofMode::kNo;
  if (s == "everysec") return AofMode::kEverySec;
  if (s == "always") return AofMode::kAlways;
  return std::nullopt;
}

AofLogger::AofLogger() = default;
AofLogger::~AofLogger() { shutdown(); }

std::string AofLogger::path() const { return joinPath(opts_.dir, opts_.filename); }

bool AofLogger::init(const AofOptions& opts, std::string& err) {
  opts_ = opts;
  if (!opts_.enabled) return true;
  std::error_code ec;
  std::filesystem::create_directories(opts_.dir, ec);
  if (ec) { err = "mkdir failed: " + opts_.dir; return false; }
  fd_ = ::open(path().c_str(), O_CREAT | O_APPEND | O_WRONLY, 0644);
  if (fd_ < 0) { err = "open AOF failed: " + path(); return false; }
  // 预分配，降低元数据更新成本
#ifdef __linux__
  if (opts_.prealloc_bytes > 0) {
    posix_fallocate(fd_, 0, static_cast<off_t>(opts_.prealloc_bytes));
  }
#endif
  running_.store(true);
  stop_.store(false);
  writer_thread_ = std::thread(&AofLogger::writerLoop, this);
  return true;
}

void AofLogger::shutdown() {
  running_.store(false);
  stop_.store(true);
  cv_.notify_all();
  if (writer_thread_.joinable()) writer_thread_.join();
  if (fd_ >= 0) {
    ::fdatasync(fd_);
    ::close(fd_);
    fd_ = -1;
  }
}

bool AofLogger::appendCommand(const std::vector<std::string>& parts) {
  if (!opts_.enabled || fd_ < 0) return true;
  std::string line = toRespArray(parts);
  long long my_seq = 0;
  {
    std::lock_guard<std::mutex> lg(mtx_);
    pending_bytes_ += line.size();
    my_seq = ++seq_gen_;
    queue_.push_back(AofItem{std::move(line), my_seq});
  }
  cv_.notify_one();
  if (opts_.mode == AofMode::kAlways) {
    std::unique_lock<std::mutex> lk(mtx_);
    cv_commit_.wait(lk, [&]{ return last_synced_seq_ >= my_seq || stop_.load(); });
  }
  return true;
}

bool AofLogger::load(KeyValueStore& store, std::string& err) {
  if (!opts_.enabled) return true;
  int rfd = ::open(path().c_str(), O_RDONLY);
  if (rfd < 0) {
    // not fatal if file does not exist
    return true;
  }
  std::string buf;
  buf.resize(1 << 20);
  std::string data;
  while (true) {
    ssize_t r = ::read(rfd, buf.data(), buf.size());
    if (r < 0) { err = "read AOF failed"; ::close(rfd); return false; }
    if (r == 0) break;
    data.append(buf.data(), static_cast<size_t>(r));
  }
  ::close(rfd);
  // very simple replay: parse by lines; expect only SET/DEL/EXPIRE subset
  // For robustness, reuse RespParser (not included here to avoid dependency circle). Minimal parse:
  size_t pos = 0;
  auto readLine = [&](std::string& out)->bool{
    size_t e = data.find("\r\n", pos);
    if (e == std::string::npos) return false;
    out.assign(data.data() + pos, e - pos); pos = e + 2; return true; };
  while (pos < data.size()) {
    if (data[pos++] != '*') break;
    std::string line; if (!readLine(line)) break; int n = std::stoi(line);
    std::vector<std::string> parts; parts.reserve(n);
    for (int i = 0; i < n; ++i) {
      if (data[pos++] != '$') { err = "bad bulk"; return false; }
      if (!readLine(line)) { err = "bad bulk len"; return false; }
      int len = std::stoi(line);
      if (pos + static_cast<size_t>(len) + 2 > data.size()) { err = "trunc"; return false; }
      parts.emplace_back(data.data() + pos, static_cast<size_t>(len));
      pos += static_cast<size_t>(len) + 2; // skip CRLF
    }
    if (parts.empty()) continue;
    std::string cmd; cmd.reserve(parts[0].size());
    for (char c : parts[0]) cmd.push_back(static_cast<char>(::toupper(c)));
    if (cmd == "SET" && parts.size() == 3) {
      store.set(parts[1], parts[2]);
    } else if (cmd == "DEL" && parts.size() >= 2) {
      std::vector<std::string> keys(parts.begin() + 1, parts.end());
      store.del(keys);
    } else if (cmd == "EXPIRE" && parts.size() == 3) {
      long long sec = std::stoll(parts[2]);
      store.expire(parts[1], sec);
    }
  }
  return true;
}

}  // namespace mini_redis

namespace mini_redis {

void AofLogger::writerLoop() {
  const size_t kBatchBytes = opts_.batch_bytes > 0 ? opts_.batch_bytes : (64 * 1024);
  const int kMaxIov = 64;
  const auto kWaitNs = std::chrono::microseconds(opts_.batch_wait_us > 0 ? opts_.batch_wait_us : 1000);

  std::vector<AofItem> local;
  local.reserve(256);

  while (!stop_.load()) {
    local.clear();
    size_t bytes = 0;
    {
      std::unique_lock<std::mutex> lk(mtx_);
      if (queue_.empty()) {
        cv_.wait_for(lk, kWaitNs, [&]{ return stop_.load() || !queue_.empty(); });
      }
      while (!queue_.empty() && (bytes < kBatchBytes) && (int)local.size() < kMaxIov) {
        local.emplace_back(std::move(queue_.front()));
        bytes += local.back().data.size();
        queue_.pop_front();
      }
      if (pending_bytes_ >= bytes) pending_bytes_ -= bytes; else pending_bytes_ = 0;
    }

    if (local.empty()) {
      // everysec 模式周期性刷盘
      if (opts_.mode == AofMode::kEverySec) {
        auto now = std::chrono::steady_clock::now();
        auto interval = std::chrono::milliseconds(opts_.sync_interval_ms > 0 ? opts_.sync_interval_ms : 1000);
        if (now - last_sync_tp_ >= interval) {
          if (fd_ >= 0) ::fdatasync(fd_);
          last_sync_tp_ = now;
        }
      }
      continue;
    }

    // 组装 iovec
    struct iovec iov[kMaxIov];
    int iovcnt = 0;
    for (auto& it : local) {
      if (iovcnt >= kMaxIov) break;
      iov[iovcnt].iov_base = const_cast<char*>(it.data.data());
      iov[iovcnt].iov_len = it.data.size();
      ++iovcnt;
    }

    // 聚合写入，处理部分写
    int start_idx = 0;
    size_t start_off = 0;
    while (start_idx < iovcnt) {
      ssize_t w = ::writev(fd_, &iov[start_idx], iovcnt - start_idx);
      if (w < 0) {
        // 出错：简单退让，避免忙等
        ::usleep(1000);
        break;
      }
      size_t rem = static_cast<size_t>(w);
      while (rem > 0 && start_idx < iovcnt) {
        size_t avail = iov[start_idx].iov_len - start_off;
        if (rem < avail) {
          start_off += rem;
          iov[start_idx].iov_base = static_cast<char*>(iov[start_idx].iov_base) + rem;
          iov[start_idx].iov_len = avail - rem;
          rem = 0;
        } else {
          rem -= avail;
          ++start_idx;
          start_off = 0;
        }
      }
      if (w == 0) break; // 不太可能，但防止死循环
    }

    // 模式处理
    if (opts_.mode == AofMode::kAlways) {
      ::fdatasync(fd_);
      // 更新已提交序号并唤醒等待者
      long long max_seq = 0; for (auto& it : local) max_seq = std::max(max_seq, it.seq);
      {
        std::lock_guard<std::mutex> lg(mtx_);
        last_synced_seq_ = std::max(last_synced_seq_, max_seq);
      }
      cv_commit_.notify_all();
    } else if (opts_.mode == AofMode::kEverySec) {
      auto now = std::chrono::steady_clock::now();
      auto interval = std::chrono::milliseconds(opts_.sync_interval_ms > 0 ? opts_.sync_interval_ms : 1000);
      if (now - last_sync_tp_ >= interval) {
        ::fdatasync(fd_);
        last_sync_tp_ = now;
      }
    }
  }

  // 退出前 flush
  if (fd_ >= 0) {
    // 把剩余队列写完
    while (true) {
      std::vector<AofItem> rest;
      size_t bytes = 0;
      {
        std::lock_guard<std::mutex> lg(mtx_);
        while (!queue_.empty() && (int)rest.size() < 64) {
          rest.emplace_back(std::move(queue_.front()));
          bytes += rest.back().data.size();
          queue_.pop_front();
        }
        if (pending_bytes_ >= bytes) pending_bytes_ -= bytes; else pending_bytes_ = 0;
      }
      if (rest.empty()) break;
      struct iovec iov2[64]; int n = 0;
      for (auto& it : rest) { iov2[n].iov_base = const_cast<char*>(it.data.data()); iov2[n].iov_len = it.data.size(); ++n; }
      ::writev(fd_, iov2, n);
    }
    ::fdatasync(fd_);
  }
}

}


