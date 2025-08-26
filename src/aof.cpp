#include "mini_redis/aof.hpp"

#include "mini_redis/kv.hpp"
#include "mini_redis/log.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <filesystem>
#include <optional>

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
  running_.store(true);
  return true;
}

void AofLogger::shutdown() {
  if (fd_ >= 0) {
    ::fsync(fd_);
    ::close(fd_);
    fd_ = -1;
  }
  running_.store(false);
}

bool AofLogger::appendCommand(const std::vector<std::string>& parts) {
  if (!opts_.enabled || fd_ < 0) return true;
  std::string line = toRespArray(parts);
  ssize_t w = ::write(fd_, line.data(), line.size());
  if (w < 0 || static_cast<size_t>(w) != line.size()) return false;
  if (opts_.mode == AofMode::kAlways) {
    ::fsync(fd_);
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


