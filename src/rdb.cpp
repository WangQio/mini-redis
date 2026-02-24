#include "mini_redis/rdb.hpp"

#include "mini_redis/kv.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <filesystem>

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
  /*
    工具函数：path ()（复用路径拼接逻辑）
    设计对齐：和 AofLogger::path() 复用 joinPath()，保证路径处理的统一性（比如 ./data/dump.rdb）；
    核心作用：封装配置中的 dir + filename，对外隐藏路径拼接细节。
  */
  std::string Rdb::path() const { return joinPath(opts_.dir, opts_.filename); }

  //save ()：生成 RDB 快照（核心写逻辑）:save() 的核心是 “遍历全量数据 → 按自定义文本格式写入文件”，分 4 个步骤
  bool Rdb::save(const KeyValueStore &store, std::string &err) const
  {
    //步骤 1：初始化检查 + 文件打开
    //核心逻辑：启用 RDB 时才执行，创建目录 + 打开文件（O_TRUNC 清空旧快照，避免残留数据）。
    if (!opts_.enabled)
      return true;
    std::error_code ec;
    std::filesystem::create_directories(opts_.dir, ec); // 创建目录
    int fd = ::open(path().c_str(), O_CREAT | O_TRUNC | O_WRONLY, 0644);// 清空旧文件
    if (fd < 0)
    {
      err = "open rdb failed";
      return false;
    }
    //步骤 2：获取全量快照（所有数据类型）
    auto snap_str = store.snapshot(); // String 全量快照
    auto snap_hash = store.snapshotHash();// Hash 全量快照
    auto snap_zset = store.snapshotZSet();// ZSet 全量快照
    //核心设计：通过 KeyValueStore 的快照接口，一次性获取所有数据的最终状态（这是 RDB 比 AOF 高效的关键）。
    // MRDB2
    // Header: MRDB2\n
    // Strings: STR count\n then per line: klen key vlen value expire_ms\n
    // Hash: HASH count\n then per hash: klen key expire_ms num_fields\n then num_fields lines: flen field vlen value\n
    // ZSet: ZSET count\n then per zset: klen key expire_ms num_items\n then num_items lines: score member_len member\n

    //步骤 3：写入 RDB 头部（版本标识）:MRDB2 是自定义的 “魔数”，用于标识 RDB 文件版本：
    //支持 String/Hash/ZSet 多类型；
    //对齐 Redis：Redis 原生 RDB 头部是 "REDIS" + 版本号（比如 "REDIS0009"），作用完全一致。
    std::string header = std::string("MRDB2\n");
    if (::write(fd, header.data(), header.size()) < 0)
    {
      ::close(fd);
      err = "write hdr";
      return false;
    }
    // 步骤 4：按数据类型分节写入（核心格式）
    // String 类型写入
    // 写入 String 总数
    std::string line = std::string("STR") + std::to_string(snap_str.size()) + "\n";
    if (::write(fd, line.data(), line.size()) < 0)
    {
      ::close(fd);
      err = "write str cnt";
      return false;
    }
    // 逐行写入每个String数据
    for (const auto &kv : snap_str)
    {
      const std::string &k = kv.first;
      const ValueRecord &r = kv.second;
      // 格式：klen key vlen value expire_ms\n
      std::string rec;
      //核心设计：记录 “键长度 + 键内容”—— 避免键包含空格时解析出错（比如键是 "user name"，长度能准确定位边界）。
      rec.append(std::to_string(k.size()))  // 键长度
      .append(" ").append(k)                // 键内容
      .append(" ").append(std::to_string(r.value.size())) // 值长度
      .append(" ").append(r.value)                        // 值内容
      .append(" ").append(std::to_string(r.expire_at_ms)) // 过期时间
      .append("\n");
      if (::write(fd, rec.data(), rec.size()) < 0)
      {
        ::close(fd);
        err = "write str rec";
        return false;
      }
    }
    // HASH section
    line = std::string("HASH ") + std::to_string(snap_hash.size()) + "\n";
    if (::write(fd, line.data(), line.size()) < 0)
    {
      ::close(fd);
      err = "write hash cnt";
      return false;
    }
    for (const auto &kv : snap_hash)
    {
      const std::string &k = kv.first;
      const HashRecord &r = kv.second;
      std::string rec_head;
      rec_head.append(std::to_string(k.size())).append(" ").append(k).append(" ").append(std::to_string(r.expire_at_ms)).append(" ").append(std::to_string(r.fields.size())).append("\n");
      if (::write(fd, rec_head.data(), rec_head.size()) < 0)
      {
        ::close(fd);
        err = "write hash head";
        return false;
      }
      for (const auto &fv : r.fields)
      {
        std::string fline;
        fline.append(std::to_string(fv.first.size())).append(" ").append(fv.first).append(" ").append(std::to_string(fv.second.size())).append(" ").append(fv.second).append("\n");
        if (::write(fd, fline.data(), fline.size()) < 0)
        {
          ::close(fd);
          err = "write hash field";
          return false;
        }
      }
    }
    // ZSET section
    line = std::string("ZSET ") + std::to_string(snap_zset.size()) + "\n";
    if (::write(fd, line.data(), line.size()) < 0)
    {
      ::close(fd);
      err = "write zset cnt";
      return false;
    }
    for (const auto &flat : snap_zset)
    {
      const std::string &k = flat.key;
      std::string rec_head;
      rec_head.append(std::to_string(k.size())).append(" ").append(k).append(" ").append(std::to_string(flat.expire_at_ms)).append(" ").append(std::to_string(flat.items.size())).append("\n");
      if (::write(fd, rec_head.data(), rec_head.size()) < 0)
      {
        ::close(fd);
        err = "write zset head";
        return false;
      }
      for (const auto &it : flat.items)
      {
        const double score = it.first;
        const std::string &member = it.second;
        std::string iline;
        iline.append(std::to_string(score)).append(" ").append(std::to_string(member.size())).append(" ").append(member).append("\n");
        if (::write(fd, iline.data(), iline.size()) < 0)
        {
          ::close(fd);
          err = "write zset item";
          return false;
        }
      }
    }
    //步骤 5：刷盘 + 关闭文件 核心设计：fsync 保证快照写入后立即落盘，避免进程退出导致快照丢失。
    ::fsync(fd); // 强制刷盘，保证数据落盘
    ::close(fd);
    return true;
  }

  /*
    3. load ()：加载 RDB 快照（核心读逻辑）
    load() 的核心是 “读取文件 → 按格式解析 → 恢复到 KeyValueStore”，分 5 个步骤：
  */
  bool Rdb::load(KeyValueStore &store, std::string &err) const
  {
    if (!opts_.enabled)
      return true;
    //步骤 1：文件打开 + 读取全量内容
    int fd = ::open(path().c_str(), O_RDONLY);
    if (fd < 0)
      return true; // 文件不存在，直接返回（非错误）
    
    // 读取整个文件到内存（文本格式适合一次性读取）
    //简化设计：一次性读取整个文件到内存（适合小数据集），Redis 原生会流式解析（适合大数据集）。
    std::string data;
    data.resize(1 << 20);// 1MB 缓冲区
    std::string file;
    while (true)
    {
      ssize_t r = ::read(fd, data.data(), data.size());
      if (r < 0)
      {
        ::close(fd);
        err = "read rdb";
        return false;
      }
      if (r == 0)
        break;
      file.append(data.data(), static_cast<size_t>(r));
    }
    ::close(fd);
    size_t pos = 0;

    //步骤 2：工具函数：readLine () + nextTok ()（解析文本）
    // 按行读取
    auto readLine = [&](std::string &out) -> bool
    { size_t e = file.find('\n', pos); if (e==std::string::npos) return false; out.assign(file.data()+pos, e-pos); pos=e+1; return true; };
    std::string line;
    if (!readLine(line))
    {
      err = "bad magic";
      return false;
    }
    if (line == "MRDB1")
    {
      // backward compat for strings only
      if (!readLine(line))
      {
        err = "no count";
        return false;
      }
      int count = std::stoi(line);
      for (int i = 0; i < count; ++i)
      {
        if (!readLine(line))
        {
          err = "trunc rec";
          return false;
        }
        size_t p = 0;
        // 按空格分割字段（处理多余空格）
        //核心作用：文本格式解析的基础 —— 按行分割、按空格分割字段，处理多余空格，保证解析准确性
        auto nextTok = [&](std::string &tok) -> bool
        { size_t s = p; while (s < line.size() && line[s]==' ') ++s; size_t q = line.find(' ', s); if (q == std::string::npos) { tok = line.substr(s); p = line.size(); return true; } tok = line.substr(s, q-s); p = q+1; return true; };
        std::string key_len_s;
        nextTok(key_len_s);
        int klen = std::stoi(key_len_s);
        std::string key = line.substr(p, static_cast<size_t>(klen));
        p += static_cast<size_t>(klen) + 1;
        std::string val_len_s;
        nextTok(val_len_s);
        int vlen = std::stoi(val_len_s);
        std::string val = line.substr(p, static_cast<size_t>(vlen));
        p += static_cast<size_t>(vlen) + 1;
        std::string exp_s;
        nextTok(exp_s);
        int64_t exp = std::stoll(exp_s);
        store.setWithExpireAtMs(key, val, exp);
      }
      return true;
    }
    if (line != "MRDB2")
    {
      err = "bad magic";
      return false;
    }
    //步骤 3：版本兼容处理（MRDB1 → MRDB2） 设计亮点：支持版本兼容，这是生产级程序的必备逻辑（Redis 原生也支持多版本 RDB 兼容）。
    if (!readLine(line))
    {
      err = "no str section";
      return false;
    }
    if (line.rfind("STR ", 0) != 0)
    {
      err = "no str tag";
      return false;
    }
    int str_count = std::stoi(line.substr(4));
    for (int i = 0; i < str_count; ++i)
    {
      if (!readLine(line))
      {
        err = "trunc str rec";
        return false;
      }
      size_t p = 0;
      auto nextTok = [&](std::string &tok) -> bool
      { size_t s = p; while (s < line.size() && line[s]==' ') ++s; size_t q = line.find(' ', s); if (q == std::string::npos) { tok = line.substr(s); p = line.size(); return true; } tok = line.substr(s, q-s); p = q+1; return true; };
      std::string key_len_s;
      nextTok(key_len_s);
      int klen = std::stoi(key_len_s);
      std::string key = line.substr(p, static_cast<size_t>(klen));
      p += static_cast<size_t>(klen) + 1;
      std::string val_len_s;
      nextTok(val_len_s);
      int vlen = std::stoi(val_len_s);
      std::string val = line.substr(p, static_cast<size_t>(vlen));
      p += static_cast<size_t>(vlen) + 1;
      std::string exp_s;
      nextTok(exp_s);
      int64_t exp = std::stoll(exp_s);
      store.setWithExpireAtMs(key, val, exp);
    }
    // HASH section
    if (!readLine(line))
    {
      err = "no hash section";
      return false;
    }
    if (line.rfind("HASH ", 0) != 0)
    {
      err = "no hash tag";
      return false;
    }
    int hash_count = std::stoi(line.substr(5));
    for (int i = 0; i < hash_count; ++i)
    {
      if (!readLine(line))
      {
        err = "trunc hash head";
        return false;
      }
      size_t p = 0;
      auto nextTok = [&](std::string &tok) -> bool
      { size_t s = p; while (s < line.size() && line[s]==' ') ++s; size_t q = line.find(' ', s); if (q == std::string::npos) { tok = line.substr(s); p = line.size(); return true; } tok = line.substr(s, q-s); p = q+1; return true; };
      std::string klen_s;
      nextTok(klen_s);
      int klen = std::stoi(klen_s);
      std::string key = line.substr(p, static_cast<size_t>(klen));
      p += static_cast<size_t>(klen) + 1;
      std::string exp_s;
      nextTok(exp_s);
      int64_t exp = std::stoll(exp_s);
      std::string nfields_s;
      nextTok(nfields_s);
      int nf = std::stoi(nfields_s);
      bool has_any = false;
      std::vector<std::pair<std::string, std::string>> fvs;
      fvs.reserve(nf);
      for (int j = 0; j < nf; ++j)
      {
        if (!readLine(line))
        {
          err = "trunc hash field";
          return false;
        }
        size_t q = 0;
        auto nextTok2 = [&](std::string &tok) -> bool
        { size_t s = q; while (s < line.size() && line[s]==' ') ++s; size_t x = line.find(' ', s); if (x == std::string::npos) { tok = line.substr(s); q = line.size(); return true; } tok = line.substr(s, x-s); q = x+1; return true; };
        std::string flen_s;
        nextTok2(flen_s);
        int flen = std::stoi(flen_s);
        std::string field = line.substr(q, static_cast<size_t>(flen));
        q += static_cast<size_t>(flen) + 1;
        std::string vlen_s;
        nextTok2(vlen_s);
        int vlen = std::stoi(vlen_s);
        std::string val = line.substr(q, static_cast<size_t>(vlen));
        fvs.emplace_back(std::move(field), std::move(val));
        has_any = true;
      }
      if (has_any)
      {
        for (const auto &fv : fvs)
          store.hset(key, fv.first, fv.second);
        if (exp >= 0)
          store.setHashExpireAtMs(key, exp);
      }
    }
    // ZSET section
    if (!readLine(line))
    {
      err = "no zset section";
      return false;
    }
    if (line.rfind("ZSET ", 0) != 0)
    {
      err = "no zset tag";
      return false;
    }
    int zset_count = std::stoi(line.substr(5));
    for (int i = 0; i < zset_count; ++i)
    {
      if (!readLine(line))
      {
        err = "trunc zset head";
        return false;
      }
      size_t p = 0;
      auto nextTok = [&](std::string &tok) -> bool
      { size_t s = p; while (s < line.size() && line[s]==' ') ++s; size_t q = line.find(' ', s); if (q == std::string::npos) { tok = line.substr(s); p = line.size(); return true; } tok = line.substr(s, q-s); p = q+1; return true; };
      std::string klen_s;
      nextTok(klen_s);
      int klen = std::stoi(klen_s);
      std::string key = line.substr(p, static_cast<size_t>(klen));
      p += static_cast<size_t>(klen) + 1;
      std::string exp_s;
      nextTok(exp_s);
      int64_t exp = std::stoll(exp_s);
      std::string nitems_s;
      nextTok(nitems_s);
      int ni = std::stoi(nitems_s);
      for (int j = 0; j < ni; ++j)
      {
        if (!readLine(line))
        {
          err = "trunc zset item";
          return false;
        }
        size_t q = 0;
        auto nextTok2 = [&](std::string &tok) -> bool
        { size_t s = q; while (s < line.size() && line[s]==' ') ++s; size_t x = line.find(' ', s); if (x == std::string::npos) { tok = line.substr(s); q = line.size(); return true; } tok = line.substr(s, x-s); q = x+1; return true; };
        std::string score_s;
        nextTok2(score_s);
        double sc = std::stod(score_s);
        std::string mlen_s;
        nextTok2(mlen_s);
        int ml = std::stoi(mlen_s);
        std::string member = line.substr(q, static_cast<size_t>(ml));
        store.zadd(key, sc, member);
      }
      if (exp >= 0)
        store.setZSetExpireAtMs(key, exp);
    }
    return true;
  }

} // namespace mini_redis
