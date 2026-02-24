#include "mini_redis/config_loader.hpp"

#include <cctype>
#include <fstream>
#include <sstream>

#include "mini_redis/config.hpp"

namespace mini_redis
{
  /*1. 工具函数：trim ()（字符串去空格）
  核心作用：清理配置行的首尾空格（比如 port = 6379 → port=6379），避免解析出错；
  设计细节：用 std::isspace 处理所有空白字符（空格、制表符、换行等），兼容性更好。
  */
  static std::string trim(const std::string &s)
  {
    size_t i = 0, j = s.size();
    // 跳过开头空格/制表符等空白字符
    while (i < j && std::isspace(static_cast<unsigned char>(s[i])))
      ++i;
    // 跳过结尾空白字符
    while (j > i && std::isspace(static_cast<unsigned char>(s[j - 1])))
      --j;
    return s.substr(i, j - i);
  }

  //2. 核心函数：loadConfigFromFile ()（配置加载主逻辑）
  bool loadConfigFromFile(const std::string &path, ServerConfig &cfg, std::string &err)
  {
    /*
      步骤 1：打开配置文件（容错处理）
      核心逻辑：打开文件失败时，填充错误信息并返回 false，容错性友好；
      对比 Redis：Redis 加载配置文件失败会直接打印错误并退出，逻辑一致。
    */
    std::ifstream in(path);
    if (!in.good())
    {
      err = "open config failed: " + path;
      return false;
    }

    /*
      步骤 2：逐行读取配置（跳过注释 / 空行）
      核心设计：
      记录行号：错误时能精准定位（如 invalid port at line 5）；
      跳过注释 / 空行：兼容 Redis 配置文件的注释风格（# 开头）；
      先 trim 再处理：避免空格干扰解析。
    */

    std::string line;
    int lineno = 0;
    while (std::getline(in, line))
    {
      ++lineno; // 记录行号，方便定位错误
      std::string t = trim(line);
      // 跳过空行 或 # 开头的注释行（兼容 Redis 配置风格）
      if (t.empty() || t[0] == '#')
        continue;

      //步骤 3：分割 key=value（核心解析逻辑）
      //核心逻辑：按 = 分割键值对，且对 key/value 分别 trim，兼容 “松散格式”（如 aof.mode = everysec）；
      //容错处理：无 = 的行直接报错，避免解析混乱。
      auto pos = t.find('=');
      if (pos == std::string::npos)
      {
        err = "invalid line " + std::to_string(lineno);
        return false;
      }
      // 分割并再次 trim，处理 key/value 两侧的空格（如 port = 6379 → key=port, val=6379）
      std::string key = trim(t.substr(0, pos));
      std::string val = trim(t.substr(pos + 1));

      /*步骤 4：按 key 映射到 ServerConfig（核心映射逻辑）
      4.1 服务端基础配置
      核心设计：
      数字类型（port）用 try-catch 捕获转换异常，避免程序崩溃；
      字符串类型（bind_address）直接赋值，无需转换。
      */
      if (key == "port")
      {
        try
        {
          cfg.port = static_cast<uint16_t>(std::stoi(val));
        }
        catch (...)
        {
          err = "invalid port at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "bind_address")
      {
        cfg.bind_address = val;
      }
      /*4.2 AOF 模块配置（全覆盖）
      核心设计：
      bool 类型兼容多格式：贴近 Redis 配置习惯（如 aof.enabled yes）；
      枚举类型严格校验：非法值直接报错，避免配置无效；
      大数字（batch_bytes）用 stoull 转换为 size_t，适配文件大小场景。
      */
      else if (key == "aof.enabled")
      {
         // bool 类型兼容 1/true/yes 三种写法，贴近 Redis 配置习惯
        cfg.aof.enabled = (val == "1" || val == "true" || val == "yes");
      }
      else if (key == "aof.mode")
      {
        // 枚举类型映射：no/everysec/always → AofMode 枚举
        if (val == "no")
          cfg.aof.mode = AofMode::kNo;
        else if (val == "everysec")
          cfg.aof.mode = AofMode::kEverySec;
        else if (val == "always")
          cfg.aof.mode = AofMode::kAlways;
        else
        {
          err = "invalid aof.mode at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.dir")
      {
        cfg.aof.dir = val;
      }
      else if (key == "aof.filename")
      {
        cfg.aof.filename = val;
      }
      else if (key == "aof.batch_bytes")
      {
        try
        {
          cfg.aof.batch_bytes = static_cast<size_t>(std::stoull(val));
        }
        catch (...)
        {
          err = "invalid aof.batch_bytes at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.batch_wait_us")
      {
        try
        {
          cfg.aof.batch_wait_us = std::stoi(val);
        }
        catch (...)
        {
          err = "invalid aof.batch_wait_us at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.prealloc_bytes")
      {
        try
        {
          cfg.aof.prealloc_bytes = static_cast<size_t>(std::stoull(val));
        }
        catch (...)
        {
          err = "invalid aof.prealloc_bytes at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.sync_interval_ms")
      {
        try
        {
          cfg.aof.sync_interval_ms = std::stoi(val);
        }
        catch (...)
        {
          err = "invalid aof.sync_interval_ms at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.use_sync_file_range")
      {
        cfg.aof.use_sync_file_range = (val == "1" || val == "true" || val == "yes");
      }
      else if (key == "aof.sfr_min_bytes")
      {
        try
        {
          cfg.aof.sfr_min_bytes = static_cast<size_t>(std::stoull(val));
        }
        catch (...)
        {
          err = "invalid aof.sfr_min_bytes at line " + std::to_string(lineno);
          return false;
        }
      }
      else if (key == "aof.fadvise_dontneed_after_sync")
      {
        cfg.aof.fadvise_dontneed_after_sync = (val == "1" || val == "true" || val == "yes");
      }
      else if (key == "rdb.enabled")
      {
        cfg.rdb.enabled = (val == "1" || val == "true" || val == "yes");
      }
      else if (key == "rdb.dir")
      {
        cfg.rdb.dir = val;
      }
      else if (key == "rdb.filename")
      {
        cfg.rdb.filename = val;
      }
      else if (key == "replica.enabled")
      {
        cfg.replica.enabled = (val == "1" || val == "true" || val == "yes");
      }
      else if (key == "replica.master_host")
      {
        cfg.replica.master_host = val;
      }
      else if (key == "replica.master_port")
      {
        try
        {
          cfg.replica.master_port = static_cast<uint16_t>(std::stoi(val));
        }
        catch (...)
        {
          err = "invalid replica.master_port at line " + std::to_string(lineno);
          return false;
        }
      }
      else
      {
        // ignore unknown keys for forward compatibility
      }
    }
    return true;
  }

} // namespace mini_redis
