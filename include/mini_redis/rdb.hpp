#pragma once

#include <string>

#include "mini_redis/config.hpp"

namespace mini_redis
{

  class KeyValueStore;

  class Rdb
  {
  public:
   // 空构造：默认初始化，后续通过setOptions设置配置
    Rdb() = default;
    // 带配置的构造：直接传入RDB配置（文件路径、是否启用等）
    explicit Rdb(const RdbOptions &opts) : opts_(opts) {}
    // 动态更新配置
    void setOptions(const RdbOptions &opts) { opts_ = opts; }
    //生成 RDB 快照（核心写操作）
    bool save(const KeyValueStore &store, std::string &err) const;
    //加载 RDB 快照（核心读操作）
    bool load(KeyValueStore &store, std::string &err) const;
    //path()：返回 RDB 文件完整路径
    std::string path() const;

  private:
    RdbOptions opts_{};
  };

} // namespace mini_redis
