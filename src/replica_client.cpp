#include "mini_redis/replica_client.hpp"

#include "mini_redis/resp.hpp"
#include "mini_redis/kv.hpp"
#include "mini_redis/rdb.hpp"
#include "mini_redis/state.hpp"
#include "mini_redis/aof.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>

using mini_redis::g_store;

namespace mini_redis
{

  ReplicaClient::ReplicaClient(const ServerConfig &cfg) : cfg_(cfg) {}
  ReplicaClient::~ReplicaClient() { stop(); }

  void ReplicaClient::start()
  {
    if (!cfg_.replica.enabled)
      return;
    running_ = true;
    th_ = std::thread([this]
                      { threadMain(); });
  }

  void ReplicaClient::stop()
  {
    if (th_.joinable())
    {
      running_ = false;
      th_.join();
    }
  }

  void ReplicaClient::threadMain()
  {
    //步骤 1：初始化 + 连接主节点,核心逻辑：从节点主动发起 TCP 连接，接入主节点，这是主从复制的第一步。
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0)
      return;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(cfg_.replica.master_port);
    ::inet_pton(AF_INET, cfg_.replica.master_host.c_str(), &addr.sin_addr);
    if (::connect(fd, (sockaddr *)&addr, sizeof(addr)) < 0)
    {
      ::close(fd);
      return;
    }
    //步骤 2：发送同步命令（SYNC/PSYNC）
    std::string first;
    if (last_offset_ > 0)
    {
      // 有偏移量：PSYNC 断点续传（增量同步）
      first = toRespArray({std::string("PSYNC"), std::to_string(last_offset_)});
    }
    else
    {
      // 无偏移量：SYNC 全量同步
      first = toRespArray({std::string("SYNC")});
    }
    ::send(fd, first.data(), first.size(), 0);

    //步骤 3：接收并解析主节点数据（全量 + 增量）
    //核心逻辑：用 RespParser 解析主节点返回的 RESP 数据，区分 “RDB 全量快照” 和 “增量命令”。
    RespParser parser;
    std::string buf(8192, '\0');
    while (running_)
    {
      ssize_t r = ::recv(fd, buf.data(), buf.size(), 0); // 阻塞接收数据
      if (r <= 0)
        break;
      parser.append(std::string_view(buf.data(), static_cast<size_t>(r)));
      // 解析RESP数据
      while (true)
      {
        auto v = parser.tryParseOne();
        if (!v.has_value())
          break;

        /*步骤 4：处理全量同步（RDB 快照）
          核心设计：
          主节点将 RDB 快照封装为 RESP BulkString 发送；
          从节点写入临时文件，调用 Rdb::load() 恢复数据（复用已实现的 RDB 模块）；
          这一步完成 “全量同步”，让从节点和主节点数据基线一致。
        */
        if (v->type == RespType::kBulkString)
        {
          // BulkString 类型：主节点发送的 RDB 快照内容
          RdbOptions ropts = cfg_.rdb;
          if (!ropts.enabled)
            ropts.enabled = true;
          Rdb r(ropts);
          std::string path = r.path();
          FILE *f = ::fopen(path.c_str(), "wb");
          if (!f)
            return;
          fwrite(v->bulk.data(), 1, v->bulk.size(), f); // 写入临时RDB文件
          fclose(f);
          std::string err;
          r.load(g_store, err); // 加载RDB，恢复全量数据
        }
        /*步骤 5：处理增量同步（命令广播）
          核心设计：
          主节点将新执行的写命令广播为 RESP Array；
          从节点解析命令并直接调用 KeyValueStore 接口执行；
          这一步完成 “增量同步”，让从节点实时跟随主节点数据变化。
        */
        else if (v->type == RespType::kArray)
        {
          //// Array 类型：主节点广播的写命令
          if (v->array.empty())
            continue;
          std::string cmd;
          for (char c : v->array[0].bulk)
            cmd.push_back(static_cast<char>(::toupper(c)));
          // 解析并执行核心命令，保持和主节点一致
          if (cmd == "SET" && v->array.size() == 3)
          {
            g_store.set(v->array[1].bulk, v->array[2].bulk);
          }
          else if (cmd == "DEL" && v->array.size() >= 2)
          {
            std::vector<std::string> keys;
            for (size_t i = 1; i < v->array.size(); ++i)
              keys.emplace_back(v->array[i].bulk);
            g_store.del(keys);
          }
          else if (cmd == "EXPIRE" && v->array.size() == 3)
          {
            int64_t s = std::stoll(v->array[2].bulk);
            g_store.expire(v->array[1].bulk, s);
          }
          else if (cmd == "HSET" && v->array.size() == 4)
          {
            g_store.hset(v->array[1].bulk, v->array[2].bulk, v->array[3].bulk);
          }
          else if (cmd == "HDEL" && v->array.size() >= 3)
          {
            std::vector<std::string> fs;
            for (size_t i = 2; i < v->array.size(); ++i)
              fs.emplace_back(v->array[i].bulk);
            g_store.hdel(v->array[1].bulk, fs);
          }
          else if (cmd == "ZADD" && v->array.size() == 4)
          {
            double sc = std::stod(v->array[2].bulk);
            g_store.zadd(v->array[1].bulk, sc, v->array[3].bulk);
          }
          else if (cmd == "ZREM" && v->array.size() >= 3)
          {
            std::vector<std::string> ms;
            for (size_t i = 2; i < v->array.size(); ++i)
              ms.emplace_back(v->array[i].bulk);
            g_store.zrem(v->array[1].bulk, ms);
          }
          //步骤 6：更新复制偏移量（断点续传）
          //核心设计：主节点定期发送当前偏移量，从节点更新 last_offset_，断线重连时用 PSYNC 断点续传。
          else if (v->type == RespType::kSimpleString)
          {
            // parse +OFFSET <num>
            const std::string &s = v->bulk;
            if (s.rfind("OFFSET ", 0) == 0)
            {
              try
              {
                last_offset_ = std::stoll(s.substr(8));
              }
              catch (...)
              {
              }
            }
          }
        }
      }
    }
    ::close(fd);
  }

} // namespace mini_redis
