#include "mini_redis/server.hpp"

#include "mini_redis/resp.hpp"
#include "mini_redis/kv.hpp"
#include "mini_redis/config.hpp"
#include "mini_redis/log.hpp"
#include "mini_redis/aof.hpp"
#include "mini_redis/rdb.hpp"
#include "mini_redis/replica_client.hpp"
#include "mini_redis/state.hpp"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <sys/timerfd.h>
#include <netinet/tcp.h>
#include <sys/uio.h>
#include <unistd.h>

#include <cstring>
#include <cctype>
#include <iostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace mini_redis
{

  // ServerConfig moved to config.hpp

  namespace // 匿名命名空间：限定这些函数/结构体只在当前文件可见，避免链接冲突（工程素养：作用域隔离）
  {
        /**
     * 设置文件描述符为非阻塞模式（高性能网络编程核心）
     * @param fd 要设置的文件描述符
     * @return 成功返回0，失败返回-1
     * 设计思路：
     *  1. 先获取fd原有标志，再追加O_NONBLOCK，保留原有属性（如O_RDWR）
     *  2. 非阻塞模式避免read/write/accept等调用阻塞事件循环，是Reactor模式的基础
     */
    int set_nonblocking(int fd)
    {
      // 获取fd当前的状态标志（F_GETFL = 获取文件状态标志）
      int flags = fcntl(fd, F_GETFL, 0);
      if (flags < 0)
        return -1;
      // 追加O_NONBLOCK标志，设置为非阻塞模式（|= 保留原有标志）
      if (fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        return -1;
      return 0;
    }
    /**
     * 向epoll实例中添加fd及监听事件（封装epoll_ctl，减少重复代码）
     * @param epfd epoll实例的文件描述符
     * @param fd 要监听的文件描述符
     * @param events 要监听的事件（如EPOLLIN | EPOLLET）
     * @return 成功返回0，失败返回-1
     * 设计思路：
     *  1. 封装epoll_ctl的EPOLL_CTL_ADD操作，简化调用逻辑
     *  2. epoll_event用{}初始化，避免野值导致的事件关联错误
     */
    int add_epoll(int epfd, int fd, uint32_t events)
    {
      epoll_event ev{}; //值初始化，所有成员置0（避免data/fd残留随机值）
      ev.events = events; //设置要监听的事件（如读事件+边缘触发）
      ev.data.fd = fd; //关联fd，事件触发时可通过epoll_event拿到该fd
      return epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev); //// 修改fd的监听事件
    }

    /**
     * 修改epoll实例中fd的监听事件（封装epoll_ctl，减少重复代码）
     * @param epfd epoll实例的文件描述符
     * @param fd 要修改的文件描述符
     * @param events 新的监听事件
     * @return 成功返回0，失败返回-1
     * 设计思路：
     *  1. 封装epoll_ctl的EPOLL_CTL_MOD操作，用于fd事件类型变更（如读→写）
     *  2. 和add_epoll逻辑统一，降低使用成本
     */ 
    int mod_epoll(int epfd, int fd, uint32_t events)
    {
      epoll_event ev{}; // 值初始化，避免野值
      ev.events = events;
      ev.data.fd = fd;
      return epoll_ctl(epfd, EPOLL_CTL_MOD, fd, &ev); // 修改fd的监听事件
    }

    /**
   * 客户端连接的状态封装结构体（非阻塞网络编程核心）
   * 作用：管理单个客户端连接的全量状态，包括读写缓冲区、解析状态、发送进度
   */
    struct Conn
    {
      int fd = -1; // 客户端fd，初始-1（无效值，便于判断是否初始化）
      std::string in = ""; // 读缓冲区：存放从客户端读取的未解析RESP协议数据
      std::vector<std::string> out_chunks = {}; // 写缓冲区：待发送的响应数据块（分片存储，支持大响应）
      size_t out_iov_idx = 0;                   // 当前发送到out_chunks的第几个数据块
      size_t out_offset = 0;                    // 当前数据块内的发送偏移（处理一次send发不完的情况）
      RespParser parser = {}; // RESP协议解析器：把in缓冲区的数据解析成命令（如SET/GET）
      bool is_replica = false; // 标记该连接是否是主从复制的从节点连接
    };
  } // namespace

  Server::Server(const ServerConfig &config) : config_(config) {}
  Server::~Server()
  {
    if (listen_fd_ >= 0)
      close(listen_fd_);
    if (epoll_fd_ >= 0)
      close(epoll_fd_);
  }
  /**
   * 初始化TCP监听套接字（服务端网络层第一步）
   * 核心流程：创建socket → 设置端口复用 → 绑定IP+端口 → 设置非阻塞 → 启动监听
   * @return 成功返回0，失败返回-1
   */
  int Server::setupListen()
  {
    // 1. 创建TCP套接字（AF_INET=IPv4，SOCK_STREAM=TCP，0=默认协议）
    // ::socket加全局作用域符，避免和类内同名函数冲突
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0)
    {
      std::perror("socket"); // 打印系统错误信息（如权限不足、资源耗尽）
      return -1;
    }

    // 2. 设置端口复用（SO_REUSEADDR）：解决服务重启时端口被TIME_WAIT占用的问题
    int yes = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    // 3. 初始化地址结构体（绑定IP+端口）
    sockaddr_in addr{};  // 值初始化，所有成员置0（避免野值）
    addr.sin_family = AF_INET; // IPv4协议族
    // 端口转换：主机字节序（小端）→ 网络字节序（大端），必须转换！
    addr.sin_port = htons(static_cast<uint16_t>(config_.port));
    // IP转换：字符串（如0.0.0.0）→ 网络字节序的整数，返回1表示成功
    if (inet_pton(AF_INET, config_.bind_address.c_str(), &addr.sin_addr) != 1)
    {
      MR_LOG("ERROR", "Invalid bind address: " << config_.bind_address);
      return -1;
    }
    // 4. 绑定套接字到指定IP+端口
    // reinterpret_cast转换地址类型（sockaddr_in→sockaddr），符合bind参数要求
    if (bind(listen_fd_, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) < 0)
    {
      std::perror("bind");// 常见错误：端口被占用、IP非法
      return -1;
    }
    // 5. 设置监听fd为非阻塞模式：避免accept()阻塞事件循环
    if (set_nonblocking(listen_fd_) < 0)
    {
      std::perror("fcntl");
      return -1;
    }
    // 6. 启动监听（512=监听队列长度，即未accept的连接最大数）
    // 队列长度设512，兼顾性能和系统限制（Linux默认上限128，需系统参数配合）
    if (listen(listen_fd_, 512) < 0)
    {
      std::perror("listen");
      return -1;
    }
    return 0; // 所有步骤成功，返回0
  }

    /**
   * 初始化epoll实例和定时器（事件驱动模型核心）
   * 核心流程：创建epoll → 加入监听fd → 创建定时器fd → 加入定时器fd
   * @return 成功返回0，失败返回-1
   */
  int Server::setupEpoll()
  {
    // 1. 创建epoll实例（epoll_create1(0) = epoll_create + EPOLL_CLOEXEC，进程exec时关闭fd）
    epoll_fd_ = epoll_create1(0);
    if (epoll_fd_ < 0)
    {
      std::perror("epoll_create1");
      return -1;
    }
    // 2. 将监听fd加入epoll，监听“读事件（EPOLLIN）+ 边缘触发（EPOLLET）”
    // EPOLLIN：有新连接待accept；EPOLLET：边缘触发，高性能核心（仅状态变化时触发）
    if (add_epoll(epoll_fd_, listen_fd_, EPOLLIN | EPOLLET) < 0)
    {
      std::perror("epoll_ctl add");
      return -1;
    }
    //3. 创建定时器fd（用于定期任务，如过期key清理）
    //CLOCK_MONOTONIC：单调时钟（不受系统时间修改影响）
    //TFD_NONBLOCK：非阻塞；TFD_CLOEXEC：进程exec时关闭fd
    timer_fd_ = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (timer_fd_ < 0)
    {
      std::perror("timerfd_create");
      return -1;
    }
    // 4. 设置定时器参数：200ms触发一次，周期性执行（Redis默认100ms，此处200ms兼顾性能）
    itimerspec its{};//值初始化，避免野值
    its.it_interval.tv_sec = 0;
    its.it_interval.tv_nsec = 200 * 1000 * 1000; // 200ms
    its.it_value = its.it_interval;//首次触发时间 = 周期
    if (timerfd_settime(timer_fd_, 0, &its, nullptr) < 0)
    {
      std::perror("timerfd_settime");
      return -1;
    }
    //5. 将定时器fd加入epoll，监听读事件（定时器到期时触发EPOLLIN）
    if (add_epoll(epoll_fd_, timer_fd_, EPOLLIN | EPOLLET) < 0)
    {
      std::perror("epoll_ctl add timer");
      return -1;
    }
    return 0; //所有步骤成功，返回0
  }

  KeyValueStore g_store;          // 全局KV存储实例（你之前吃透的核心）
  static AofLogger g_aof;         // 全局AOF日志器（持久化）
  static Rdb g_rdb;               // 全局RDB快照器（持久化）
  static std::vector<std::vector<std::string>> g_repl_queue; // 主从复制命令队列
  
  // 写缓冲区状态判断，判断某个客户端连接是否有 “待发送的响应数据”；
  static inline bool has_pending(const Conn &c)
  {
    return c.out_iov_idx < c.out_chunks.size() || (c.out_iov_idx == c.out_chunks.size() && c.out_offset != 0);
  }

  // 非阻塞发送响应，这是非阻塞网络编程中 “写数据” 的核心函数，解决 “一次 send/writev 发不完大响应” 的问题，
  //逻辑和 Redis 的 writeToClient 高度对齐：2
  static void try_flush_now(int fd, Conn &c, uint32_t &ev)
  {
    while (has_pending(c)) // 只要有待发送数据，就循环尝试发送
    {
      const size_t max_iov = 64;
      struct iovec iov[max_iov];// 分散/聚合IO（一次发多个缓冲区）
      int iovcnt = 0;
      size_t idx = c.out_iov_idx;
      size_t off = c.out_offset;
       // 第一步：组装iovec数组（把待发送的响应块映射到iov）
      while (idx < c.out_chunks.size() && iovcnt < (int)max_iov)
      {
        const std::string &s = c.out_chunks[idx];
        const char *base = s.data();
        size_t len = s.size();
        if (off >= len) // 当前块已发完，跳转到下一块
        {
          ++idx;
          off = 0;
          continue;
        }
         // 填充iov：指向当前块的未发送部分
        iov[iovcnt].iov_base = (void *)(base + off);
        iov[iovcnt].iov_len = len - off;
        ++iovcnt;
        ++idx;
        off = 0;
      }
      if (iovcnt == 0) // 无数据可发，退出循环
        break;
      // 第二步：调用writev发送数据（分散/聚合IO，比多次write高效）
      ssize_t w = ::writev(fd, iov, iovcnt);
      if (w > 0) // 发送成功，更新发送进度
      {
        size_t rem = (size_t)w; // 已发送的字节数
        while (rem > 0 && c.out_iov_idx < c.out_chunks.size())
        {
          std::string &s = c.out_chunks[c.out_iov_idx];
          size_t avail = s.size() - c.out_offset;  // 当前块剩余未发送字节
          if (rem < avail)  // 只发了当前块的一部分
          {
            c.out_offset += rem;// 更新当前块的偏移量
            rem = 0;
          }
          else  // 发完当前块，继续下一块
          {
            rem -= avail;
            c.out_offset = 0;
            ++c.out_iov_idx; // 跳转到下一个响应块
          }
        }
         // 所有响应块都发完，清空写缓冲区
        if (c.out_iov_idx >= c.out_chunks.size())
        {
          c.out_chunks.clear();
          c.out_iov_idx = 0;
          c.out_offset = 0;
        }
      }
      else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
      {
        // 发送缓冲区满（EAGAIN），需要等EPOLLOUT事件再发，退出循环
        break;
      }
      else
      {
        // 其他错误（如客户端断开），标记连接关闭
        std::perror("writev");
        ev |= EPOLLRDHUP;
        break;
      }
    }
  }
  //把响应加入写缓冲区，业务层执行完命令后，把序列化后的 RESP 响应加入客户端的写缓冲区；
  static inline void enqueue_out(Conn &c, std::string s)
  {
    if (!s.empty())
      c.out_chunks.emplace_back(std::move(s));
  }

  // 主从复制积压缓冲区相关
  static std::string g_repl_backlog;       // 复制积压缓冲区（存储最近4MB的命令字节流）
  static const size_t kReplBacklogCap = 4 * 1024 * 1024; // 缓冲区容量4MB
  static int64_t g_repl_offset = 0;        // 主节点已产生的总字节数（同步偏移量）
  static int64_t g_backlog_start_offset = 0; // 积压缓冲区第一个字节的偏移量

  // 主从复制积压缓冲区：
  static void appendToBacklog(const std::string &data)
  {
    if (g_repl_backlog.size() + data.size() <= kReplBacklogCap)
    {
      // 缓冲区未满，直接追加
      g_repl_backlog.append(data);
    }
    else
    {
      size_t need = data.size();
      if (need >= kReplBacklogCap)
      {
        // 新数据超过缓冲区容量，直接替换为最后4MB
        g_repl_backlog.assign(data.data() + (need - kReplBacklogCap), kReplBacklogCap);
      }
      else
      {
        // 缓冲区满，先删除旧数据，再追加新数据
        size_t drop = (g_repl_backlog.size() + need) - kReplBacklogCap;
        g_repl_backlog.erase(0, drop);
        g_repl_backlog.append(data);
      }
    }
    // 更新积压缓冲区的起始偏移量
    g_backlog_start_offset = g_repl_offset - static_cast<int64_t>(g_repl_backlog.size());
  }

  /*
  承接 RespParser 解析后的结构化命令，调用 KeyValueStore 执行具体逻辑，同时处理 AOF 持久化、主从复制广播，
  最后返回符合 RESP 规范的响应。
  */
  static std::string handle_command(const RespValue &v, const std::string *raw)
  {
    //Redis 所有命令都是 kArray 类型（如 SET key value → *3\r\n$3\r\nSET\r\n...），非数组直接返回错误；
    if (v.type != RespType::kArray || v.array.empty())
      return respError("ERR protocol error");
    const auto &head = v.array[0];
    if (head.type != RespType::kBulkString && head.type != RespType::kSimpleString)
      return respError("ERR wrong type");
    std::string cmd;
    cmd.reserve(head.bulk.size());
    for (char c : head.bulk)
      cmd.push_back(static_cast<char>(::toupper(c)));

    if (cmd == "PING")
    {
      if (v.array.size() <= 1)
        return respSimpleString("PONG");
      if (v.array.size() == 2 && v.array[1].type == RespType::kBulkString)
        return respBulk(v.array[1].bulk);
      return respError("ERR wrong number of arguments for 'PING'");
    }
    if (cmd == "ECHO")
    {
      if (v.array.size() == 2 && v.array[1].type == RespType::kBulkString)
        return respBulk(v.array[1].bulk);
      return respError("ERR wrong number of arguments for 'ECHO'");
    }
    if (cmd == "SET")
    {
      //1. 基础参数个数校验：SET 至少需要 key + value 两个参数，所以数组长度≥3
      if (v.array.size() < 3)
        return respError("ERR wrong number of arguments for 'SET'");
      //2. 参数类型校验：key 和 value 必须是 BulkString（Redis 规范）
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString)
        return respError("ERR syntax");
       // 3. 初始化过期时间：std::optional 表示“可选值”，默认无过期
      std::optional<int64_t> ttl_ms;
      // 4. 解析可选参数（EX/PX）：从数组第4个元素开始（索引3）
      size_t i = 3;
      while (i < v.array.size())
      {
        // 4.1 可选参数必须是 BulkString 类型
        if (v.array[i].type != RespType::kBulkString)
          return respError("ERR syntax");
        
        // 4.2 可选参数名转大写（兼容 ex/EX/px/PX）
        std::string opt;
        opt.reserve(v.array[i].bulk.size());
        for (char ch : v.array[i].bulk) opt.push_back(static_cast<char>(::toupper(ch)));
        // 4.3 处理 EX 选项（秒级过期）
        if (opt == "EX")
        {
          // 4.3.1 检查 EX 后是否有数值参数
          if (i + 1 >= v.array.size() || v.array[i + 1].type != RespType::kBulkString)
            return respError("ERR syntax");
          try {
            // 4.3.2 解析秒数，转为毫秒（KV层统一用毫秒管理过期）
            int64_t sec = std::stoll(v.array[i + 1].bulk);
            // 4.3.3 校验过期时间合法性（不能为负）
            if (sec < 0) return respError("ERR invalid expire time in SET");
            ttl_ms = sec * 1000;  // 转毫秒
          } catch (...) { 
            // 4.3.4 解析失败（非数字），返回标准错误
            return respError("ERR value is not an integer or out of range"); }
          i += 2; // 跳过 EX 和对应的数值，处理下一个参数
          continue;
        }
        // 4.4 处理 PX 选项（毫秒级过期）：逻辑和 EX 完全一致，只是不转单位
        else if (opt == "PX") // 毫秒级过期
        {
          if (i + 1 >= v.array.size() || v.array[i + 1].type != RespType::kBulkString)
            return respError("ERR syntax");
          try {
            int64_t ms = std::stoll(v.array[i + 1].bulk);
            if (ms < 0) return respError("ERR invalid expire time in SET");
            ttl_ms = ms;  // 直接用毫秒，无需转换
          } catch (...) { return respError("ERR value is not an integer or out of range"); }
          i += 2;
          continue;
        }
        // 4.5 不支持的选项（如 NX/XX），返回语法错误
        else
        {
          // unsupported option for now
          return respError("ERR syntax");
        }
      }
      // 5. 核心逻辑：调用 KV 存储的 set 接口，执行真正的写操作
      g_store.set(v.array[1].bulk, v.array[2].bulk, ttl_ms);
      // 6. AOF 持久化：保证命令落地，重启后可恢复
      if (raw)
        // 6.1 优先用原始字节（tryParseOneWithRaw 解析的），避免二次序列化
        g_aof.appendRaw(*raw);
      else
      {
        // 6.2 无原始字节时，将 RespValue 转为参数数组，序列化后写入
        std::vector<std::string> parts;
        parts.reserve(v.array.size());// 预分配内存
        for (const auto &e : v.array) 
          parts.push_back(e.bulk);
        g_aof.appendCommand(parts);
      }
      // 7. 主从复制：将命令加入复制队列，广播给从节点
      {
        std::vector<std::string> parts;
        parts.reserve(v.array.size());
        for (const auto &e : v.array)
          parts.push_back(e.bulk);
        g_repl_queue.push_back(std::move(parts));
      }
      return respSimpleString("OK");
    }
    if (cmd == "GET")
    {
      if (v.array.size() != 2)
        return respError("ERR wrong number of arguments for 'GET'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      auto val = g_store.get(v.array[1].bulk);
      if (!val.has_value())
        return respNullBulk();
      return respBulk(*val);
    }
    if (cmd == "KEYS")
    {
      // 允许 KEYS 或 KEYS <pattern>，未带 pattern 时等价 '*'
      std::string pattern = "*";
      if (v.array.size() == 2)
      {
        if (v.array[1].type == RespType::kBulkString || v.array[1].type == RespType::kSimpleString)
        {
          pattern = v.array[1].bulk;
        }
        else
        {
          return respError("ERR syntax");
        }
      }
      else if (v.array.size() != 1)
      {
        return respError("ERR wrong number of arguments for 'KEYS'");
      }
      // 仅支持 '*' 通配（返回所有 keys）。复杂模式可后续扩展。
      auto keys = g_store.listKeys();
      if (pattern != "*")
      {
        // 简易实现：不支持复杂 glob，直接返回空，或可实现简单前缀/后缀匹配
        // 这里先实现 '*'；其它模式后续扩展
        keys.clear();
      }
      std::string out = "*" + std::to_string(keys.size()) + "\r\n";
      for (const auto &k : keys)
        out += respBulk(k);
      return out;
    }
    if (cmd == "FLUSHALL")
    {
      if (v.array.size() != 1)
        return respError("ERR wrong number of arguments for 'FLUSHALL'");
      // 清空所有数据结构
      {
        // 直接使用快照删除，更安全的是在 KV 层提供 clear 接口
        auto s1 = g_store.snapshot();
        std::vector<std::string> keys;
        keys.reserve(s1.size());
        for (const auto &kvp : s1)
          keys.push_back(kvp.first);
        g_store.del(keys);
      }
      {
        auto s2 = g_store.snapshotHash();
        for (const auto &kvp : s2)
        {
          std::vector<std::string> flds;
          for (const auto &fv : kvp.second.fields)
            flds.push_back(fv.first);
          g_store.hdel(kvp.first, flds);
        }
      }
      {
        auto s3 = g_store.snapshotZSet();
        for (const auto &flat : s3)
        {
          std::vector<std::string> mems;
          mems.reserve(flat.items.size());
          for (const auto &it : flat.items)
            mems.push_back(it.second);
          g_store.zrem(flat.key, mems);
        }
      }
      // AOF 记录
      if (raw)
        g_aof.appendRaw(*raw);
      else
        g_aof.appendCommand({"FLUSHALL"});
      // 复制广播
      g_repl_queue.push_back({"FLUSHALL"});
      return respSimpleString("OK");
    }
    if (cmd == "DEL")
    {
      if (v.array.size() < 2)
        return respError("ERR wrong number of arguments for 'DEL'");
      std::vector<std::string> keys;
      keys.reserve(v.array.size() - 1);
      for (size_t i = 1; i < v.array.size(); ++i)
      {
        if (v.array[i].type != RespType::kBulkString)
          return respError("ERR syntax");
        keys.emplace_back(v.array[i].bulk);
      }
      int removed = g_store.del(keys);
      if (removed > 0)
      {
        std::vector<std::string> parts;
        parts.reserve(1 + keys.size());
        parts.emplace_back("DEL");
        for (auto &k : keys)
          parts.emplace_back(k);
        if (raw)
          g_aof.appendRaw(*raw);
        else
          g_aof.appendCommand(parts);
        g_repl_queue.push_back(parts);
      }
      return respInteger(removed);
    }
    if (cmd == "EXISTS")
    {
      if (v.array.size() != 2)
        return respError("ERR wrong number of arguments for 'EXISTS'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      bool ex = g_store.exists(v.array[1].bulk);
      return respInteger(ex ? 1 : 0);
    }
    if (cmd == "EXPIRE")
    {
      if (v.array.size() != 3)
        return respError("ERR wrong number of arguments for 'EXPIRE'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString)
        return respError("ERR syntax");
      try
      {
        int64_t seconds = std::stoll(v.array[2].bulk);
        bool ok = g_store.expire(v.array[1].bulk, seconds);
        if (ok)
        {
          if (raw)
            g_aof.appendRaw(*raw);
          else
            g_aof.appendCommand({"EXPIRE", v.array[1].bulk, std::to_string(seconds)});
        }
        if (ok)
          g_repl_queue.push_back({"EXPIRE", v.array[1].bulk, std::to_string(seconds)});
        return respInteger(ok ? 1 : 0);
      }
      catch (...)
      {
        return respError("ERR value is not an integer or out of range");
      }
    }
    if (cmd == "TTL")
    {
      if (v.array.size() != 2)
        return respError("ERR wrong number of arguments for 'TTL'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      int64_t t = g_store.ttl(v.array[1].bulk);
      return respInteger(t);
    }
    if (cmd == "HSET")
    {
      if (v.array.size() != 4)
        return respError("ERR wrong number of arguments for 'HSET'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString || v.array[3].type != RespType::kBulkString)
        return respError("ERR syntax");
      int created = g_store.hset(v.array[1].bulk, v.array[2].bulk, v.array[3].bulk);
      if (raw)
        g_aof.appendRaw(*raw);
      else
        g_aof.appendCommand({"HSET", v.array[1].bulk, v.array[2].bulk, v.array[3].bulk});
      g_repl_queue.push_back({"HSET", v.array[1].bulk, v.array[2].bulk, v.array[3].bulk});
      return respInteger(created);
    }
    if (cmd == "HGET")
    {
      if (v.array.size() != 3)
        return respError("ERR wrong number of arguments for 'HGET'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString)
        return respError("ERR syntax");
      auto val = g_store.hget(v.array[1].bulk, v.array[2].bulk);
      if (!val.has_value())
        return respNullBulk();
      return respBulk(*val);
    }
    if (cmd == "HDEL")
    {
      if (v.array.size() < 3)
        return respError("ERR wrong number of arguments for 'HDEL'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      std::vector<std::string> fields;
      for (size_t i = 2; i < v.array.size(); ++i)
      {
        if (v.array[i].type != RespType::kBulkString)
          return respError("ERR syntax");
        fields.emplace_back(v.array[i].bulk);
      }
      int removed = g_store.hdel(v.array[1].bulk, fields);
      if (removed > 0)
      {
        std::vector<std::string> parts;
        parts.reserve(2 + fields.size());
        parts.emplace_back("HDEL");
        parts.emplace_back(v.array[1].bulk);
        for (auto &f : fields)
          parts.emplace_back(f);
        if (raw)
          g_aof.appendRaw(*raw);
        else
          g_aof.appendCommand(parts);
        g_repl_queue.push_back(parts);
      }
      return respInteger(removed);
    }
    if (cmd == "HEXISTS")
    {
      if (v.array.size() != 3)
        return respError("ERR wrong number of arguments for 'HEXISTS'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString)
        return respError("ERR syntax");
      bool ex = g_store.hexists(v.array[1].bulk, v.array[2].bulk);
      return respInteger(ex ? 1 : 0);
    }
    if (cmd == "HGETALL")
    {
      if (v.array.size() != 2)
        return respError("ERR wrong number of arguments for 'HGETALL'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      auto flat = g_store.hgetallFlat(v.array[1].bulk);
      RespValue arr;
      arr.type = RespType::kArray;
      arr.array.reserve(flat.size());
      std::string out = "*" + std::to_string(flat.size()) + "\r\n";
      for (const auto &s : flat)
      {
        out += respBulk(s);
      }
      return out;
    }
    if (cmd == "HLEN")
    {
      if (v.array.size() != 2)
        return respError("ERR wrong number of arguments for 'HLEN'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      int n = g_store.hlen(v.array[1].bulk);
      return respInteger(n);
    }
    if (cmd == "ZADD")
    {
      if (v.array.size() != 4)
        return respError("ERR wrong number of arguments for 'ZADD'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString || v.array[3].type != RespType::kBulkString)
        return respError("ERR syntax");
      try
      {
        double sc = std::stod(v.array[2].bulk);
        int added = g_store.zadd(v.array[1].bulk, sc, v.array[3].bulk);
        if (raw)
          g_aof.appendRaw(*raw);
        else
          g_aof.appendCommand({"ZADD", v.array[1].bulk, v.array[2].bulk, v.array[3].bulk});
        g_repl_queue.push_back({"ZADD", v.array[1].bulk, v.array[2].bulk, v.array[3].bulk});
        return respInteger(added);
      }
      catch (...)
      {
        return respError("ERR value is not a valid float");
      }
    }
    if (cmd == "ZREM")
    {
      if (v.array.size() < 3)
        return respError("ERR wrong number of arguments for 'ZREM'");
      if (v.array[1].type != RespType::kBulkString)
        return respError("ERR syntax");
      std::vector<std::string> members;
      for (size_t i = 2; i < v.array.size(); ++i)
      {
        if (v.array[i].type != RespType::kBulkString)
          return respError("ERR syntax");
        members.emplace_back(v.array[i].bulk);
      }
      int removed = g_store.zrem(v.array[1].bulk, members);
      if (removed > 0)
      {
        std::vector<std::string> parts;
        parts.reserve(2 + members.size());
        parts.emplace_back("ZREM");
        parts.emplace_back(v.array[1].bulk);
        for (auto &m : members)
          parts.emplace_back(m);
        if (raw)
          g_aof.appendRaw(*raw);
        else
          g_aof.appendCommand(parts);
        g_repl_queue.push_back(parts);
      }
      return respInteger(removed);
    }
    if (cmd == "ZRANGE")
    {
      if (v.array.size() != 4)
        return respError("ERR wrong number of arguments for 'ZRANGE'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString || v.array[3].type != RespType::kBulkString)
        return respError("ERR syntax");
      try
      {
        int64_t start = std::stoll(v.array[2].bulk);
        int64_t stop = std::stoll(v.array[3].bulk);
        auto members = g_store.zrange(v.array[1].bulk, start, stop);
        std::string out = "*" + std::to_string(members.size()) + "\r\n";
        for (const auto &m : members)
          out += respBulk(m);
        return out;
      }
      catch (...)
      {
        return respError("ERR value is not an integer or out of range");
      }
    }
    if (cmd == "ZSCORE")
    {
      if (v.array.size() != 3)
        return respError("ERR wrong number of arguments for 'ZSCORE'");
      if (v.array[1].type != RespType::kBulkString || v.array[2].type != RespType::kBulkString)
        return respError("ERR syntax");
      auto s = g_store.zscore(v.array[1].bulk, v.array[2].bulk);
      if (!s.has_value())
        return respNullBulk();
      return respBulk(std::to_string(*s));
    }
    if (cmd == "BGSAVE" || cmd == "SAVE")
    {
      if (v.array.size() != 1)
        return respError("ERR wrong number of arguments for 'BGSAVE'");
      std::string err;
      if (!g_rdb.save(g_store, err))
      {
        return respError(std::string("ERR rdb save failed: ") + err);
      }
      return respSimpleString("OK");
    }
    if (cmd == "BGREWRITEAOF")
    {
      if (v.array.size() != 1)
        return respError("ERR wrong number of arguments for 'BGREWRITEAOF'");
      std::string err;
      if (!g_aof.isEnabled())
        return respError("ERR AOF disabled");
      if (!g_aof.bgRewrite(g_store, err))
      {
        return respError(std::string("ERR ") + err);
      }
      return respSimpleString("OK");
    }
    if (cmd == "CONFIG")
    {
      if (v.array.size() < 2)
        return respError("ERR wrong number of arguments for 'CONFIG'");
      if (v.array[1].type != RespType::kBulkString && v.array[1].type != RespType::kSimpleString)
        return respError("ERR syntax");
      std::string sub;
      for (char c : v.array[1].bulk)
        sub.push_back(static_cast<char>(::toupper(c)));
      if (sub == "GET")
      {
        // 允许 CONFIG GET 与 CONFIG GET <pattern>（未提供时默认 "*")
        std::string pattern = "*";
        if (v.array.size() >= 3)
        {
          if (v.array[2].type != RespType::kBulkString && v.array[2].type != RespType::kSimpleString)
            return respError("ERR wrong number of arguments for 'CONFIG GET'");
          pattern = v.array[2].bulk;
        }
        else if (v.array.size() != 2)
        {
          return respError("ERR wrong number of arguments for 'CONFIG GET'");
        }
        auto match = [&](const std::string &k) -> bool {
          if (pattern == "*") return true;
          return pattern == k;
        };
        std::vector<std::pair<std::string, std::string>> kvs;
        // minimal set to satisfy tooling
        kvs.emplace_back("appendonly", g_aof.isEnabled() ? "yes" : "no");
        std::string appendfsync;
        switch (g_aof.mode())
        {
        case AofMode::kNo:
          appendfsync = "no";
          break;
        case AofMode::kEverySec:
          appendfsync = "everysec";
          break;
        case AofMode::kAlways:
          appendfsync = "always";
          break;
        }
        kvs.emplace_back("appendfsync", appendfsync);
        kvs.emplace_back("dir", "./data");
        kvs.emplace_back("dbfilename", "dump.rdb");
        kvs.emplace_back("save", "");
        kvs.emplace_back("timeout", "0");
        kvs.emplace_back("databases", "16");
        kvs.emplace_back("maxmemory", "0");
        std::string body;
        size_t elems = 0;
        if (pattern == "*") {
          for (auto &p : kvs) { body += respBulk(p.first); body += respBulk(p.second); elems += 2; }
        } else {
          for (auto &p : kvs) { if (match(p.first)) { body += respBulk(p.first); body += respBulk(p.second); elems += 2; } }
        }
        return "*" + std::to_string(elems) + "\r\n" + body;
      }
      else if (sub == "RESETSTAT")
      {
        if (v.array.size() != 2)
          return respError("ERR wrong number of arguments for 'CONFIG RESETSTAT'");
        return respSimpleString("OK");
      }
      else
      {
        return respError("ERR unsupported CONFIG subcommand");
      }
    }
    if (cmd == "INFO")
    {
      // INFO [section] -> ignore section for now
      std::string info;
      info.reserve(512);
      info += "# Server\r\nredis_version:0.1.0\r\nrole:master\r\n";
      info += "# Clients\r\nconnected_clients:0\r\n";
      info += "# Stats\r\ntotal_connections_received:0\r\ntotal_commands_processed:0\r\ninstantaneous_ops_per_sec:0\r\n";
      info += "# Persistence\r\naof_enabled:";
      info += (g_aof.isEnabled() ? "1" : "0");
      info += "\r\naof_rewrite_in_progress:0\r\nrdb_bgsave_in_progress:0\r\n";
      info += "# Replication\r\nconnected_slaves:0\r\nmaster_repl_offset:" + std::to_string(g_repl_offset) + "\r\n";
      return respBulk(info);
    }
    return respError("ERR unknown command");
  }

  int Server::loop()
  {
    std::unordered_map<int, Conn> conns;// 存储所有客户端连接（fd → Conn对象）
    std::vector<epoll_event> events(128); // epoll_wait的事件数组，初始大小128
    while (true)//无限时间循环
    {
      // 1. 等待epoll事件（-1表示永久阻塞，直到有事件）
      int n = epoll_wait(epoll_fd_, events.data(), static_cast<int>(events.size()), -1);
      if (n < 0)
      {
        if (errno == EINTR) // 被信号中断，继续循环（如SIGINT）
          continue;
        std::perror("epoll_wait");
        return -1; // 其他错误，退出循环
      }
      for (int i = 0; i < n; ++i) // 遍历所有就绪事件
      {
        int fd = events[i].data.fd;// 事件对应的文件描述符
        uint32_t ev = events[i].events;// 事件类型（EPOLLIN/EPOLLOUT/EPOLLHUP等）
        if (fd == listen_fd_)
        {
          while (true) // 边缘触发：一次性处理所有待接受的连接
          {
            sockaddr_in cli{};
            socklen_t len = sizeof(cli);
            int cfd = accept(listen_fd_, reinterpret_cast<sockaddr *>(&cli), &len);
            if (cfd < 0)
            {
              if (errno == EAGAIN || errno == EWOULDBLOCK)// 没有更多连接，退出循环
                break;
              std::perror("accept");
              break; // 其他错误，退出
            }
            // 配置新连接：非阻塞 + 关闭Nagle算法（减少TCP延迟）
            set_nonblocking(cfd);
            int one = 1;
            setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
             // 将新连接加入epoll，监听EPOLLIN（读）+ ET + 断开事件
            add_epoll(epoll_fd_, cfd, EPOLLIN | EPOLLET | EPOLLRDHUP | EPOLLHUP);
            // 初始化Conn对象，加入连接管理器
            conns.emplace(cfd, Conn{cfd, std::string(), std::vector<std::string>{}, 0, 0, RespParser{}, false});
          }
          continue;
        }

        //处理定时任务事件（timer_fd_）
        if (fd == timer_fd_)
        {
          while (true)  // 边缘触发：读完所有定时器数据
          {
            uint64_t ticks;
            ssize_t _r = ::read(timer_fd_, &ticks, sizeof(ticks));
            if (_r < 0)
            {
              if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
              else
                break;
            }
            if (_r == 0)
              break;
          }
           // 核心定时任务：扫描并删除过期key（每次扫描64个，避免阻塞）
          g_store.expireScanStep(64);
          continue;
        }

        //处理客户端连接事件（核心业务逻辑）
        auto it = conns.find(fd);
        if (it == conns.end())
          continue;
        Conn &c = it->second;

        // 立即关闭：EPOLLHUP（连接挂断）/EPOLLERR（IO错误）
        if ((ev & EPOLLHUP) || (ev & EPOLLERR))
        {
          epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
          close(fd);
          conns.erase(it);
          continue;
        }

        //处理读事件（EPOLLIN：客户端发来了命令）
        if (ev & EPOLLIN)
        {
          char buf[4096];// 读缓冲区，4096是经典大小
          while (true)// 边缘触发：读完所有数据
          {
            ssize_t r = ::read(fd, buf, sizeof(buf));
            if (r > 0)
            {
              // 将读到的数据追加到解析器的缓冲区
              c.parser.append(std::string_view(buf, static_cast<size_t>(r)));
            }
            else if (r == 0) // 客户端关闭连接（FIN包）
            {
              ev |= EPOLLRDHUP;
              break;
            }
            else// 读错误
            {
              if (errno == EAGAIN || errno == EWOULDBLOCK)// 数据读完，退出循环

                break;
              std::perror("read");
              ev |= EPOLLRDHUP;
              break;
            }
          }
          // 解析RESP命令：循环解析所有完整的命令
          while (true)
          {
            auto maybe = c.parser.tryParseOneWithRaw(); // 解析一个完整命令（带原始字节）
            if (!maybe.has_value())
              break;// 没有完整命令，退出解析循环
            const RespValue &v = maybe->first;// 解析后的结构化命令
            const std::string &raw = maybe->second;// 原始字节（用于AOF）
            if (v.type == RespType::kError)// 解析失败，返回协议错误
            {
              enqueue_out(c, respError("ERR protocol error"));
            }
            else
            {
              // ========== 主从复制专属：拦截SYNC/PSYNC命令 ==========
              if (v.type == RespType::kArray && !v.array.empty() &&
                  (v.array[0].type == RespType::kBulkString || v.array[0].type == RespType::kSimpleString))
              {
                std::string cmd;
                cmd.reserve(v.array[0].bulk.size());
                for (char ch : v.array[0].bulk)
                  cmd.push_back(static_cast<char>(::toupper(ch)));
                 // 处理PSYNC（增量同步）
                if (cmd == "PSYNC")
                {
                   // PSYNC <offset>：从节点请求增量同步
                  if (v.array.size() == 2 && v.array[1].type == RespType::kBulkString)
                  {
                    int64_t want = 0;
                    try
                    {
                      want = std::stoll(v.array[1].bulk);
                    }
                    catch (...)
                    {
                      want = -1;
                    }
                    // 检查offset是否在复制积压缓冲区范围内
                    if (want >= g_backlog_start_offset && want <= g_repl_offset)
                    {
                      size_t start = static_cast<size_t>(want - g_backlog_start_offset);
                      if (start < g_repl_backlog.size())
                      {
                        c.is_replica = true; // 标记该连接为从节点
                         // 发送当前offset + 积压缓冲区的增量数据
                        std::string off = "+OFFSET " + std::to_string(g_repl_offset) + "\r\n";
                        enqueue_out(c, off);
                        enqueue_out(c, g_repl_backlog.substr(start));
                        continue;// 跳过普通命令处理
                      }
                    }
                  }
                  // 增量同步失败，降级为全量同步（SYNC）
                }
                // 处理SYNC（全量同步）
                if (cmd == "SYNC")
                {
                  // 生成RDB快照，发送给从节点
                  std::string err;
                  // Save to temp path and read back
                  RdbOptions tmp = config_.rdb;
                  if (!tmp.enabled)
                  {
                    tmp.enabled = true;
                  }
                  Rdb r(tmp);
                  if (!r.save(g_store, err))// 保存RDB失败
                  {
                    enqueue_out(c, respError("ERR sync save failed"));
                  }
                  else // 保存成功，读取RDB文件并发送
                  {
                    // read file
                    std::string path = r.path();
                    FILE *f = ::fopen(path.c_str(), "rb");
                    if (!f)
                    {
                      enqueue_out(c, respError("ERR open rdb"));
                    }
                    else
                    {
                      std::string content;
                      content.resize(0);
                      char rb[8192];
                      size_t m;
                      while ((m = fread(rb, 1, sizeof(rb), f)) > 0)
                        content.append(rb, m);
                      fclose(f);
                      enqueue_out(c, respBulk(content));// 发送RDB数据（BulkString）
                      c.is_replica = true; // 标记为从节点
                      // 发送当前 offset（简单实现：用 RESP 简单字符串）
                      std::string off = "+OFFSET " + std::to_string(g_repl_offset) + "\r\n";
                      enqueue_out(c, std::move(off));
                    }
                  }
                  continue;  // 跳过普通命令处理
                }
              }
                // ========== 普通命令处理 ==========
              enqueue_out(c, handle_command(v, &raw));// 执行命令，结果加入写缓冲区
              // try immediate flush so pipe client can receive replies without waiting
              try_flush_now(fd, c, ev);// 尝试立即刷新写缓冲区（提升响应速度）
            }
          }
           // ========== 主从复制：广播写命令给所有从节点 ==========
          if (!g_repl_queue.empty())
          {
            for (auto &kv : conns)// 遍历所有连接
            {
              Conn &rc = kv.second;
              if (!rc.is_replica)
                continue;// 只处理从节点连接
              // 遍历复制队列中的所有命令
              for (const auto &parts : g_repl_queue)
              {
                 // 序列化命令为RESP数组
                std::string cmd = toRespArray(parts);
                // 计算新的复制偏移量
                int64_t next_off = g_repl_offset + static_cast<int64_t>(cmd.size());
                std::string off = "+OFFSET " + std::to_string(next_off) + "\r\n";
                // 追加到复制积压缓冲区
                appendToBacklog(off);
                appendToBacklog(cmd);
                g_repl_offset = next_off;
                // 发送offset + 命令给从节点
                enqueue_out(rc, std::move(off));
                enqueue_out(rc, std::move(cmd));
              }
               // 从节点有待发送数据，添加EPOLLOUT事件
              if (has_pending(rc))
              {
                mod_epoll(epoll_fd_, rc.fd, EPOLLIN | EPOLLET | EPOLLOUT | EPOLLRDHUP | EPOLLHUP);
              }
            }
            g_repl_queue.clear();// 清空复制队列
          }
            // ========== 写事件管理：有待发送数据则监听EPOLLOUT ==========
          if (has_pending(c))
          {
            mod_epoll(epoll_fd_, fd, EPOLLIN | EPOLLET | EPOLLOUT | EPOLLRDHUP | EPOLLHUP);
          }
          // ========== 半关闭处理：客户端关闭写端且无待发送数据，关闭连接 ==========
          if ((ev & EPOLLRDHUP) && !has_pending(c))
          {
            epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
            close(fd);
            conns.erase(it);
            continue;
          }
        }

        if (ev & EPOLLOUT)
        {
          while (has_pending(c)) // 有待发送数据，循环写
          {
            const size_t max_iov = 64;
            struct iovec iov[max_iov]; // 分散/聚合IO，减少系统调用
            int iovcnt = 0;
            size_t idx = c.out_iov_idx;
            size_t off = c.out_offset;

            // 组装iovec数组（最多64个）
            while (idx < c.out_chunks.size() && iovcnt < (int)max_iov)
            {
              const std::string &s = c.out_chunks[idx];
              const char *base = s.data();
              size_t len = s.size();
              if (off >= len) // 当前chunk已写完，切换到下一个
              {
                ++idx;
                off = 0;
                continue;
              }
              iov[iovcnt].iov_base = (void *)(base + off); // 写起始位置
              iov[iovcnt].iov_len = len - off; // 剩余长度
              ++iovcnt;
              ++idx;
              off = 0;
            }

            if (iovcnt == 0) break; // 无数据可写

            // 分散写：一次系统调用写多个chunk
            ssize_t w = ::writev(fd, iov, iovcnt);
            if (w > 0)
            {
              size_t rem = (size_t)w;
              // 更新写缓冲区的偏移量
              while (rem > 0 && c.out_iov_idx < c.out_chunks.size())
              {
                std::string &s = c.out_chunks[c.out_iov_idx];
                size_t avail = s.size() - c.out_offset;
                if (rem < avail) // 只写了部分chunk
                {
                  c.out_offset += rem;
                  rem = 0;
                }
                else // 写完当前chunk，切换到下一个
                {
                  rem -= avail;
                  c.out_offset = 0;
                  ++c.out_iov_idx;
                }
              }
              // 所有数据写完，清空缓冲区
              if (c.out_iov_idx >= c.out_chunks.size())
              {
                c.out_chunks.clear();
                c.out_iov_idx = 0;
                c.out_offset = 0;
              }
            }
            else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
            {
              break; // 写满缓冲区，退出循环
            }
            else // 写错误
            {
              std::perror("writev");
              ev |= EPOLLRDHUP;
              break;
            }
          }

          // ========== 写事件清理 ==========
          if (!has_pending(c)) // 无待发送数据，移除EPOLLOUT事件
          {
            mod_epoll(epoll_fd_, fd, EPOLLIN | EPOLLRDHUP | EPOLLHUP);
            // 半关闭且无数据，关闭连接
            if (ev & EPOLLRDHUP)
            {
              epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
              close(fd);
              conns.erase(it);
              continue;
            }
          }
        }
      }
    }
  }
  int Server::run()
  {
    // 1. 初始化监听套接字（绑定端口、监听客户端连接）
    if (setupListen() < 0)
      return -1;
    
    // 2. 初始化epoll实例（创建epoll_fd，监听listen_fd和timer_fd）
    if (setupEpoll() < 0)
      return -1;

    // 3. 加载RDB快照（优先于AOF，Redis原生是AOF优先，这里简化）
    if (config_.rdb.enabled)
    {
      g_rdb.setOptions(config_.rdb); // 设置RDB配置（文件路径、是否启用等）
      std::string err;
      if (!g_rdb.load(g_store, err)) // 从RDB文件加载数据到g_store
      {
        MR_LOG("ERROR", "RDB load failed: " << err);
        return -1;
      }
    }

    // 4. 初始化并加载AOF日志（在RDB之后，覆盖RDB的旧数据）
    if (config_.aof.enabled)
    {
      std::string err;
      if (!g_aof.init(config_.aof, err)) // 初始化AOF（打开文件、设置刷盘策略等）
      {
        MR_LOG("ERROR", "AOF init failed: " << err);
        return -1;
      }
      if (!g_aof.load(g_store, err)) // 重放AOF日志，恢复数据
      {
        MR_LOG("ERROR", "AOF load failed: " << err);
        return -1;
      }
    }

    // 5. 打印启动日志（告知用户服务器已监听）
    MR_LOG("INFO", "listening on " << config_.bind_address << ":" << config_.port);

    // 6. 启动从节点客户端（如果配置了主节点，主动连接主节点）
    ReplicaClient repl(config_);
    repl.start();

    // 7. 进入核心事件循环（无限循环，直到进程退出）
    int rc = loop();

    // 8. 停止从节点客户端（事件循环退出后，清理复制连接）
    repl.stop();

    return rc;
  }

} // namespace mini_redis
