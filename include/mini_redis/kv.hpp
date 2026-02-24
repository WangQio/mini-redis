#pragma once

#include <cstdint>       // 用于 int64_t 等整型定义
#include <optional>      // 用于 std::optional，标识可选返回值（如 GET 不存在的 key 返回空）
#include <string>        // 字符串类型
#include <unordered_map> // 哈希表，核心存储容器
#include <vector>        // 动态数组，用于小 ZSet 存储、返回结果等
#include <mutex>         // 互斥锁，保证线程安全
#include <memory>        // 智能指针，用于跳表的内存管理

namespace mini_redis
{

  /**
   * @brief String 类型的存储记录（对应 Redis 的 SET/GET 命令）
   * @note 对齐 Redis 的字符串对象，包含值和过期时间
   */
  struct ValueRecord
  {
    std::string value;                // 存储的字符串值（二进制安全，支持任意字节）
    int64_t expire_at_ms = -1;        // 过期时间戳（毫秒），-1 表示永不过期
                                      // 设计：用时间戳而非 TTL，避免每次计算剩余时间，性能更高
  };

  /**
   * @brief Hash 类型的存储记录（对应 Redis 的 HSET/HGET 等命令）
   * @note 整个 Hash 键的过期时间是统一的，而非单个字段
   */
  struct HashRecord
  {
    // Hash 的字段-值映射表（field → value）
    std::unordered_map<std::string, std::string> fields;
    int64_t expire_at_ms = -1;        // 整个 Hash 键的过期时间戳（毫秒）
  };

  // 前向声明：跳表节点（具体实现在 kv.cpp 中）
  struct SkiplistNode;

  /**
   * @brief 跳表（SkipList）实现，用于 ZSet 大集合的高效范围查询
   * @note 对齐 Redis 的 ZSet 底层实现（跳表 + 哈希表），支持 O(logN) 插入/删除/范围查询
   */
  struct Skiplist
  {
    Skiplist();                       // 构造函数：初始化跳表头节点、层级、长度
    ~Skiplist();                      // 析构函数：释放跳表所有节点内存

    /**
     * @brief 插入元素（score + member）
     * @param score 分值（用于排序）
     * @param member 成员（唯一）
     * @return bool 插入成功返回 true，member 已存在返回 false
     */
    bool insert(double score, const std::string &member);

    /**
     * @brief 删除元素
     * @param score 分值
     * @param member 成员
     * @return bool 删除成功返回 true，member 不存在返回 false
     */
    bool erase(double score, const std::string &member);

    /**
     * @brief 按排名范围查询成员（对应 Redis 的 ZRANGE 命令）
     * @param start 起始排名（从 0 开始，支持负数：-1 表示最后一个）
     * @param stop 结束排名（包含）
     * @param out 输出参数：存储查询到的成员列表
     */
    void rangeByRank(int64_t start, int64_t stop, std::vector<std::string> &out) const;

    /**
     * @brief 将跳表所有元素转为 vector（用于持久化/调试）
     * @param out 输出参数：存储 (score, member) 对
     */
    void toVector(std::vector<std::pair<double, std::string>> &out) const;

    /**
     * @brief 获取跳表元素个数
     * @return size_t 元素总数
     */
    size_t size() const { return length_; }

  private:
    /**
     * @brief 随机生成跳表节点的层级（Redis 跳表核心算法）
     * @return int 生成的层级（1 ~ kMaxLevel）
     * @note 按 0.25 概率提升层级，保证跳表的平衡性
     */
    int randomLevel();

    static constexpr int kMaxLevel = 32;       // 跳表最大层级（Redis 同款）
    static constexpr double kProbability = 0.25; // 提升层级的概率（Redis 同款）
    SkiplistNode *head_;                       // 跳表头节点（哨兵节点，简化操作）
    int level_;                                // 当前跳表的最高层级
    size_t length_;                            // 跳表元素总数
  };

  /**
   * @brief ZSet（有序集合）类型的存储记录（对应 Redis 的 ZADD/ZRANGE 等命令）
   * @note 核心优化：小集合用 vector，大集合自动切换跳表，兼顾性能和内存
   */
  struct ZSetRecord
  {
    bool use_skiplist = false;                          // 是否使用跳表（阈值 kZsetVectorThreshold=128）
    std::vector<std::pair<double, std::string>> items;  // 小集合存储：vector（插入/删除快，内存占用小）
    std::unique_ptr<Skiplist> sl;                      // 大集合存储：跳表（范围查询高效）
    std::unordered_map<std::string, double> member_to_score; // 快速查询 member → score（O(1)，对应 ZSCORE 命令）
    int64_t expire_at_ms = -1;                          // 整个 ZSet 键的过期时间戳（毫秒）
  };

  /**
   * @brief 核心键值存储类（Mini-Redis 的数据核心）
   * @note 1. 支持 String/Hash/ZSet 三种核心数据类型
   *       2. 实现过期键的惰性删除 + 主动删除
   *       3. 线程安全（全局互斥锁）
   *       4. 支持持久化快照
   */
  class KeyValueStore
  {
  public:
    // ===================== String 类型核心接口 =====================
    /**
     * @brief 设置 String 类型键值对（对应 Redis 的 SET 命令）
     * @param key 键
     * @param value 值
     * @param ttl_ms 可选过期时间（毫秒），std::nullopt 表示永不过期
     * @return bool 设置成功返回 true
     */
    bool set(const std::string &key, const std::string &value, std::optional<int64_t> ttl_ms = std::nullopt);

    /**
     * @brief 设置 String 类型键值对（指定过期时间戳）
     * @param key 键
     * @param value 值
     * @param expire_at_ms 过期时间戳（毫秒）
     * @return bool 设置成功返回 true
     */
    bool setWithExpireAtMs(const std::string &key, const std::string &value, int64_t expire_at_ms);

    /**
     * @brief 获取 String 类型值（对应 Redis 的 GET 命令）
     * @param key 键
     * @return std::optional<std::string> 存在且未过期返回值，否则返回 std::nullopt
     * @note 惰性删除：获取时检查是否过期，过期则删除并返回空
     */
    std::optional<std::string> get(const std::string &key);

    /**
     * @brief 删除指定键（支持所有类型）
     * @param keys 要删除的键列表
     * @return int 成功删除的键数量
     */
    int del(const std::vector<std::string> &keys);

    /**
     * @brief 判断键是否存在（支持所有类型）
     * @param key 键
     * @return bool 存在且未过期返回 true，否则返回 false
     * @note 惰性删除：判断时检查是否过期，过期则删除并返回 false
     */
    bool exists(const std::string &key);

    /**
     * @brief 设置键的过期时间（秒）（对应 Redis 的 EXPIRE 命令）
     * @param key 键
     * @param ttl_seconds 过期时间（秒）
     * @return bool 设置成功返回 true（键存在），否则返回 false
     */
    bool expire(const std::string &key, int64_t ttl_seconds);

    /**
     * @brief 查询键的剩余过期时间（对应 Redis 的 TTL 命令）
     * @param key 键
     * @return int64_t 剩余毫秒数（-1 永不过期，-2 键不存在/已过期）
     */
    int64_t ttl(const std::string &key);

    /**
     * @brief 获取 String 类型键的总数
     * @return size_t 键数量
     */
    size_t size() const { return map_.size(); }

    /**
     * @brief 主动过期扫描（每次扫描最多 max_steps 个键）
     * @param max_steps 最大扫描步数
     * @return int 本次扫描删除的过期键数量
     * @note 对应 Redis 的主动过期删除策略，后台线程定期调用
     */
    int expireScanStep(int max_steps);

    // ===================== 持久化相关接口（RDB 快照） =====================
    /**
     * @brief 获取 String 类型的全量快照（用于 RDB 持久化）
     * @return std::vector<std::pair<std::string, ValueRecord>> 所有未过期的 String 键值对
     */
    std::vector<std::pair<std::string, ValueRecord>> snapshot() const;

    /**
     * @brief 获取 Hash 类型的全量快照（用于 RDB 持久化）
     * @return std::vector<std::pair<std::string, HashRecord>> 所有未过期的 Hash 键值对
     */
    std::vector<std::pair<std::string, HashRecord>> snapshotHash() const;

    /**
     * @brief ZSet 快照的扁平结构（用于 RDB 持久化）
     */
    struct ZSetFlat
    {
      std::string key;                              // ZSet 键名
      std::vector<std::pair<double, std::string>> items; // ZSet 所有元素
      int64_t expire_at_ms;                         // 过期时间戳
    };

    /**
     * @brief 获取 ZSet 类型的全量快照（用于 RDB 持久化）
     * @return std::vector<ZSetFlat> 所有未过期的 ZSet 键
     */
    std::vector<ZSetFlat> snapshotZSet() const;

    /**
     * @brief 获取所有类型的键列表（去重）
     * @return std::vector<std::string> 所有未过期的键（String/Hash/ZSet）
     */
    std::vector<std::string> listKeys() const;

    // ===================== Hash 类型核心接口 =====================
    /**
     * @brief 设置 Hash 字段值（对应 Redis 的 HSET 命令）
     * @param key Hash 键名
     * @param field 字段名
     * @param value 字段值
     * @return int 1=新字段创建，0=已有字段覆盖
     */
    int hset(const std::string &key, const std::string &field, const std::string &value);

    /**
     * @brief 获取 Hash 字段值（对应 Redis 的 HGET 命令）
     * @param key Hash 键名
     * @param field 字段名
     * @return std::optional<std::string> 存在且未过期返回值，否则返回 std::nullopt
     */
    std::optional<std::string> hget(const std::string &key, const std::string &field);

    /**
     * @brief 删除 Hash 字段（对应 Redis 的 HDEL 命令）
     * @param key Hash 键名
     * @param fields 要删除的字段列表
     * @return int 成功删除的字段数量
     */
    int hdel(const std::string &key, const std::vector<std::string> &fields);

    /**
     * @brief 判断 Hash 字段是否存在（对应 Redis 的 HEXISTS 命令）
     * @param key Hash 键名
     * @param field 字段名
     * @return bool 存在且未过期返回 true，否则返回 false
     */
    bool hexists(const std::string &key, const std::string &field);

    /**
     * @brief 获取 Hash 所有字段和值（扁平格式）（对应 Redis 的 HGETALL 命令）
     * @param key Hash 键名
     * @return std::vector<std::string> 格式：[field1, value1, field2, value2, ...]
     */
    std::vector<std::string> hgetallFlat(const std::string &key);

    /**
     * @brief 获取 Hash 字段数量（对应 Redis 的 HLEN 命令）
     * @param key Hash 键名
     * @return int 字段数量（键不存在/已过期返回 0）
     */
    int hlen(const std::string &key);

    /**
     * @brief 设置 Hash 键的过期时间戳
     * @param key Hash 键名
     * @param expire_at_ms 过期时间戳（毫秒）
     * @return bool 设置成功返回 true（键存在），否则返回 false
     */
    bool setHashExpireAtMs(const std::string &key, int64_t expire_at_ms);

    // ===================== ZSet 类型核心接口 =====================
    /**
     * @brief 添加 ZSet 元素（对应 Redis 的 ZADD 命令）
     * @param key ZSet 键名
     * @param score 分值
     * @param member 成员
     * @return int 新增的成员数量（已存在的成员不计入）
     * @note 当元素数量超过 kZsetVectorThreshold 时，自动切换为跳表存储
     */
    int zadd(const std::string &key, double score, const std::string &member);

    /**
     * @brief 删除 ZSet 成员（对应 Redis 的 ZREM 命令）
     * @param key ZSet 键名
     * @param members 要删除的成员列表
     * @return int 成功删除的成员数量
     */
    int zrem(const std::string &key, const std::vector<std::string> &members);

    /**
     * @brief 按排名范围查询 ZSet 成员（对应 Redis 的 ZRANGE 命令）
     * @param key ZSet 键名
     * @param start 起始排名（支持负数：-1 表示最后一个）
     * @param stop 结束排名（包含）
     * @return std::vector<std::string> 成员列表（按 score 升序）
     */
    std::vector<std::string> zrange(const std::string &key, int64_t start, int64_t stop);

    /**
     * @brief 查询 ZSet 成员的分值（对应 Redis 的 ZSCORE 命令）
     * @param key ZSet 键名
     * @param member 成员
     * @return std::optional<double> 存在返回分值，否则返回 std::nullopt
     */
    std::optional<double> zscore(const std::string &key, const std::string &member);

    /**
     * @brief 设置 ZSet 键的过期时间戳
     * @param key ZSet 键名
     * @param expire_at_ms 过期时间戳（毫秒）
     * @return bool 设置成功返回 true（键存在），否则返回 false
     */
    bool setZSetExpireAtMs(const std::string &key, int64_t expire_at_ms);

  private:
    /**
     * @brief 获取当前时间戳（毫秒）
     * @return int64_t 当前毫秒级时间戳
     */
    static int64_t nowMs();

    /**
     * @brief 判断 String 记录是否过期
     * @param r ValueRecord 记录
     * @param now_ms 当前时间戳（毫秒）
     * @return bool 过期返回 true，否则返回 false
     */
    static bool isExpired(const ValueRecord &r, int64_t now_ms);

    /**
     * @brief 判断 Hash 记录是否过期
     * @param r HashRecord 记录
     * @param now_ms 当前时间戳（毫秒）
     * @return bool 过期返回 true，否则返回 false
     */
    static bool isExpired(const HashRecord &r, int64_t now_ms);

    /**
     * @brief 判断 ZSet 记录是否过期
     * @param r ZSetRecord 记录
     * @param now_ms 当前时间戳（毫秒）
     * @return bool 过期返回 true，否则返回 false
     */
    static bool isExpired(const ZSetRecord &r, int64_t now_ms);

    /**
     * @brief 惰性删除：检查 String 键是否过期，过期则删除
     * @param key 键名
     * @param now_ms 当前时间戳（毫秒）
     */
    void cleanupIfExpired(const std::string &key, int64_t now_ms);

    /**
     * @brief 惰性删除：检查 Hash 键是否过期，过期则删除
     * @param key 键名
     * @param now_ms 当前时间戳（毫秒）
     */
    void cleanupIfExpiredHash(const std::string &key, int64_t now_ms);

    /**
     * @brief 惰性删除：检查 ZSet 键是否过期，过期则删除
     * @param key 键名
     * @param now_ms 当前时间戳（毫秒）
     */
    void cleanupIfExpiredZSet(const std::string &key, int64_t now_ms);

    /**
     * @brief ZSet 切换跳表的阈值
     * @note 元素数量超过 128 时，从 vector 切换为跳表
     */
    static constexpr size_t kZsetVectorThreshold = 128;

  private:
    // ===================== 核心存储容器 =====================
    std::unordered_map<std::string, ValueRecord> map_; // String 类型存储表
    std::unordered_map<std::string, ValueRecord>::iterator scan_it_ = map_.end(); // String 过期扫描迭代器
    std::unordered_map<std::string, HashRecord> hmap_; // Hash 类型存储表
    std::unordered_map<std::string, HashRecord>::iterator hscan_it_ = hmap_.end(); // Hash 过期扫描迭代器
    std::unordered_map<std::string, ZSetRecord> zmap_; // ZSet 类型存储表
    std::unordered_map<std::string, ZSetRecord>::iterator zscan_it_ = zmap_.end(); // ZSet 过期扫描迭代器

    // 统一过期索引（用于主动过期扫描）：key → expire_at_ms
    std::unordered_map<std::string, int64_t> expire_index_;

    mutable std::mutex mu_; // 全局互斥锁（mutable 允许 const 函数加锁），保证线程安全
  };

} // namespace mini_redis