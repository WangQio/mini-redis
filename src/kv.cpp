#include "mini_redis/kv.hpp"

#include <chrono>
#include <algorithm>
#include <optional>
#include <iterator>
#include <cstdlib>

namespace mini_redis
{
  // ---------------- Skiplist implementation -----------------

  /**
   * @brief 跳表节点结构（Redis 跳表节点的核心设计）
   * @note 每个节点包含：分值、成员、多层前进指针（跳表的核心）
   */
  struct SkiplistNode
  {
    double score;                  // 分值（用于排序，对应 ZSet 的 score）
    std::string member;            // 成员（唯一，对应 ZSet 的 member）
    std::vector<SkiplistNode *> forward; // 多层前进指针（每层指向的下一个节点）

    /**
     * @brief 跳表节点构造函数
     * @param level 节点的层级（随机生成）
     * @param sc 分值
     * @param mem 成员
     */
    SkiplistNode(int level, double sc, const std::string &mem)
        : score(sc), member(mem), forward(static_cast<size_t>(level), nullptr) {}
  };

  /**
   * @brief 跳表构造函数（初始化核心参数）
   * @note 1. 头节点层级为 kMaxLevel（32），作为哨兵节点简化操作
   *       2. 初始层级 level_=1（只有最底层有效）
   *       3. 初始长度 length_=0（无元素）
   */
  Skiplist::Skiplist() : head_(new SkiplistNode(kMaxLevel, 0.0, "")), level_(1), length_(0) {}

  /**
   * @brief 跳表析构函数（释放所有节点内存）
   * @note 按最底层链表顺序释放，避免内存泄漏
   */
  Skiplist::~Skiplist()
  {
    SkiplistNode *cur = head_->forward[0]; // 从最底层开始遍历
    while (cur)
    {
      SkiplistNode *nxt = cur->forward[0]; // 保存下一个节点
      delete cur;                          // 释放当前节点
      cur = nxt;
    }
    delete head_; // 最后释放头节点
  }

  /**
   * @brief 随机生成节点层级（Redis 核心算法）
   * @return int 生成的层级（1 ~ kMaxLevel）
   * @note 1. 按 0.25 概率提升层级，保证跳表的平衡性
   *       2. 用 std::rand() & 0xFFFF 替代浮点数运算，提升性能
   *       3. 最大层级不超过 kMaxLevel（32），避免层级过高
   */
  int Skiplist::randomLevel()
  {
    int lvl = 1; // 初始层级为 1（最底层）
    // 核心逻辑：每一层都有 25% 的概率提升层级
    while ((std::rand() & 0xFFFF) < static_cast<int>(kProbability * 0xFFFF) && lvl < kMaxLevel)
    {
      ++lvl;
    }
    return lvl;
  }

  /**
   * @brief 比较两个 (score, member) 对的大小（跳表排序核心）
   * @param a_sc/a_m 第一个元素的分值/成员
   * @param b_sc/b_m 第二个元素的分值/成员
   * @return bool a < b 返回 true，否则 false
   * @note 1. 先按 score 排序，score 相同按 member 字典序排序（Redis 规范）
   *       2. member 保证唯一性，避免 score 相同导致的冲突
   */
  static inline bool less_score_member(double a_sc, const std::string &a_m, double b_sc, const std::string &b_m)
  {
    if (a_sc != b_sc)
      return a_sc < b_sc; // 优先按分值排序
    return a_m < b_m;     // 分值相同按成员字典序排序
  }

  /**口
   * @brief 跳表插入元素（核心接，对应 ZADD 命令）
   * @param score 分值
   * @param member 成员
   * @return bool 插入成功返回 true，成员已存在返回 false
   * @note 时间复杂度 O(logN)，Redis 跳表插入的标准实现
   */
  bool Skiplist::insert(double score, const std::string &member)
  {
    // 1. 初始化 update 数组：存储每层需要更新的前驱节点（用于后续插入）
    std::vector<SkiplistNode *> update(static_cast<size_t>(kMaxLevel));
    SkiplistNode *x = head_; // 从头节点开始遍历

    // 2. 从最高层向下遍历，找到每层的前驱节点
    for (int i = level_ - 1; i >= 0; --i)
    {
      // 找到当前层中，小于 (score, member) 的最后一个节点
      while (x->forward[static_cast<size_t>(i)] &&
            less_score_member(x->forward[static_cast<size_t>(i)]->score,
                              x->forward[static_cast<size_t>(i)]->member,
                              score, member))
      {
        x = x->forward[static_cast<size_t>(i)];
      }
      update[static_cast<size_t>(i)] = x; // 记录当前层的前驱节点
    }

    // 3. 检查元素是否已存在（最底层的下一个节点）
    x = x->forward[0];
    if (x && x->score == score && x->member == member)
    {
      return false; // 成员已存在，插入失败
    }

    // 4. 随机生成新节点的层级
    int lvl = randomLevel();

    // 5. 如果新层级超过当前跳表最高层，补充 update 数组
    if (lvl > level_)
    {
      for (int i = level_; i < lvl; ++i)
        update[static_cast<size_t>(i)] = head_; // 超出部分的前驱节点为头节点
      level_ = lvl; // 更新跳表最高层
    }

    // 6. 创建新节点，并更新每层的前进指针
    SkiplistNode *nx = new SkiplistNode(lvl, score, member);
    for (int i = 0; i < lvl; ++i)
    {
      // 经典链表插入逻辑：新节点的 forward 指向前驱节点的 forward
      nx->forward[static_cast<size_t>(i)] = update[static_cast<size_t>(i)]->forward[static_cast<size_t>(i)];
      // 前驱节点的 forward 指向新节点
      update[static_cast<size_t>(i)]->forward[static_cast<size_t>(i)] = nx;
    }

    // 7. 更新跳表长度，返回插入成功
    ++length_;
    return true;
  }

  /**
   * @brief 跳表删除元素（核心接口，对应 ZREM 命令）
   * @param score 分值
   * @param member 成员
   * @return bool 删除成功返回 true，成员不存在返回 false
   * @note 时间复杂度 O(logN)，Redis 跳表删除的标准实现
   */
  bool Skiplist::erase(double score, const std::string &member)
  {
    // 1. 初始化 update 数组：存储每层需要更新的前驱节点
    std::vector<SkiplistNode *> update(static_cast<size_t>(kMaxLevel));
    SkiplistNode *x = head_; // 从头节点开始遍历

    // 2. 从最高层向下遍历，找到每层的前驱节点（逻辑同插入）
    for (int i = level_ - 1; i >= 0; --i)
    {
      while (x->forward[static_cast<size_t>(i)] &&
            less_score_member(x->forward[static_cast<size_t>(i)]->score,
                              x->forward[static_cast<size_t>(i)]->member,
                              score, member))
      {
        x = x->forward[static_cast<size_t>(i)];
      }
      update[static_cast<size_t>(i)] = x;
    }

    // 3. 检查元素是否存在（最底层的下一个节点）
    x = x->forward[0];
    if (!x || x->score != score || x->member != member)
      return false; // 成员不存在，删除失败

    // 4. 更新每层的前进指针，移除当前节点
    for (int i = 0; i < level_; ++i)
    {
      // 如果前驱节点的 forward 指向当前节点，则更新为当前节点的 forward
      if (update[static_cast<size_t>(i)]->forward[static_cast<size_t>(i)] == x)
      {
        update[static_cast<size_t>(i)]->forward[static_cast<size_t>(i)] = x->forward[static_cast<size_t>(i)];
      }
    }

    // 5. 释放当前节点内存
    delete x;

    // 6. 调整跳表最高层（如果高层没有节点，降低层级）
    while (level_ > 1 && head_->forward[static_cast<size_t>(level_ - 1)] == nullptr)
    {
      --level_;
    }

    // 7. 更新跳表长度，返回删除成功
    --length_;
    return true;
  }

  /**
   * @brief 按排名范围查询成员（核心接口，对应 ZRANGE 命令）
   * @param start 起始排名（支持负数：-1 表示最后一个）
   * @param stop 结束排名（包含，支持负数）
   * @param out 输出参数：存储查询到的成员列表
   * @note 时间复杂度 O(N)（N 为查询范围大小），跳表范围查询的标准实现
   */
  void Skiplist::rangeByRank(int64_t start, int64_t stop, std::vector<std::string> &out) const
  {
    if (length_ == 0)
      return; // 空跳表直接返回

    int64_t n = static_cast<int64_t>(length_); // 跳表总元素数

    // 归一化排名：处理负数、越界情况，对齐 Redis 的 ZRANGE 行为
    auto norm = [&](int64_t idx)
    {
      if (idx < 0)
        idx = n + idx;    // 负数转换：-1 → 最后一个元素
      if (idx < 0)
        idx = 0;          // 越界处理：小于 0 则取第一个
      if (idx >= n)
        idx = n - 1;      // 越界处理：大于等于总数则取最后一个
      return idx;
    };

    int64_t s = norm(start), e = norm(stop);
    if (s > e)
      return; // 起始排名 > 结束排名，直接返回

    // 从最底层遍历，找到起始排名的节点
    SkiplistNode *x = head_->forward[0];
    int64_t rank = 0;
    while (x && rank < s)
    {
      x = x->forward[0];
      ++rank;
    }

    // 遍历并收集 [s, e] 范围内的成员
    while (x && rank <= e)
    {
      out.push_back(x->member);
      x = x->forward[0];
      ++rank;
    }
  }

  /**
   * @brief 将跳表所有元素转为 vector（用于持久化/调试）
   * @param out 输出参数：存储 (score, member) 对
   * @note 按分值升序遍历，时间复杂度 O(N)
   */
  void Skiplist::toVector(std::vector<std::pair<double, std::string>> &out) const
  {
    out.clear();
    out.reserve(length_); // 预分配内存，提升性能
    SkiplistNode *x = head_->forward[0]; // 从最底层开始遍历
    while (x)
    {
      out.emplace_back(x->score, x->member); // 插入元素
      x = x->forward[0];
    }
  }

  // ---------------- KeyValueStore implementation -----------------
  /**
   * @brief 获取当前毫秒级时间戳（核心工具函数）
   * @return int64_t 当前时间戳（毫秒）
   * @note 1. 使用 std::chrono::steady_clock（单调时钟），避免系统时间修改导致的过期判断错误
   *       2. 对齐 Redis 的时间戳实现，保证过期时间的准确性
   */
  int64_t KeyValueStore::nowMs()
  {
    using namespace std::chrono;
     // 计算从 epoch 到现在的毫秒数
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
  }

  /**
   * @brief 判断 String 类型记录是否过期（重载1）
   * @param r ValueRecord 记录
   * @param now_ms 当前时间戳（毫秒）
   * @return bool 过期返回 true，否则 false
   * @note 规则：expire_at_ms >=0（设置了过期）且 当前时间 >= 过期时间 → 过期
   */
  bool KeyValueStore::isExpired(const ValueRecord &r, int64_t now_ms)
  {
    return r.expire_at_ms >= 0 && now_ms >= r.expire_at_ms;
  }
  /**
   * @brief 判断 Hash 类型记录是否过期（重载2）
   * @param r HashRecord 记录
   * @param now_ms 当前时间戳（毫秒）
   * @return bool 过期返回 true，否则 false
   * @note 和 String 规则完全一致，保证过期逻辑统一
   */
  bool KeyValueStore::isExpired(const HashRecord &r, int64_t now_ms)
  {
    return r.expire_at_ms >= 0 && now_ms >= r.expire_at_ms;
  }
  /**
   * @brief 判断 ZSet 类型记录是否过期（重载3）
   * @param r ZSetRecord 记录
   * @param now_ms 当前时间戳（毫秒）
   * @return bool 过期返回 true，否则 false
   * @note 三类数据类型共用一套过期判断规则，代码复用性高
   */
  bool KeyValueStore::isExpired(const ZSetRecord &r, int64_t now_ms)
  {
    return r.expire_at_ms >= 0 && now_ms >= r.expire_at_ms;
  }
  /**
 * @brief 惰性删除：检查并删除过期的 String 键（核心过期处理）
 * @param key 要检查的键
 * @param now_ms 当前时间戳（毫秒）
 * @note 1. 惰性删除：只有访问键时才触发，是 Redis 过期键清理的核心策略
 *       2. 逻辑：找到键 → 判断过期 → 过期则删除（同时清理过期索引）
 */
  void KeyValueStore::cleanupIfExpired(const std::string &key, int64_t now_ms)
  {
    auto it = map_.find(key);  // 查找 String 键
    if (it == map_.end())
      return; // 查找 String 键
    if (isExpired(it->second, now_ms)) // 判断是否过期
    {
      map_.erase(it); // 删除 String 键
      expire_index_.erase(key); // 从过期索引中移除
    }
  }

  /**
 * @brief 惰性删除：检查并删除过期的 Hash 键
 * @param key 要检查的键
 * @param now_ms 当前时间戳（毫秒）
 * @note 逻辑和 String 版本完全一致，只是操作 hmap_ 哈希表
 */
  void KeyValueStore::cleanupIfExpiredHash(const std::string &key, int64_t now_ms)
  {
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return;
    if (isExpired(it->second, now_ms))
    {
      hmap_.erase(it);
      expire_index_.erase(key);
    }
  }
  /**
   * @brief 惰性删除：检查并删除过期的 ZSet 键
   * @param key 要检查的键
   * @param now_ms 当前时间戳（毫秒）
   * @note 逻辑和 String/Hash 版本一致，操作 zmap_ 哈希表
   */
  void KeyValueStore::cleanupIfExpiredZSet(const std::string &key, int64_t now_ms)
  {
    auto it = zmap_.find(key);
    if (it == zmap_.end())
      return;
    if (isExpired(it->second, now_ms))
    {
      zmap_.erase(it);
      expire_index_.erase(key);
    }
  }
  /**
   * @brief 设置 String 类型键值对（对应 Redis SET 命令）
   * @param key 键
   * @param value 值
   * @param ttl_ms 可选过期时间（毫秒），std::nullopt 表示永不过期
   * @return bool 始终返回 true（Redis SET 命令始终成功）
   * @note 1. 加锁保证线程安全：std::lock_guard 自动加锁/解锁
   *       2. 过期时间处理：ttl_ms → 过期时间戳（当前时间+ttl）
   *       3. 过期索引同步：设置过期则更新 expire_index_，否则移除
   */
  bool KeyValueStore::set(const std::string &key, const std::string &value, std::optional<int64_t> ttl_ms)
  {
    std::lock_guard<std::mutex> lk(mu_);// 加锁，保证多线程安全
    int64_t expire_at = -1;// 默认永不过期
    if (ttl_ms.has_value())// 如果传入了过期时间
    {
      expire_at = nowMs() + *ttl_ms;// 计算过期时间戳（当前时间+ttl）
    }
    map_[key] = ValueRecord{value, expire_at};// 写入 String 哈希表
     // 同步过期索引：有过期时间则更新，无则删除
    if (expire_at >= 0) expire_index_[key] = expire_at; else expire_index_.erase(key);
    return true;
  }
  /**
   * @brief 设置 String 键值对（指定过期时间戳）
   * @param key 键
   * @param value 值
   * @param expire_at_ms 过期时间戳（毫秒）
   * @return bool 始终返回 true
   * @note 用于需要直接指定过期时间戳的场景（如持久化恢复、主从同步）
   */
  bool KeyValueStore::setWithExpireAtMs(const std::string &key, const std::string &value, int64_t expire_at_ms)
  {
    std::lock_guard<std::mutex> lk(mu_);
    map_[key] = ValueRecord{value, expire_at_ms};
    if (expire_at_ms >= 0)
    {
      expire_index_[key] = expire_at_ms;
    }
    return true;
  }

  /**
   * @brief 获取 String 类型值（对应 Redis GET 命令）
   * @param key 键
   * @return std::optional<std::string> 存在且未过期返回值，否则返回 std::nullopt
   * @note 核心流程：加锁 → 惰性删除 → 查找键 → 返回结果
   */
  std::optional<std::string> KeyValueStore::get(const std::string &key)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs(); // 获取当前时间
    cleanupIfExpired(key, now); // 惰性删除：先检查是否过期，过期则删除
    auto it = map_.find(key); // 查找键
    if (it == map_.end())
      return std::nullopt; // 键不存在/已过期，返回空
    return it->second.value;// 返回值
  }

  /**
   * @brief 判断键是否存在（对应 Redis EXISTS 命令）
   * @param key 键
   * @return bool 存在且未过期返回 true，否则 false
   * @note 1. 检查所有类型的键（String/Hash/ZSet）
   *       2. 先惰性删除，再判断是否存在
   */
  bool KeyValueStore::exists(const std::string &key)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpired(key, now);
    // 检查三类哈希表中是否存在该键
    return map_.find(key) != map_.end() || hmap_.find(key) != hmap_.end() || zmap_.find(key) != zmap_.end();
  }

  /**
   * @brief 删除 String 类型键（对应 Redis DEL 命令，仅处理 String）
   * @param keys 要删除的键列表
   * @return int 成功删除的键数量
   * @note 1. 先惰性删除，再删除存在的键
   *       2. 同步清理过期索引
   */
  int KeyValueStore::del(const std::vector<std::string> &keys)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int removed = 0;// 记录删除的键数量
    int64_t now = nowMs();
    for (const auto &k : keys)
    {
      cleanupIfExpired(k, now);  // 先检查是否过期
      auto it = map_.find(k);
      if (it != map_.end())
      {
        map_.erase(it); // 删除 String 键
        expire_index_.erase(k); // 清理过期索引
        ++removed;
      }
    }
    return removed;
  }
  /**
 * @brief 设置 String 键的过期时间（对应 Redis EXPIRE 命令）
 * @param key 键
 * @param ttl_seconds 过期时间（秒）
 * @return bool 键存在返回 true，否则 false
 * @note 1. ttl_seconds < 0 → 取消过期（expire_at_ms = -1）
 *       2. 转换秒为毫秒，对齐内部时间戳单位
 */
  bool KeyValueStore::expire(const std::string &key, int64_t ttl_seconds)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpired(key, now); // 先清理过期键
    auto it = map_.find(key);
    if (it == map_.end())
      return false; // 键不存在，返回失败
    if (ttl_seconds < 0)
    {
      it->second.expire_at_ms = -1;// 取消过期
      expire_index_.erase(key);// 清理过期索引
      return true;
    }
    // 计算过期时间戳（当前时间 + 秒转毫秒）
    it->second.expire_at_ms = now + ttl_seconds * 1000;
    expire_index_[key] = it->second.expire_at_ms; // 更新过期索引
    return true;
  }
  /**
   * @brief 查询 String 键的剩余过期时间（对应 Redis TTL 命令）
   * @param key 键
   * @return int64_t 剩余秒数（-1=永不过期，-2=键不存在/已过期）
   * @note 1. 先惰性删除，再判断
   *       2. 返回值转换为秒（向下取整），对齐 Redis TTL 命令返回值
   */
  int64_t KeyValueStore::ttl(const std::string &key)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpired(key, now);
    auto it = map_.find(key);
    if (it == map_.end())
      return -2; // 键不存在/已过期 
    if (it->second.expire_at_ms < 0)
      return -1; // 永不过期
    int64_t ms_left = it->second.expire_at_ms - now; // 剩余毫秒数
    if (ms_left <= 0)
      return -2; // 已过期（理论上不会走到这，因为 cleanupIfExpired 已删除）
    return ms_left / 1000; // 转换为秒（向下取整）
  }


  /**
 * @brief 主动过期扫描（对应 Redis 主动过期删除策略）
 * @param max_steps 最大扫描步数
 * @return int 本次扫描删除的过期键数量
 * @note 1. 随机起始点：避免每次扫描都从开头，均匀分布扫描压力
 *       2. 遍历过期索引：批量清理过期键，避免内存泄漏
 *       3. 支持所有类型键的清理（String/Hash/ZSet）
 */
  int KeyValueStore::expireScanStep(int max_steps)
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (max_steps <= 0 || expire_index_.empty()) return 0; // 无扫描必要
    int removed = 0;
    int64_t now = nowMs();
     // 随机选择起始点：避免扫描热点
    auto it = expire_index_.begin();
    std::advance(it, static_cast<long>(std::rand() % expire_index_.size())) ;
    for (int i = 0; i < max_steps && !expire_index_.empty(); ++i)
    {
      if (it == expire_index_.end()) it = expire_index_.begin();// 循环遍历
      const std::string key = it->first;
      int64_t when = it->second;
      if (when >= 0 && now >= when) // 键已过期
      {
        // 清理所有类型的键
        map_.erase(key);
        hmap_.erase(key);
        zmap_.erase(key);
        it = expire_index_.erase(it);  // 删除并移动迭代器
        ++removed;
      }
      else
      {
        ++it; // 未过期，继续下一个
      }
    }
    return removed;
  }

  /**
   * @brief 获取 String 类型的全量快照（用于 RDB 持久化）
   * @return std::vector<std::pair<std::string, ValueRecord>> 所有未过期的 String 键值对
   * @note 1. 加锁保证快照的原子性（避免快照过程中数据被修改）
   *       2. 预分配内存（reserve）提升性能，避免多次扩容
   *       3. 直接遍历 map_，返回原始结构，适配 RDB 序列化逻辑
   */
  std::vector<std::pair<std::string, ValueRecord>> KeyValueStore::snapshot() const
  {
    std::lock_guard<std::mutex> lk(mu_); // 加锁保证快照一致性
    std::vector<std::pair<std::string, ValueRecord>> out;
    out.reserve(map_.size());  // 预分配内存，减少 vector 扩容开销
    for (const auto &kv : map_)
    {
      out.emplace_back(kv.first, kv.second);  // 插入 (key, ValueRecord) 对
    }
    return out;
  }
  /**
   * @brief 获取 Hash 类型的全量快照（用于 RDB 持久化）
   * @return std::vector<std::pair<std::string, HashRecord>> 所有未过期的 Hash 键值对
   * @note 逻辑和 String 快照完全一致，只是操作 hmap_ 并返回 HashRecord
   */
  std::vector<std::pair<std::string, HashRecord>> KeyValueStore::snapshotHash() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<std::pair<std::string, HashRecord>> out;
    out.reserve(hmap_.size());
    for (const auto &kv : hmap_)
      out.emplace_back(kv.first, kv.second);
    return out;
  }
  /**
   * @brief 获取 ZSet 类型的全量快照（用于 RDB 持久化）
   * @return std::vector<KeyValueStore::ZSetFlat> 所有未过期的 ZSet 键
   * @note 1. 适配 ZSet 动态存储结构（vector/跳表），统一转为扁平结构 ZSetFlat
   *       2. 用 std::move 减少拷贝，提升性能
   *       3. 保留过期时间戳，持久化后恢复时能还原过期策略
   */
  std::vector<KeyValueStore::ZSetFlat> KeyValueStore::snapshotZSet() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<ZSetFlat> out;
    out.reserve(zmap_.size());
    for (const auto &kv : zmap_)
    {
      ZSetFlat flat;  // 扁平结构：统一存储 ZSet 数据
      flat.key = kv.first; // 记录 ZSet 键名
      flat.expire_at_ms = kv.second.expire_at_ms; // 记录过期时间戳
      // 根据存储类型，统一转为 vector 结构
      if (!kv.second.use_skiplist)
        flat.items = kv.second.items; // 小集合：直接拷贝 vector
      else 
        kv.second.sl->toVector(flat.items); // 大集合：跳表转 vector
      out.emplace_back(std::move(flat)); // 移动语义，避免拷贝
    }
    return out;
  }
  /**
   * @brief 获取所有类型的键列表（去重）（对应 Redis KEYS 命令）
   * @return std::vector<std::string> 所有未过期的键（String/Hash/ZSet）
   * @note 1. 合并三类哈希表的键，然后去重（避免同一键名存在多类型）
   *       2. 排序 + unique + erase 是 C++ 标准去重流程
   *       3. 预分配内存，提升合并效率
   */
  std::vector<std::string> KeyValueStore::listKeys() const
  {
    std::lock_guard<std::mutex> lk(mu_);
    std::vector<std::string> out;
    // 预分配足够内存（三类哈希表大小之和）
    out.reserve(map_.size() + hmap_.size() + zmap_.size());
    // 1. 收集所有 String 键
    for (const auto &kv : map_)
      out.push_back(kv.first);
    // 2. 收集所有 Hash 键
    for (const auto &kv : hmap_)
      out.push_back(kv.first);
    // 3. 收集所有 ZSet 键
    for (const auto &kv : zmap_)
      out.push_back(kv.first);
    // 4. 去重：排序 → 去重 → 删除重复元素
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
  }
  /**
   * @brief 设置 Hash 类型的字段值（对应 Redis HSET 命令）
   * @param key Hash 键名
   * @param field 字段名
   * @param value 字段值
   * @return int 1=字段不存在，新增成功；0=字段已存在，覆盖成功
   * @note 1. 先惰性删除过期键，保证操作的是有效数据
   *       2. hmap_[key] 是“默认插入”：键不存在则自动创建空 HashRecord
   *       3. 返回值对齐 Redis HSET：区分“新增”和“覆盖”
   */
  int KeyValueStore::hset(const std::string &key, const std::string &field, const std::string &value)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now);// 先清理过期的 Hash 键
    // 关键：hmap_[key] 会自动创建空的 HashRecord（如果键不存在）
    auto &rec = hmap_[key];
    auto it = rec.fields.find(field);
    if (it == rec.fields.end())
    {
      rec.fields[field] = value;// 字段不存在，新增
      return 1;
    }
    it->second = value;//字段已存在，覆盖
    return 0;
  }

  /**
   * @brief 获取 Hash 类型的字段值（对应 Redis HGET 命令）
   * @param key Hash 键名
   * @param field 字段名
   * @return std::optional<std::string> 存在则返回值，否则返回 std::nullopt
   * @note 核心流程：加锁 → 惰性删除 → 检查键存在 → 检查字段存在 → 返回值
   */
  std::optional<std::string> KeyValueStore::hget(const std::string &key, const std::string &field)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now); // 先清理过期键
    auto it = hmap_.find(key);
    if (it == hmap_.end())// Hash 键不存在
      return std::nullopt;
    auto itf = it->second.fields.find(field);
    if (itf == it->second.fields.end())
      return std::nullopt;  // 字段不存在
    return itf->second; // 返回字段值
  }

  /**
   * @brief 删除 Hash 类型的一个/多个字段（对应 Redis HDEL 命令）
   * @param key Hash 键名
   * @param fields 要删除的字段列表
   * @return int 成功删除的字段数量
   * @note 1. 空字段自动清理：如果 Hash 键的所有字段都被删空，直接删除整个 Hash 键
   *       2. 只遍历字段列表，不遍历整个 Hash，性能高效
   */
  int KeyValueStore::hdel(const std::string &key, const std::vector<std::string> &fields)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now);  // 先清理过期键
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return 0; // Hash 键不存在，返回 0
    int removed = 0;
    for (const auto &f : fields)
    {
      auto itf = it->second.fields.find(f);
      if (itf != it->second.fields.end())
      {
        it->second.fields.erase(itf); // 删除字段
        ++removed;
      }
    }
    // 关键优化：字段为空时，删除整个 Hash 键，释放内存
    if (it->second.fields.empty())
    {
      hmap_.erase(it);
    }
    return removed;
  }

  /**
   * @brief 判断 Hash 字段是否存在（对应 Redis HEXISTS 命令）
   * @param key Hash 键名
   * @param field 字段名
   * @return bool 存在返回 true，否则 false
   * @note 先惰性删除，再判断，保证结果准确
   */
  bool KeyValueStore::hexists(const std::string &key, const std::string &field)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now); // 先清理过期键
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return false; // Hash 键不存在
    // 检查字段是否存在
    return it->second.fields.find(field) != it->second.fields.end();
  }

  /**
   * @brief 获取 Hash 所有字段和值（扁平格式）（对应 Redis HGETALL 命令）
   * @param key Hash 键名
   * @return std::vector<std::string> 扁平列表：[field1, value1, field2, value2, ...]
   * @note 1. 预分配内存：fields.size()*2，避免多次扩容
   *       2. 返回格式对齐 Redis HGETALL：字段和值交替出现
   */
  std::vector<std::string> KeyValueStore::hgetallFlat(const std::string &key)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now);  // 先清理过期键
    std::vector<std::string> out;
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return out; // Hash 键不存在，返回空列表
    // 预分配内存：每个字段对应 2 个元素（field + value）
    out.reserve(it->second.fields.size() * 2);
    for (const auto &kv : it->second.fields)
    {
      out.push_back(kv.first);// 字段名
      out.push_back(kv.second);// 字段值
    }
    return out;
  }

  /**
   * @brief 获取 Hash 字段数量（对应 Redis HLEN 命令）
   * @param key Hash 键名
   * @return int 字段数量（键不存在/过期返回 0）
   * @note 直接返回 fields.size()，时间复杂度 O(1)
   */
  int KeyValueStore::hlen(const std::string &key)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredHash(key, now); // 先清理过期键
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return 0;  // Hash 键不存在，返回 0
     // 转换为 int（兼容 Redis HLEN 返回值类型）
    return static_cast<int>(it->second.fields.size());
  }

  /**
   * @brief 为 Hash 键设置过期时间戳（底层接口，适配持久化恢复）
   * @param key Hash 键名
   * @param expire_at_ms 过期时间戳（毫秒）
   * @return bool 键存在返回 true，否则 false
   * @note 1. 仅更新过期时间，不触发惰性删除
   *       2. 同步更新 expire_index_，保证过期索引和实际数据一致
   */
  bool KeyValueStore::setHashExpireAtMs(const std::string &key, int64_t expire_at_ms)
  {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = hmap_.find(key);
    if (it == hmap_.end())
      return false;// Hash 键不存在，返回失败
    it->second.expire_at_ms = expire_at_ms; // 更新过期时间戳
    // 同步过期索引：有过期时间则更新，无则删除
    if (expire_at_ms >= 0)
      expire_index_[key] = expire_at_ms;
    else
      expire_index_.erase(key);
    return true;
  }

  /**
 * @brief 向 ZSet 中添加元素（对应 Redis ZADD 命令）
 * @param key ZSet 键名
 * @param score 分值
 * @param member 成员
 * @return int 1=成员不存在，新增成功；0=成员已存在，更新分值成功
 * @note 核心亮点：
 *       1. 动态存储切换：小集合用 vector（有序），超过阈值自动切跳表
 *       2. 双索引保证：member_to_score 快速查分值，vector/跳表保证有序
 *       3. 内存优化：切跳表后清空 vector，释放内存
 */
  int KeyValueStore::zadd(const std::string &key, double score, const std::string &member)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredZSet(key, now);  // 先清理过期的 ZSet 键
    auto &rec = zmap_[key]; // 键不存在则自动创建空 ZSetRecord
    auto mit = rec.member_to_score.find(member); // 快速查找成员是否存在
    // 情况1：成员不存在 → 新增
    if (mit == rec.member_to_score.end())
    {
      // 子情况1.1：当前用 vector 存储（小集合）
      if (!rec.use_skiplist)
      {
        auto &vec = rec.items;
        // 用 lower_bound 找到有序插入位置（保证 vector 始终有序）
        auto it = std::lower_bound(vec.begin(), vec.end(), std::make_pair(score, member),
                                   [](const auto &a, const auto &b)
                                   {
                                     if (a.first != b.first)
                                       return a.first < b.first; // 先按分值排序
                                     return a.second < b.second; // 分值相同按成员字典序
                                   });
        vec.insert(it, std::make_pair(score, member));   // 插入到有序位置
        // 触发条件：vector 大小超过阈值 → 切换为跳表
        if (vec.size() > kZsetVectorThreshold)
        {
          rec.use_skiplist = true;
          rec.sl = std::make_unique<Skiplist>();  // 创建跳表
          // 将 vector 所有元素迁移到跳表
          for (const auto &pr : vec)
            rec.sl->insert(pr.first, pr.second);
          // 清空 vector 并释放内存（swap 技巧）
          std::vector<std::pair<double, std::string>>().swap(rec.items);
        }
      }
      // 子情况1.2：当前用跳表存储（大集合）
      else
      {
        rec.sl->insert(score, member); // 直接插入跳表
      }
      rec.member_to_score.emplace(member, score); // 更新 member→score 映射
      return 1;  // 新增成功，返回 1
    }
    // 情况2：成员已存在 → 更新分值
    else
    {
      double old = mit->second;
      if (old == score)
        return 0;// 分值未变，返回 0
      // 子情况2.1：当前用 vector 存储
      if (!rec.use_skiplist)
      {
        auto &vec = rec.items;
        // 找到旧分值的成员并删除
        for (auto vit = vec.begin(); vit != vec.end(); ++vit)
        {
          if (vit->first == old && vit->second == member)
          {
            vec.erase(vit);
            break;
          }
        }
         // 重新插入到新分值的有序位置
        auto it = std::lower_bound(vec.begin(), vec.end(), std::make_pair(score, member),
                                   [](const auto &a, const auto &b)
                                   {
                                     if (a.first != b.first)
                                       return a.first < b.first;
                                     return a.second < b.second;
                                   });
        vec.insert(it, std::make_pair(score, member));
        // 检查是否需要切换跳表（更新后可能超过阈值）
        if (vec.size() > kZsetVectorThreshold)
        {
          rec.use_skiplist = true;
          rec.sl = std::make_unique<Skiplist>();
          for (const auto &pr : vec)
            rec.sl->insert(pr.first, pr.second);
          std::vector<std::pair<double, std::string>>().swap(rec.items);
        }
      }
      // 子情况2.2：当前用跳表存储
      else
      {
        rec.sl->erase(old, member);// 删除旧分值的成员
        rec.sl->insert(score, member); // 插入新分值的成员
      } 
      mit->second = score;// 更新 member→score 映射
      return 0;// 更新成功，返回 0
    }
  }

  /**
   * @brief 从 ZSet 中删除成员（对应 Redis ZREM 命令）
   * @param key ZSet 键名
   * @param members 要删除的成员列表
   * @return int 成功删除的成员数量
   * @note 1. 双索引配合：先查 member_to_score 拿到分值，再删 vector/跳表中的元素
   *       2. 空键自动清理：ZSet 无成员时删除整个键，释放内存
   */
  int KeyValueStore::zrem(const std::string &key, const std::vector<std::string> &members)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredZSet(key, now);  // 先清理过期键
    auto it = zmap_.find(key);
    if (it == zmap_.end())
      return 0; // ZSet 键不存在，返回 0
    int removed = 0;
    for (const auto &m : members)
    {
      auto mit = it->second.member_to_score.find(m);
      if (mit == it->second.member_to_score.end())
        continue; // 成员不存在，跳过
      double sc = mit->second;
      it->second.member_to_score.erase(mit); // 删除 member→score 映射
       // 子情况1：当前用 vector 存储
      if (!it->second.use_skiplist)
      {
        auto &vec = it->second.items;
        for (auto vit = vec.begin(); vit != vec.end(); ++vit)
        {
          if (vit->first == sc && vit->second == m)
          {
            vec.erase(vit); // 删除 vector 中的元素
            ++removed;
            break;
          }
        }
      }
      // 子情况2：当前用跳表存储
      else
      {
        if (it->second.sl->erase(sc, m)) // 调用跳表的删除接口
          ++removed;
      }
    }
     // 关键优化：ZSet 无成员时，删除整个键
    if (!it->second.use_skiplist)
    {
      if (it->second.items.empty())
        zmap_.erase(it);
    }
    else
    {
      if (it->second.sl->size() == 0)
        zmap_.erase(it);
    }
    return removed;
  }

  /**
   * @brief 按排名范围查询 ZSet 成员（对应 Redis ZRANGE 命令）
   * @param key ZSet 键名
   * @param start 起始排名（支持负数，-1 表示最后一个）
   * @param stop 结束排名
   * @return std::vector<std::string> 排名范围内的成员列表
   * @note 1. 负数排名处理：自动转换为正数索引
   *       2. 存储无关：vector 直接切片，跳表调用 rangeByRank
   */
  std::vector<std::string> KeyValueStore::zrange(const std::string &key, int64_t start, int64_t stop)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredZSet(key, now); // 先清理过期键
    std::vector<std::string> out;
    auto it = zmap_.find(key);
    if (it == zmap_.end())
      return out;  // ZSet 键不存在，返回空
    // 子情况1：当前用 vector 存储
    if (!it->second.use_skiplist)
    {
      const auto &vec = it->second.items;
      int64_t n = static_cast<int64_t>(vec.size());
      if (n == 0)
        return out;
      // 排名归一化：处理负数、越界
      auto norm = [&](int64_t idx)  
      { if (idx < 0) idx = n + idx;  // 负数 → 倒数第 N 个
        if (idx < 0) idx = 0;  // 越界下沿 → 0
        if (idx >= n) idx = n - 1; // 越界上沿 → 最后一个
        return idx; };
      int64_t s = norm(start), e = norm(stop);
      if (s > e)
        return out;
      // 遍历归一化后的范围，收集成员
      for (int64_t i = s; i <= e; ++i)
        out.push_back(vec[static_cast<size_t>(i)].second);
    }
    // 子情况2：当前用跳表存储
    else
    {
      it->second.sl->rangeByRank(start, stop, out); // 调用跳表的范围查询接口
    }
    return out;
  }

  /**
   * @brief 查询 ZSet 成员的分值（对应 Redis ZSCORE 命令）
   * @param key ZSet 键名
   * @param member 成员
   * @return std::optional<double> 存在则返回分值，否则返回 std::nullopt
   * @note 核心：通过 member_to_score 哈希表 O(1) 查找，无需遍历 vector/跳表
   */
  std::optional<double> KeyValueStore::zscore(const std::string &key, const std::string &member)
  {
    std::lock_guard<std::mutex> lk(mu_);
    int64_t now = nowMs();
    cleanupIfExpiredZSet(key, now); // 先清理过期键
    auto it = zmap_.find(key);
    if (it == zmap_.end())
      return std::nullopt; // ZSet 键不存在
    auto mit = it->second.member_to_score.find(member);
    if (mit == it->second.member_to_score.end())
      return std::nullopt; // 成员不存在
    return mit->second; // 返回分值
  }

  /**
   * @brief 为 ZSet 键设置过期时间戳（底层接口，适配持久化恢复）
   * @param key ZSet 键名
   * @param expire_at_ms 过期时间戳（毫秒）
   * @return bool 键存在返回 true，否则 false
   * @note 逻辑和 setHashExpireAtMs 完全一致，保证过期设置接口统一
   */
  bool KeyValueStore::setZSetExpireAtMs(const std::string &key, int64_t expire_at_ms)
  {
    std::lock_guard<std::mutex> lk(mu_);
    auto it = zmap_.find(key);
    if (it == zmap_.end())
      return false;
    it->second.expire_at_ms = expire_at_ms;
    if (expire_at_ms >= 0)
      expire_index_[key] = expire_at_ms;
    else
      expire_index_.erase(key);
    return true;
  }

} // namespace mini_redis