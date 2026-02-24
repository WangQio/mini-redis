#include "mini_redis/resp.hpp"

#include <charconv>

namespace mini_redis
{
  /*
    缓存网络数据
    作用：把从网络收到的字节流追加到内部缓存 buffer_ 中 
    为什么需要：网络数据是分片到达的（比如一次只收到 *2\r\n$3\r\nSE），必须先缓存，等数据完整后再解析
  */
  void RespParser::append(std::string_view data) { buffer_.append(data.data(), data.size()); }

  /*
  解析一行（RESP 协议的基础分隔）
  */
  //$3\r\nabc\r\n
  bool RespParser::parseLine(size_t &pos, std::string &out_line)
  {
    size_t end = buffer_.find("\r\n", pos);
    if (end == std::string::npos)
      return false;  // 没找到\r\n，数据不完整
    out_line.assign(buffer_.data() + pos, end - pos); // 提取\r\n前的内容
    pos = end + 2; // 移动指针到\r\n之后(引用传递，记录当前解析位置，解析后会更新)
    return true;
  }

  //解析整数（如批量字符串长度、整数类型值）
  bool RespParser::parseInteger(size_t &pos, int64_t &out_value)
  {
    std::string line;
    if (!parseLine(pos, line))// 先解析出整数字符串（如"5"、"-1"）
      return false;
    auto first = line.data(); //$3\r\nabc\r\n
    auto last = line.data() + line.size();
    int64_t v = 0;
    auto [ptr, ec] = std::from_chars(first, last, v);// C++17 高效字符串转整数
    if (ec != std::errc() || ptr != last) // 转换失败（如非数字）或未完全转换
      return false;
    out_value = v;
    return true;
  }

  //解析简单字符串 / 错误（共用逻辑）
  bool RespParser::parseSimple(size_t &pos, RespType t, RespValue &out)//$3\r\nabc\r\n
  {
    std::string s;
    if (!parseLine(pos, s))
      return false;
    /*
    示例：解析 +OK\r\n → out.type=kSimpleString，out.bulk="OK"；解析 -ERR invalid\r\n → out.type=kError，out.bulk="ERR invalid"*/
    out.type = t; // 区分是kSimpleString还是kError
    out.bulk = std::move(s);// 移动语义，避免拷贝
    return true;
  }

  //核心解析函数（处理复杂类型）
  bool RespParser::parseBulkString(size_t &pos, RespValue &out)
  {
    int64_t len = 0;
    if (!parseInteger(pos, len))// 第一步：解析长度（如$5\r\nhello\r\n中的5）
      return false;
    // 处理空批量字符串（$ -1\r\n）
    if (len == -1)
    {
      out.type = RespType::kNull;
      return true;
    }
    if (len < 0) // 长度非法
      return false;
       // 检查缓存是否包含完整的批量字符串（长度 + \r\n）
    if (buffer_.size() < pos + static_cast<size_t>(len) + 2) 
      return false;
    // 告诉上层逻辑：这是一个批量字符串类型；
    out.type = RespType::kBulkString;
    //提取批量字符串的内容
    out.bulk.assign(buffer_.data() + pos, static_cast<size_t>(len));
    pos += static_cast<size_t>(len);  //$3\r\nabc\r\n
    /*校验结尾的 \r\n（协议格式校验）
     1. 条件1：pos + 1 < buffer_.size() → 确保 pos 和 pos+1 都在缓存范围内（避免越界）；
     2. 条件2：buffer_[pos] == '\r' && buffer_[pos+1] == '\n' → 确保结尾是标准分隔符；
     为什么要校验？防止内容被截断，或协议格式错误（比如结尾是 \n\r）；
    */
    if (!(pos + 1 < buffer_.size() && buffer_[pos] == '\r' && buffer_[pos + 1] == '\n'))
      return false;
    pos += 2; //更新pos到批量字符串结束后的位置
    return true;
  }

  bool RespParser::parseArray(size_t &pos, RespValue &out)
  {
    // ===================== 第一步：解析数组的元素个数（核心依赖 parseInteger） =====================
    int64_t count = 0; // 初始化元素个数变量（仅占位，parseInteger 会覆盖）
    // 调用 parseInteger 解析数组元素个数（如 *3\r\n 中的 3）：
    // 1. 内部调用 parseLine 提取 "3"（字符串）→ 转成整数 3 → 赋值给 count；
    // 2. pos 被更新为跳过 "3\r\n" 后的位置；
    // 3. 解析失败（数据不完整/非数字）→ 返回 false；
    if (!parseInteger(pos, count))
      return false;

    // ===================== 第二步：处理 Redis 协议的“空数组” =====================
    // Redis 规定：*-1\r\n 表示“空数组”（null），不是元素个数为-1的数组；
    // 比如客户端执行 LRANGE key 0 -1 但 key 不存在，可能返回 *-1\r\n；
    if (count == -1)
    {
      out.type = RespType::kNull; // 标记为 null 类型
      return true; // 解析成功（空数组也是合法的）
    }

    // ===================== 第三步：校验元素个数合法性 =====================
    // count < 0 且 !=-1 → 非法个数（比如 *-2\r\n），直接返回解析失败；
    // 拒绝格式错误的数据包，避免后续循环出错；
    if (count < 0)
      return false;

    // ===================== 第四步：初始化数组类型和存储容器 =====================
    out.type = RespType::kArray; // 标记当前 RespValue 为数组类型
    out.array.clear(); // 清空原有数据（避免脏数据）
    // reserve 预分配内存：根据元素个数提前分配空间，避免循环中频繁扩容（提升性能）；
    // static_cast<size_t>(count)：转无符号整数，符合 vector 的 size_type 类型；
    out.array.reserve(static_cast<size_t>(count));

    // ===================== 第五步：循环解析每一个数组元素（核心逻辑） =====================
    // 数组有 count 个元素，需要逐个解析；
    for (int64_t i = 0; i < count; ++i)
    {
      // 检查 pos 是否超出缓存长度 → 数据不完整（比如只解析了2个元素，缓存就没数据了）；
      if (pos >= buffer_.size())
        return false;

      // 读取当前元素的类型前缀（RESP 协议的核心标识：+/-/:/$/*）；
      // pos++：读取后立即移动指针，指向下一个位置；
      char prefix = buffer_[pos++];

      // 存储单个元素的解析结果；
      RespValue elem;
      bool ok = false; // 标记当前元素是否解析成功

      // 根据前缀分发到对应的解析函数（多态解析）；
      switch (prefix)
      {
      // 前缀 '+' → 简单字符串（如 +OK\r\n）；
      case '+':
        ok = parseSimple(pos, RespType::kSimpleString, elem);
        break;

      // 前缀 '-' → 错误信息（如 -ERR invalid command\r\n）；
      case '-':
        ok = parseSimple(pos, RespType::kError, elem);
        break;

      // 前缀 ':' → 整数类型（如 :100\r\n）；
      case ':':
      {
        int64_t v = 0;
        // 调用 parseInteger 解析整数值；
        ok = parseInteger(pos, v);
        if (ok)
        {
          elem.type = RespType::kInteger; // 标记为整数类型
          elem.bulk = std::to_string(v); // 把整数转成字符串存储（统一用 bulk 字段）；
        }
        break;
      }

      // 前缀 '$' → 批量字符串（如 $3\r\nkey\r\n）；
      case '$':
        ok = parseBulkString(pos, elem);
        break;

      // 前缀 '*' → 嵌套数组（如 *2\r\n*3\r\nSET\r\nkey\r\nvalue\r\n*1\r\nGET\r\n）；
      case '*':
        ok = parseArray(pos, elem); // 递归解析嵌套数组（核心！支持多维数组）；
        break;

      // 未知前缀 → 协议错误，直接返回失败；
      default:
        return false;
      }

      // 当前元素解析失败（数据不完整/格式错误）→ 整个数组解析失败；
      if (!ok)
        return false;

      // 把解析成功的元素移入数组（std::move 避免拷贝，提升性能）；
      // emplace_back 直接在 vector 中构造对象，比 push_back 更高效；
      out.array.emplace_back(std::move(elem));
    }

    // ===================== 第六步：所有元素解析完成，返回成功 =====================
    return true;
  }

  std::optional<RespValue> RespParser::tryParseOne()
  {
    // ===================== 第一步：快速判断缓存是否为空 =====================
    // 如果缓存里没有任何数据，直接返回 nullopt（无数据可解析）
    if (buffer_.empty())
      return std::nullopt;

    // ===================== 第二步：初始化解析指针和结果对象 =====================
    size_t pos = 0;                // 解析指针，从缓存起始位置开始
    char prefix = buffer_[pos++];  // 读取第一个字符（RESP 类型前缀，如 +/:/$/*），并把 pos 移到下一位
    RespValue out;                 // 存储解析结果的对象
    bool ok = false;               // 标记解析是否成功

    // ===================== 第三步：根据前缀分发到对应解析函数 =====================
    // RESP 协议的核心：第一个字符标识数据类型，不同类型走不同解析逻辑
    switch (prefix)
    {
    // 场景1：简单字符串（如 +OK\r\n）→ 调用 parseSimple 解析
    case '+':
      ok = parseSimple(pos, RespType::kSimpleString, out);
      break;

    // 场景2：错误信息（如 -ERR invalid command\r\n）→ 调用 parseSimple 解析
    case '-':
      ok = parseSimple(pos, RespType::kError, out);
      break;

    // 场景3：整数类型（如 :100\r\n）→ 调用 parseInteger 解析
    case ':':
    {
      int64_t v = 0;
      // 解析出整数值（如 100）
      ok = parseInteger(pos, v);
      if (ok)
      {
        // 解析成功：标记类型为整数，把数值转字符串存入 bulk（统一存储格式）
        out.type = RespType::kInteger;
        out.bulk = std::to_string(v);
      }
      break;
    }

    // 场景4：批量字符串（如 $5\r\nhello\r\n）→ 调用 parseBulkString 解析
    case '$':
      ok = parseBulkString(pos, out);
      break;

    // 场景5：数组（如 *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n）→ 调用 parseArray 解析
    case '*':
      ok = parseArray(pos, out);
      break;

    // 场景6：非法前缀（如 #、@ 等）→ 返回协议错误
    default:
      return RespValue{RespType::kError, std::string("protocol error"), {}};
    }

    // ===================== 第四步：处理解析不完整的情况 =====================
    // ok=false → 数据不完整（比如只收到 $5\r\nhe，没收到 llo\r\n）
    // 返回 nullopt，解析器等待后续 append 补充数据
    if (!ok)
      return std::nullopt;

    // ===================== 第五步：清理缓存中已解析的字节 =====================
    // 关键！解析完成后，移除缓存中已处理的字节（0 到 pos 位置），避免重复解析
    // 比如缓存是 "$5\r\nhello\r\n"，pos=9 → erase(0,9) 后缓存为空
    buffer_.erase(0, pos);

    // ===================== 第六步：返回解析结果 =====================
    return out;
  }

  std::optional<std::pair<RespValue, std::string>> RespParser::tryParseOneWithRaw()
  {
    // 第一步：检查缓存是否为空 → 空则返回 nullopt（无数据可解析）
    if (buffer_.empty())
      return std::nullopt;

    // 第二步：初始化解析指针和结果变量
    size_t pos = 0;                // 解析起始位置（从缓存开头开始）
    char prefix = buffer_[pos++];  // 读取第一个字符（RESP 类型前缀：+/-/:/$/ *）
    RespValue out;                 // 存储解析后的结构化数据
    bool ok = false;               // 标记解析是否成功

    // 第三步：根据前缀分发到对应解析函数（和 tryParseOne 完全一致）
    switch (prefix)
    {
    case '+': // 简单字符串（如 +OK\r\n）
      ok = parseSimple(pos, RespType::kSimpleString, out);
      break;
    case '-': // 错误信息（如 -ERR invalid\r\n）
      ok = parseSimple(pos, RespType::kError, out);
      break;
    case ':': // 整数类型（如 :100\r\n）
    {
      int64_t v = 0;
      ok = parseInteger(pos, v);  // 解析出整数数值
      if (ok)
      {
        out.type = RespType::kInteger;
        out.bulk = std::to_string(v); // 转成字符串存入 bulk
      }
      break;
    }
    case '$': // 批量字符串（如 $5\r\nhello\r\n）
      ok = parseBulkString(pos, out);
      break;
    case '*': // 数组（如 *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n）
      ok = parseArray(pos, out);
      break;
    default: // 非法前缀（如 #、@ 等）→ 返回协议错误
      return std::make_optional(std::make_pair(
        RespValue{RespType::kError, std::string("protocol error"), {}}, 
        std::string() // 原始字节为空
      ));
    }

    // 第四步：判断解析是否成功 → 失败则返回 nullopt（数据不完整）
    if (!ok)
      return std::nullopt;

    // 第五步：提取本次解析消耗的原始字节（核心！区别于 tryParseOne）
    // buffer_.data()：缓存起始地址；pos：本次解析消耗的字节数
    // 比如解析 $5\r\nhello\r\n → pos=11 → 提取前11字节作为 raw
    std::string raw(buffer_.data(), pos);

    // 第六步：清理缓存中已解析的字节（和 tryParseOne 一致）
    buffer_.erase(0, pos);

    // 第七步：返回解析结果 + 原始字节（move 语义避免拷贝，提升性能）
    return std::make_pair(std::move(out), std::move(raw));
  }

  // 场景1：客户端执行 SET key value 成功 → 返回 OK
  //std::string resp = respSimpleString("OK"); // 生成 "+OK\r\n"
  std::string respSimpleString(std::string_view s) { return std::string("+") + std::string(s) + "\r\n"; }
  //std::string resp = respError("invalid command"); 生成-invalid command\r\n
  std::string respError(std::string_view s) { return std::string("-") + std::string(s) + "\r\n"; }
  std::string respBulk(std::string_view s)
  {
    return "$" + std::to_string(s.size()) + "\r\n" + std::string(s) + "\r\n";
  }
  std::string respNullBulk() { return "$-1\r\n"; }
  std::string respInteger(int64_t v) { return ":" + std::to_string(v) + "\r\n"; }

} // namespace mini_redis
