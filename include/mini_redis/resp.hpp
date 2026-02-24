#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace mini_redis {
//RESP 协议类型枚举（RespType）
enum class RespType {
  kSimpleString, // 简单字符串（如 "+OK\r\n"）
  kError, // 错误信息（如 "-ERR invalid command\r\n"）
  kInteger, // 整数（如 ":10086\r\n"）
  kBulkString,// 批量字符串（Redis 最常用，如 "$5\r\nhello\r\n"）
  kArray,// 数组（存储命令参数，如 "*2\r\n$3\r\nSET\r\n$5\r\nhello\r\n"）
  kNull // 空值（如 "$-1\r\n"）
};
//RESP 数据载体（RespValue）
/*
设计思路：用一个结构体兼容所有RESP类型：
对于kSimpleString/kError/kInteger/kBulkString：只用 type + bulk
对于kArray：只用type+array
*/
struct RespValue {
  RespType type = RespType::kNull; //// 数据类型标记
  std::string bulk;               // 存储字符串/整数文本（如 "OK"、"10086"、"SET"）
  std::vector<RespValue> array;   // 仅数组类型使用，存储子元素（如命令参数列表）
};

/*RESP 解析器（RespParser）:这是协议层的核心类，负责从字节流中解析出完整的 RESP 数据，
核心设计是 “增量解析”（应对网络字节流可能分片到达的情况）。*/
class RespParser {
 public:
  // 	把新收到的网络字节流追加到缓存,增量接收数据，不立即解析
  void append(std::string_view data);

  // 尝试从缓存解析一个完整的 RESP 数据, 解析成功：返回 RespValue,数据不完整：返回 nullopt, 解析错误：返回 kError 类型的 RespValue
  std::optional<RespValue> tryParseOne();

  // 解析一个完整数据，同时返回消耗的原始字节,用于 AOF 持久化
  std::optional<std::pair<RespValue, std::string>> tryParseOneWithRaw();

 private:
  // 解析一行（RESP 协议以 \r\n 为分隔符）
  bool parseLine(size_t& pos, std::string& out_line);
  //解析数字（如批量字符串长度、整数类型值）
  bool parseInteger(size_t& pos, int64_t& out_value);
  //解析批量字符串（最常用）
  bool parseBulkString(size_t& pos, RespValue& out);
  //解析简单字符串 / 错误（共用逻辑）
  bool parseSimple(size_t& pos, RespType t, RespValue& out);
  //解析数组（递归解析子元素）
  bool parseArray(size_t& pos, RespValue& out);

 private:
  std::string buffer_;
};
//RESP 序列化工具函数
// 示例：respSimpleString("OK") → "+OK\r\n"
std::string respSimpleString(std::string_view s);
// 示例：respError("invalid command") → "-ERR invalid command\r\n"
std::string respError(std::string_view s);
// 示例：respBulk("hello") → "$5\r\nhello\r\n"
std::string respBulk(std::string_view s);
// 返回 "$-1\r\n"（空批量字符串）
std::string respNullBulk();
// 示例：respInteger(100) → ":100\r\n"
std::string respInteger(int64_t v);

}  // namespace mini_redis


