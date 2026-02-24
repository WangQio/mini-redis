// chrono/thread：时间/线程相关（备用，当前主要用在信号处理）
#include <chrono>
// csignal：信号处理（处理Ctrl+C等退出信号）
#include <csignal>
// cstring：字符串基础操作
#include <cstring>
// iostream：控制台输入输出
#include <iostream>
// string：C++字符串处理
#include <string>
// thread：线程相关
#include <thread>

// 项目核心头文件（按依赖顺序引入）
#include "mini_redis/server.hpp"       // 服务端核心类（事件循环、网络处理）
#include "mini_redis/config.hpp"       // 配置结构体定义（端口、绑定IP等）
#include "mini_redis/config_loader.hpp"// 配置文件加载工具
#include "mini_redis/aof.hpp"          // AOF持久化（头文件引入但未直接使用，可能是预留）

// 命名空间：避免全局命名冲突（大型C++项目标配）
namespace mini_redis
{

  // 全局原子变量：标记服务是否需要停止（volatile防止编译器优化，sig_atomic_t适配信号处理）
  // 为什么用原子类型？因为信号处理函数是异步执行的，避免竞态条件
  static volatile std::sig_atomic_t g_should_stop = 0;

  /**
   * 信号处理函数：捕获SIGINT(Ctrl+C)/SIGTERM(系统终止)信号
   * @param signum 信号编号（未使用，用(void)避免编译警告）
   */
  void handle_signal(int signum)
  {
    (void)signum;  // 显式忽略参数，消除编译警告
    g_should_stop = 1;  // 设置停止标志，让服务端优雅退出
  }

  /**
   * 打印程序使用帮助
   * @param argv0 程序名称（argv[0]）
   */
  void print_usage(const char *argv0)
  {
    std::cout << "mini-redis usage:\n"
              << "  " << argv0 << " [--port <port>] [--bind <ip>] [--config <file>]" << std::endl;
  }

  /**
   * 解析命令行参数
   * @param argc 参数个数
   * @param argv 参数数组
   * @param out_config 输出参数：解析后的配置信息
   * @return 解析成功返回true，失败返回false
   */
  bool parse_args(int argc, char **argv, ServerConfig &out_config)
  {
    // 遍历所有参数（从1开始，argv[0]是程序名）
    for (int i = 1; i < argc; ++i)
    {
      const std::string arg = argv[i];
      // 解析--port参数：设置服务监听端口
      if (arg == "--port" && i + 1 < argc)
      {
        out_config.port = static_cast<uint16_t>(std::stoi(argv[++i]));
      }
      // 解析--bind参数：设置服务绑定的IP地址
      else if (arg == "--bind" && i + 1 < argc)
      {
        out_config.bind_address = argv[++i];
      }
      // 解析--config参数：从配置文件加载配置
      else if (arg == "--config" && i + 1 < argc)
      {
        std::string file = argv[++i];
        std::string err;
        // 加载配置文件，失败则输出错误并返回false
        if (!mini_redis::loadConfigFromFile(file, out_config, err))
        {
          std::cerr << err << std::endl;
          return false;
        }
      }
      // 解析-h/--help：打印帮助信息
      else if (arg == "-h" || arg == "--help")
      {
        print_usage(argv[0]);
        return false;
      }
      // 未知参数：打印错误和帮助信息
      else
      {
        std::cerr << "Unknown argument: " << arg << std::endl;
        print_usage(argv[0]);
        return false;
      }
    }
    // 所有参数解析成功
    return true;
  }

  /**
   * 启动服务端核心逻辑
   * @param config 服务配置（端口、绑定IP等）
   * @return 服务退出码（0成功，非0失败）
   */
  int run_server(const ServerConfig &config)
  {
    // 注册信号处理函数：捕获Ctrl+C(SIGINT)和系统终止(SIGTERM)信号
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);
    
    // 创建Server实例：传入配置，初始化网络、epoll、数据存储等
    mini_redis::Server srv(config);
    
    // 启动Server的事件循环（核心！所有客户端请求都在这里处理）
    // run()函数是阻塞的，直到服务停止
    return srv.run();
  }

} // namespace mini_redis

/**
 * 程序入口函数
 * @param argc 参数个数
 * @param argv 参数数组
 * @return 程序退出码
 */
int main(int argc, char **argv)
{
  // 1. 初始化默认配置（ServerConfig结构体有默认值，比如默认端口6379）
  mini_redis::ServerConfig config;
  
  // 2. 解析命令行参数：覆盖默认配置，失败则退出（返回1）
  if (!mini_redis::parse_args(argc, argv, config))
  {
    return 1;
  }
  
  // 3. 启动服务端：返回服务退出码
  return mini_redis::run_server(config);
}