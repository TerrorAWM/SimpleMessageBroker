# 简易消息中间件 — 图书借阅系统

基于事件驱动架构和发布/订阅模式的简易消息中间件，使用 Java Socket 实现。
支持主题订阅、异步消息分发、线程池连接管理、客户端心跳保活、失活连接清理与客户端断线自动重连。

## 项目结构

```
SimpleMessageBroker/
├── src/broker/
│   ├── Message.java           # 消息实体类（topic + payload + timestamp）
│   ├── MessageBroker.java     # 消息中间件 Broker 服务器
│   ├── BrokerClient.java      # 客户端 API（发布/订阅 + onEvent 回调）
│   └── BookLendingDemo.java   # 图书借阅系统演示主程序
├── test/broker/
│   └── BrokerIntegrationTest.java # 自动化集成测试
├── docs/
│   └── 性能分析报告.md         # 吞吐率与延迟分析
├── scripts/
│   └── test.sh                # 编译并运行自动化测试
└── README.md
```

## 编译与运行

环境要求：JDK 8+。以下命令均使用项目内相对路径，适用于 Windows、macOS 和 Linux。

### macOS / Linux

```bash
cd SimpleMessageBroker

# 编译
javac -encoding UTF-8 -d out src/broker/*.java

# 运行
java -Dfile.encoding=UTF-8 -cp out broker.BookLendingDemo
```

### Windows PowerShell

```powershell
cd SimpleMessageBroker
javac -encoding UTF-8 -d out src/broker/*.java
java -Dfile.encoding=UTF-8 -cp out broker.BookLendingDemo
```

## 自动化测试

macOS / Linux 可直接运行：

```bash
cd SimpleMessageBroker
./scripts/test.sh
```

Windows PowerShell 可运行：

```powershell
cd SimpleMessageBroker
javac -encoding UTF-8 -d out-test src/broker/*.java test/broker/*.java
java -Dfile.encoding=UTF-8 -cp out-test broker.BrokerIntegrationTest
```

测试覆盖：

- 发布者向主题发布消息后，订阅者能够收到正确内容。
- `publishNoWait` 异步发布与包含换行、引号、反斜杠、中文和首尾空格的 payload 无损往返。
- 同一客户端并发请求通过请求 ID 正确匹配响应。
- 正常客户端通过 `PING/PONG` 心跳保持连接。
- Broker 自动关闭并清理超过超时时间未发送心跳的客户端。
- Broker 重启后客户端自动重连并确认恢复订阅。
- Broker 达到配置的最大连接数后拒绝额外连接。

## 心跳与重连机制

- 客户端默认每 3 秒向 Broker 发送一次 `PING`。
- Broker 收到心跳后回复 `PONG`，并更新客户端最后活动时间。
- Broker 默认每 3 秒检查一次连接，15 秒无活动即关闭并移除失活客户端。
- 客户端若连续 5 个心跳周期未收到 `PONG`，判定 Broker 失联，自动重连并恢复此前订阅。
- 恢复订阅会等待并校验 Broker 响应，确认成功后才报告重连完成。
- 测试可通过扩展构造方法配置更短的心跳间隔和超时时间。

## 其他设计要点

- **有界资源管理**：Broker 使用带上限的连接线程池、容量为 10000 的消息队列和每客户端有界发送队列；慢订阅者不会阻塞全局分发线程。
- **请求响应匹配**：同步请求使用 `REQ <id>` / `RES <id>` 关联响应，支持同一客户端并发调用并忽略迟到响应。
- **同步 / 异步发布**：`publish` 发送后等待 Broker 接收入队确认；`publishNoWait` 不等待 ACK，适用于吞吐测试等高频场景。
- **payload 传输**：客户端 API 使用 Base64 将 payload 封装进单行协议，支持换行和首尾空格无损往返。
- **端口配置**：Broker 端口可通过命令行参数或环境变量 `BROKER_PORT` 指定，默认 `9999`。例如 `java -cp out broker.MessageBroker 8888`。

当前实现提供的是内存级消息传递，不包含磁盘持久化、消费者 ACK 或 Broker 崩溃后的消息恢复，不应视为持久化可靠消息队列。

性能测试方法和结果见 [docs/性能分析报告.md](docs/性能分析报告.md)。

### VSCode

1. 安装 Extension Pack for Java
2. 运行 BookLendingDemo.java
