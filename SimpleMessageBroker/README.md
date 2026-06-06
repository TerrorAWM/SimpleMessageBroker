# 简易消息中间件 — 图书借阅系统

基于事件驱动架构和发布/订阅模式的简易消息中间件，使用 Java Socket 实现。

## 项目结构

```
SimpleMessageBroker/
├── src/broker/
│   ├── Message.java           # 消息实体类（topic + payload + timestamp）
│   ├── MessageBroker.java     # 消息中间件 Broker 服务器
│   ├── BrokerClient.java      # 客户端 API（发布/订阅 + onEvent 回调）
│   └── BookLendingDemo.java   # 图书借阅系统演示主程序
└── README.md
```

## 编译与运行

环境要求：JDK 8+

### 命令行

```bash
cd D:/SimpleMessageBroker

# 编译
javac -encoding UTF-8 -d out src/broker/*.java

# 运行
java -Dfile.encoding=UTF-8 -cp out broker.BookLendingDemo
```

### VSCode

1. 安装 Extension Pack for Java
2. 运行 BookLendingDemo.java
