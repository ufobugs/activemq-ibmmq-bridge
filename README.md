# ActiveMQ Classic → IBM MQ 文本转发

使用 ActiveMQ Classic 持久订阅读取 Topic，把 JMS `TextMessage` 的正文写入 IBM MQ 队列。IBM MQ 使用无 TLS 的 TCP 客户端连接，写入 UTF-8 文本（CCSID 1208），省略 MQRFH2。转发仅使用正文。

## 启动

构建需要 JDK 17 或 21 和 Maven。运行脚本使用 `JAVA_HOME` 中的 Java，未设置时使用 `PATH` 中的 Java。在工程目录下构建：

```powershell
mvn clean package
```

将 `bridge.example.properties` 复制为 `bridge.properties`，填写 ActiveMQ 的 TCP 地址、Topic、持久订阅名称和客户端 ID，以及 IBM MQ 的主机、端口、队列管理器、SVRCONN 通道和目标队列。使用账号认证时，配置对应的 `.user`，并在启动进程的环境中注入对应密码。

| 配置项 | 对应密码环境变量 |
| --- | --- |
| `activemq.user` | `ACTIVEMQ_PASSWORD` |
| `ibmmq.user` | `IBMMQ_PASSWORD` |

Windows 启动：

```powershell
.\start.bat
```

Linux 启动：

```sh
sh ./start.sh
```

两个脚本默认读取脚本同目录下的 `bridge.properties`，也接受一个配置文件路径。部署时保留脚本、`target/mq-bridge.jar` 和 `target/lib/` 的目录结构。

## 投递行为

- 首次连上 ActiveMQ 时注册持久订阅。订阅可以接收建立后离线期间积压、仍由 broker 保留的消息。重启时继续使用同一组 `activemq.clientId` 和 `activemq.subscription`，每组只运行一个实例。
- 任一 MQ 初始化连接失败或运行中检测到断线时，程序暂停转发，等待 `retry.seconds` 秒（默认 5 秒）后重建两端连接，恢复后继续使用原持久订阅。ActiveMQ 重启后能否保留待转发消息取决于 broker 的持久化配置和消息投递模式。
- 写入 IBM MQ 使用持久消息，先提交 IBM MQ，再提交 ActiveMQ。两次提交之间如果进程退出，恢复时可能重复投递。
- 遇到其他 JMS 消息类型时，记录源消息 ID 和类型，回滚并暂停重试。处理异常消息后才会继续转发后续消息。运行日志省略消息正文。

联调时先启动程序并等到日志出现 `Forwarding`，再向 Topic 发布一条包含中文和换行的 JMS 文本消息，在 IBM MQ 队列核对正文。恢复测试可以先让目标暂时不可达，再向已建立持久订阅的 Topic 发布测试消息，恢复目标后检查它是否到达。
