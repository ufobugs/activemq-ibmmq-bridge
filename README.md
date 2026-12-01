# ActiveMQ Classic → IBM MQ 文本转发

从 ActiveMQ Classic 队列读取 JMS `TextMessage`，把正文写入 IBM MQ 队列。IBM MQ 使用无 TLS 的 TCP 客户端连接，写入 UTF-8 文本（CCSID 1208），省略 MQRFH2。转发仅使用正文。

## 启动

构建需要 JDK 17 或 21 和 Maven。可在启动脚本顶部取消 `JAVA_HOME` 设置行的注释，并填入服务器的 JDK 安装目录。保留注释时，脚本沿用环境中的 `JAVA_HOME`，若未设置则使用 `PATH` 中的 Java。在工程目录下构建：

```powershell
mvn package
```

将 `bridge.example.properties` 复制为 `bridge.properties`，填写 ActiveMQ 的连接地址和来源队列，以及 IBM MQ 的主机、端口、队列管理器、SVRCONN 通道和目标队列。从旧版升级时，把 `activemq.topic` 改为 `activemq.queue`，并删除 `activemq.clientId` 和 `activemq.subscription`。

| 账号配置项 | 密码来源 |
| --- | --- |
| `activemq.user` | `bridge.properties` 中的 `activemq.password`。省略该配置项时读取 `ACTIVEMQ_PASSWORD` 环境变量。 |
| `ibmmq.user` | `IBMMQ_PASSWORD` 环境变量。 |

配置文件采用 Java properties 格式。密码中如果有反斜杠，写成 `\\`。实际配置文件应保存在服务器上，并限制为运行账号可读。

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

- 同一个 ActiveMQ 队列上的多个消费者会竞争消息。替换旧程序时，先停掉旧程序，再启动本程序。
- 任一 MQ 连接失败且错误传到程序后，程序暂停转发，等待 `retry.seconds` 秒（默认 5 秒）后重建两端连接。用 `failover:` 地址时，ActiveMQ 客户端会先按 URI 的设置重连。ActiveMQ 重启后能否保留待转发消息取决于 broker 的持久化配置和消息投递模式。
- 写入 IBM MQ 使用持久消息，先提交 IBM MQ，再提交 ActiveMQ。两次提交之间如果进程退出，恢复时可能重复投递。
- 遇到其他 JMS 消息类型时，记录源消息 ID 和类型，回滚并暂停重试。处理异常消息后才会继续转发后续消息。运行日志省略消息正文。

联调时先启动程序并等到日志出现 `Forwarding`，再向来源队列写一条包含中文和换行的 JMS 文本消息，在 IBM MQ 队列核对正文。恢复测试可以先让目标暂时不可达，再向来源队列写入测试消息，恢复目标后检查它是否到达。
