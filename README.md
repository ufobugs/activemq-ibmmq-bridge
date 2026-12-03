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

## Linux 后台运行

以 `/opt/mq-bridge` 为部署目录，可以从任意目录执行：

```sh
nohup sh /opt/mq-bridge/start.sh >> /opt/mq-bridge/bridge.log 2>&1 </dev/null &
echo $! > /opt/mq-bridge/bridge.pid
tail -f /opt/mq-bridge/bridge.log
```

`Forwarding` 表示相应消费者已初始化，并显示当前 ActiveMQ 确认模式。修改配置后需要重启。先用 `ps -p "$(cat /opt/mq-bridge/bridge.pid)" -o pid,args` 核对 PID 对应的 JAR，再用 `kill -TERM "$(cat /opt/mq-bridge/bridge.pid)"` 停止。确认旧进程退出后再启动新版。

## 投递行为

- 同一个 ActiveMQ 队列上的多个消费者会竞争消息。替换旧程序时，先停掉旧程序，再启动本程序。
- 任一 MQ 连接失败且错误传到程序后，程序暂停转发，等待 `retry.seconds` 秒（默认 5 秒）后重建两端连接。用 `failover:` 地址时，ActiveMQ 客户端会先按 URI 的设置重连。ActiveMQ 重启后能否保留待转发消息取决于 broker 的持久化配置和消息投递模式。
- `bridge.consumers` 设置并行消费者数，默认 2。每个消费者独立连接两端 MQ，并独立提交和重试。并发时批次可能以不同顺序写入 IBM MQ。需要保持单消费者时设为 1。
- `bridge.batch.size` 设置每个消费者每批最多提交的消息数，默认 500。收到首条后最多等待约 100 毫秒凑批，达到条数或时间就提交已有消息。每个消费者的 ActiveMQ 预取量与批量大小相同。设为 1 可逐条提交。
- 写入 IBM MQ 使用持久消息。`activemq.ack.mode=transactional`（默认）每批先提交 IBM MQ，再提交 ActiveMQ。两次提交之间如果进程退出，恢复时该批可能重复投递。
- `activemq.ack.mode=auto` 使用 ActiveMQ 非事务自动确认，由客户端异步发送 ACK，IBM MQ 仍按批提交。如果 ActiveMQ 已确认，而 IBM MQ 写入或提交失败，或进程在 IBM MQ 提交前退出，这批消息可能丢失。
- 遇到其他 JMS 消息类型时，程序记录消息 ID 和类型，关闭当前会话后重试。IBM MQ 未提交的批次会回滚。在 `transactional` 模式下，源端未提交的消息可重投。在 `auto` 模式下，源端已确认的消息可能丢失。

联调时先启动程序并等到日志出现 `Forwarding`，再向来源队列写一条包含中文和换行的 JMS 文本消息，在 IBM MQ 队列核对正文。恢复测试可以先让目标暂时不可达，再向来源队列写入测试消息，恢复目标后检查它是否到达。

## 吞吐统计

在 `bridge.properties` 中设置 `bridge.metrics.enabled=true` 并重启。此功能默认关闭。开启后各消费者约每 10 秒输出一次汇总：

```sh
tail -f /opt/mq-bridge/bridge.log | grep 'IBM MQ metrics'
```

| 字段 | 含义 |
| --- | --- |
| `committedMessages` | 本窗口内 IBM MQ 提交成功的消息条数 |
| `messagesPerSecond` | 本消费者每秒成功提交的消息条数。将同一时段各消费者的值相加，可估算总吞吐 |
| `avgBatchSize` | 平均每批成功提交的条数 |
| `avgCommitMs`、`maxCommitMs` | IBM MQ 提交的平均和最大耗时，单位为毫秒 |

统计只在 IBM MQ 提交成功后累计。提交耗时只覆盖 `commit()` 调用。线程在 MQ 调用中等待时，该线程的下一次汇总会推迟。调优时在源队列有积压的时段，每次只改消费者数或批量上限中的一项，用相同长度的采样窗口比较。
