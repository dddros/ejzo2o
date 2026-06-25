# MQ 消费消息可靠性详解

## 1. 文档目的

这份文档基于当前仓库里已经存在的实现，专门解释“抢券消息”在消费侧如何尽量做到不丢、可重试、可补偿、可恢复最终一致性。

本文覆盖的核心链路包括：

- 生产端把抢券成功结果发送到 `RabbitMQ`
- 监听容器自动 `ACK/NACK`
- `Spring Retry` 自动重试
- 消费端业务幂等与顺序校验
- `ErrorMessageRecoverer` 重试耗尽后的错误转移
- `DLQ` 对脏消息的隔离
- 定时补偿重投

说明：

- 文中的代码块都来自当前仓库的真实实现，我在展示时补充了注释，方便阅读。
- 个别地方我会明确标注“实现前提”或“注意事项”，避免把“框架支持”误解成“当前环境一定已经完全生效”。

---

## 2. 先看整体流程图

下面这张图可以先建立全局认识。它回答的是一条抢券消息从“生产出来”到“消费成功 / 失败兜底 / 后续补偿”的完整路径。

**整体流程文本化表示：**

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          【正常消费流程】                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  1️⃣  用户请求                                                                │
│      └─→ 用户触发抢券操作                                                     │
│                                                                               │
│  2️⃣  Redis Lua 原子性检查                                                     │
│      └─→ 检查库存、用户限领数量等条件，seizeSeq > 0 表示成功                  │
│                                                                               │
│  3️⃣  构建 MQ 消息                                                             │
│      └─→ 将 seizeSeq、userId、activityId 等信息封装成消息对象              │
│                                                                               │
│  4️⃣  发送至 market.exchange 交换机                                           │
│      ├─→ 发送成功：消息进入 coupon.seize.queue                              │
│      └─→ 发送失败：写入 fail_msg 表，由生产端补偿任务重发                   │
│                                                                               │
│  5️⃣  @RabbitListener 监听并接收                                              │
│      └─→ 监听容器从队列中获取消息                                            │
│                                                                               │
│  6️⃣  解析和校验消息                                                           │
│      ├─→ 非法消息（格式错误、字段缺失等）                                   │
│      │   ├─→ 抛出 AmqpRejectAndDontRequeueException                        │
│      │   ├─→ Broker 按死信规则处理                                         │
│      │   └─→ 消息进入 coupon.seize.dlq（死信队列）                        │
│      │                                                                       │
│      └─→ 合法消息                                                           │
│          └─→ 继续传递给 singleProcess 业务处理器                            │
│                                                                               │
│  7️⃣  业务幂等性检查（singleProcess）                                         │
│      ├─→ 查询数据库中该用户已领券数量（count）                              │
│      │                                                                       │
│      ├─→ 分支 A：count >= seizeSeq                                           │
│      │   说明：该消息已处理或为重复消息                                      │
│      │   动作：直接忽略，不再创建券记录                                      │
│      │   结果：视为成功消费，自动 ACK                                       │
│      │                                                                       │
│      ├─→ 分支 B：count + 1 == seizeSeq                                       │
│      │   说明：当前消息是下一条应该执行的合法消息                            │
│      │   动作：创建优惠券记录，扣减数据库库存                                │
│      │   结果：事务提交成功，自动 ACK                                       │
│      │                                                                       │
│      └─→ 分支 C：count + 1 < seizeSeq                                        │
│          说明：消息序号跳跃，前序消息未补齐                                  │
│          动作：抛出异常                                                      │
│          结果：进入失败处理流程                                              │
│                                                                               │
│  8️⃣  异常处理链（Spring Retry）                                              │
│      ├─→ 第一次失败                                                          │
│      │   ├─→ 等待 1 秒后重试（initial-interval: 1000）                      │
│      │                                                                       │
│      ├─→ 第二次失败                                                          │
│      │   ├─→ 等待 2 秒后重试（exponential backoff，multiplier: 2）          │
│      │                                                                       │
│      └─→ 第三次失败                                                          │
│          ├─→ 重试耗尽（max-attempts: 3）                                    │
│          └─→ 进入 ErrorMessageRecoverer 恢复器                             │
│                                                                               │
│  9️⃣  ErrorMessageRecoverer 恢复处理                                          │
│      ├─→ 检查该消息的 routingKey 是否在白名单中                            │
│      │   ├─→ 不在白名单：不处理，消息丢失                                   │
│      │   └─→ 在白名单中：继续处理                                           │
│      │                                                                       │
│      └─→ 构建 ErrorRabbitMqMessage                                           │
│          ├─→ 保存原始 exchange（market.exchange）                          │
│          ├─→ 保存原始 routingKey（coupon.seize.key）                       │
│          └─→ 发送至 error.exchange，进入 error.queue                       │
│                                                                               │
│  🔟  补偿任务重发                                                             │
│      ├─→ XXL-JOB 定时任务 rabbitmqErrorMsgPullAndResend                    │
│      ├─→ 从 error.queue 中拉取失败消息                                     │
│      ├─→ 按原始 exchange 和 routingKey 重新投递                            │
│      └─→ 消息重新进入 coupon.seize.queue，重复步骤 5⃣                      │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘
```

**关键点说明：**

- ✅ **正常消息**：通过幂等性检查（分支B）→ 数据落库 → 自动 ACK → 消息从队列删除
- ⚠️  **脏消息**：格式错误 → 拒绝不重回队列 → 进入死信队列隔离
- 🔄 **临时故障**：业务异常 → Spring Retry 最多3次 → 重试成功则 ACK
- 📤 **长期失败**：重试耗尽 → ErrorMessageRecoverer 转移到错误队列 → 定时补偿重投
- 🔧 **生产失败**：发送端失败 → 写入 fail_msg 表 → 生产端补偿任务重发

从这张图里可以先抓住 3 个关键结论：

- 正常消息依靠 `ACK` 从队列中删除。
- 临时故障依靠 `重试 + 幂等` 恢复。
- 长时间失败依靠 `error.queue / DLQ / 定时补偿` 接住。

---

## 3. 关键代码位置

为了后面阅读时能快速对照源码，先把核心文件列出来。

| 作用 | 文件 |
| --- | --- |
| 共享 RabbitMQ 消费配置 | `DEFAULT_GROUP/shared-rabbitmq.yaml` |
| 抢券 MQ 交换机 / 队列 / DLQ 配置 | `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RabbitMQConfig.java` |
| 抢券消息监听器 | `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java` |
| 抢券消费业务处理器 | `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java` |
| 抢券消息 DTO | `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/model/dto/message/SeizeCouponMqMessage.java` |
| 抢券消息生产端入口 | `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java` |
| MQ 发送客户端 | `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/client/RabbitClient.java` |
| 重试耗尽恢复器 | `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/plugins/ErrorMessageRecoverer.java` |
| 错误消息重发器 | `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/plugins/RabbitMqResender.java` |
| 补偿任务 | `jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/handler/XxlJobHandler.java` |

---

## 4. 第 1 层：先把消息可靠地发出去

虽然你这次重点问的是“消费可靠性”，但当前项目的最终一致性链路其实从生产端就开始了。因为如果生产端发送失败，消费端根本没有机会发挥作用。

### 4.1 抢券成功后发送 MQ 消息

下面这段代码来自 `CouponServiceImpl.seizeCoupon()`，它在 Redis Lua 返回成功的 `seizeSeq` 后，构造消息并发送到 `RabbitMQ`。

```java
// CouponServiceImpl.java
@Override
public void seizeCoupon(SeizeCouponReqDTO seizeCouponReqDTO) {
    // 1. 先从缓存读取活动信息，挡住无效请求
    ActivityInfoResDTO activity = activityService.getActivityInfoByIdFromCache(seizeCouponReqDTO.getId());

    // 2. 执行 Lua，原子完成：限领校验 + 库存校验 + Redis 扣减
    Object execute = redisTemplate.execute(
            seizeCouponScript,
            Arrays.asList(resourceStockRedisKey, couponSeizeListRedisKey),
            seizeCouponReqDTO.getId(),
            currentUserId,
            userSeizeLimit);

    long result = NumberUtils.parseLong(execute.toString());
    if (result > 0) {
        // 3. Redis 成功后，把本次抢券结果异步投递到 MQ
        //    seizeSeq 表示“当前用户在该活动下第几次成功抢券”
        SeizeCouponMqMessage message = SeizeCouponMqMessage.builder()
                .userId(currentUserId)
                .activityId(seizeCouponReqDTO.getId())
                .seizeSeq(result)
                .sendTime(System.currentTimeMillis())
                .source("coupon-seize")
                .build();

        rabbitClient.sendMsg(
                RabbitMQConfig.MARKET_EXCHANGE,
                RabbitMQConfig.COUPON_SEIZE_KEY,
                message
        );
        return;
    }
}
```

这段代码的意义是：

- Redis 负责高并发下的“资格判断”和“快速扣减”。
- MQ 负责把“最终落库动作”异步化，避免用户请求直接打数据库。
- `seizeSeq` 被一起带进消息里，后续消费端就能用它做幂等控制。

换句话说，`seizeSeq` 不是一个附带字段，而是这套可靠消费机制的关键锚点。

### 4.2 发送端本身也有重试与失败持久化

下面这段代码来自 `RabbitClient`。它不是消费端逻辑，但它决定了“消息能不能先进入 MQ”。

```java
// RabbitClient.java
@Retryable(
        value = MqException.class,
        maxAttempts = 3,
        backoff = @Backoff(value = 3000, multiplier = 1.5),
        recover = "saveFailMag"
)
public void sendMsg(String exchange, String routingKey, Object msg, Integer delay, Long msgId, boolean isFailMsg) {
    // 1. 将对象序列化为 JSON
    String jsonMsg = JsonUtils.toJsonStr(msg);

    // 2. 生成全局消息 ID，并构建消息体
    msgId = NumberUtils.null2Default(msgId, IdUtil.getSnowflakeNextId());
    Message message = MessageBuilder.withBody(StrUtil.bytes(jsonMsg, CharsetUtil.CHARSET_UTF_8))
            .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
            .setMessageId(msgId.toString())
            .build();

    try {
        // 3. 发送到交换机，异步回调确认 Broker 是否接收成功
        this.rabbitTemplate.convertAndSend(exchange, routingKey, message, new DelayMessagePostProcessor(delay), correlationData);
    } catch (Exception e) {
        // 4. 发送异常时抛 MqException，触发 @Retryable
        MqException mqException = new MqException();
        mqException.setMqId(msgId);
        throw mqException;
    }
}

@Recover
public void saveFailMag(MqException mqException, String exchange, String routingKey, Object msg, Integer delay, String msgId) {
    // 5. 如果发送重试仍然失败，则落 fail_msg 表，等待定时任务补偿
    failMsgDao.save(
            mqException.getMqId(),
            exchange,
            routingKey,
            JsonUtils.toJsonStr(msg),
            delay,
            DateUtils.getCurrentTime() + 10,
            ExceptionUtil.getMessage(mqException)
    );
}
```

这里要理解的是：

- 发送端失败并不是直接丢弃，而是 `重试 3 次`。
- 如果 3 次后还失败，会进入 `fail_msg` 表。
- 后续再由 `producerFailMsgResendJob` 重新发送。

因此，这个项目并不是单纯依赖 RabbitMQ Broker 一次就发成功，而是做了“生产端失败兜底”。

---

## 5. 第 2 层：监听容器自动 ACK/NACK

接下来进入你最关心的消费侧。

### 5.1 共享配置决定 ACK/NACK 与重试行为

下面的配置来自 `DEFAULT_GROUP/shared-rabbitmq.yaml`。`market` 模块通过 Nacos 共享配置引用了这份文件，所以抢券监听器会使用这里的消费参数。

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        acknowledge-mode: auto   # 业务方法执行成功 -> 自动 ACK
                                   # 业务方法抛异常 -> 自动判定失败，走重试/NACK链路
        retry:
          enabled: true          # 开启消费者失败重试
          initial-interval: 1000 # 第一次重试等待 1 秒
          multiplier: 2          # 指数退避
          max-attempts: 3        # 最多 3 次（含首次）
          stateless: true
```

这段配置决定了消费阶段的基础行为：

- `acknowledge-mode: auto`
  - 监听方法不抛异常时，容器自动 `ACK`
  - 监听方法抛异常时，容器自动判定失败
- `retry.enabled: true`
  - 失败后先不立刻放弃，而是由 `Spring Retry` 自动重试
- `max-attempts: 3`
  - 临时性故障最多再尝试几次

### 5.2 监听器本身只负责“接收 + 解析 + 转交”

下面是 `SeizeCouponListener` 的核心代码。它不直接写数据库，而是把消息解析后交给业务处理器。

```java
// SeizeCouponListener.java
@Component
@Slf4j
public class SeizeCouponListener {

    @Resource
    private SeizeCouponSyncProcessHandler seizeCouponSyncProcessHandler;

    @RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
    public void onMessage(String msgStr) {
        // 1. 收到原始 MQ 消息
        log.info("receive seize coupon message: {}", msgStr);

        // 2. 解析并校验消息格式
        SeizeCouponMqMessage message = parseMessage(msgStr);

        // 3. 组装成项目内部统一的同步消息对象
        SyncMessage<Object> syncMessage = SyncMessage.builder()
                .key(String.valueOf(message.getUserId()))
                .value(message.getActivityId() + ":" + message.getSeizeSeq())
                .data(message)
                .build();

        // 4. 只要这里抛异常，监听容器就会把本次消费判定为失败
        //    然后进入 Spring Retry / NACK 后续链路
        seizeCouponSyncProcessHandler.singleProcess(syncMessage);

        // 5. 走到这里说明业务成功，容器将自动 ACK
        log.info("seize coupon message processed: userId={}, activityId={}, seizeSeq={}",
                message.getUserId(), message.getActivityId(), message.getSeizeSeq());
    }
}
```

这个监听器的设计非常重要：

- 它不做复杂业务，只做“消息入口”的职责。
- 是否 `ACK`，取决于 `singleProcess()` 有没有成功执行完。
- 所以“消费可靠性”的关键不在监听器表面，而在它调用的业务处理逻辑。

### 5.3 ACK / NACK / Retry 流程图

**ACK/NACK/Retry 处理流程文本化表示：**

```
┌──────────────────────────────────────────────────────────────────────────┐
│              【监听器 ACK/NACK 和重试处理机制】                           │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                            │
│  @RabbitListener 入口点                                                   │
│     └─→ 根据配置 acknowledge-mode: auto，容器自动管理确认                 │
│                                                                            │
│  onMessage(String msgStr)                                                 │
│     └─→ 接收消息字符串，作为后续处理的第一道关卡                          │
│                                                                            │
│  parseMessage() 校验阶段                                                   │
│     │                                                                      │
│     ├─→ ❌ 校验失败的情况（脏消息）：                                      │
│     │   │   • 消息为空或 null                                             │
│     │   │   • JSON 格式错误                                               │
│     │   │   • 必需字段缺失（userId/activityId/seizeSeq）                │
│     │   │   • 字段值非法（小于等于0）                                    │
│     │   │                                                                  │
│     │   └─→ 抛出 AmqpRejectAndDontRequeueException                       │
│     │       ├─→ Broker 接收到此异常                                       │
│     │       ├─→ 理解为：这条消息不值得保留在队列中                        │
│     │       ├─→ 触发死信交换机规则                                        │
│     │       └─→ 消息进入 coupon.seize.dlq（死信队列）                   │
│     │           【隔离区】脏消息保存供后续人工排查                        │
│     │                                                                      │
│     └─→ ✅ 校验成功的情况：                                                │
│         └─→ 继续传递给 singleProcess 进行业务处理                        │
│                                                                            │
│  singleProcess() 业务处理                                                 │
│     │                                                                      │
│     ├─→ ✅ 成功执行：                                                      │
│     │   ├─→ 幂等性检查通过（或 count + 1 == seizeSeq） │
│     │   ├─→ 数据库操作成功                                                │
│     │   ├─→ 事务成功提交                                                  │
│     │   ├─→ 方法正常返回（无异常抛出）                                    │
│     │   └─→ 监听容器自动 ✅ ACK                                            │
│     │       消息从队列中删除，消费流程结束                                │
│     │                                                                      │
│     └─→ ❌ 执行异常的情况：                                                │
│         ├─→ 活动不存在（脏消息，被忽略）                                 │
│         ├─→ 序号缺口（count + 1 < seizeSeq）                             │
│         ├─→ 数据库异常                                                    │
│         ├─→ 其他业务异常                                                  │
│         │                                                                  │
│         └─→ 抛出异常给监听容器                                            │
│             ├─→ 监听容器捕获异常                                          │
│             ├─→ 记录失败日志                                              │
│             └─→ 进入 Spring Retry 重试机制                               │
│                                                                            │
│  Spring Retry 自动重试阶段                                                │
│     │                                                                      │
│     ├─→ 🔄 第 1 次重试（首次消费失败）                                    │
│     │   └─→ 等待 1000ms（initial-interval）后重新调用 onMessage          │
│     │                                                                      │
│     ├─→ 🔄 第 2 次重试（第1次重试失败）                                   │
│     │   └─→ 等待 2000ms（1000 * multiplier 2）后重新调用                │
│     │                                                                      │
│     ├─→ 🔄 第 3 次重试（第2次重试失败）                                   │
│     │   └─→ 等待 4000ms（2000 * multiplier 2）后重新调用                │
│     │                                                                      │
│     └─→ ⚙️  重试逻辑（stateless: true）                                    │
│         └─→ 每次重试都是独立调用，无状态保持                              │
│            （不依赖前一次的上下文）                                      │
│                                                                            │
│  重试结果分岔点                                                           │
│     │                                                                      │
│     ├─→ ✅ 重试成功（任何一次重试中消费成功）：                            │
│     │   └─→ 监听容器自动 ✅ ACK                                            │
│     │       消息从队列中删除，消费流程结束                                │
│     │                                                                      │
│     └─→ ❌ 重试全部耗尽（3 次都失败）：                                    │
│         ├─→ Spring Retry 宣布"投降"                                      │
│         ├─→ 触发 ErrorMessageRecoverer.recover()                          │
│         └─→ 进入错误队列转移处理（见下一个流程图）                       │
│                                                                            │
└──────────────────────────────────────────────────────────────────────────┘
```

**两类失败的区别对比：**

| 失败类型 | 来源 | 特征 | 处理方式 | 最终去向 |
| --- | --- | --- | --- | --- |
| **脏消息** | `parseMessage()` | 格式/数据本身错误 | 拒绝不重回队列 | DLQ（死信队列） |
| **业务临时失败** | `singleProcess()` | 序号缺口、数据库故障等 | 自动重试3次 | 成功则ACK，失败进error.queue |

**配置决定的行为：**

- `acknowledge-mode: auto` → 成功自动ACK，异常自动NACK
- `retry.enabled: true` → 启用失败重试
- `max-attempts: 3` → 最多尝试3次（首次+2次重试）
- `initial-interval: 1000` → 首次重试等待1秒
- `multiplier: 2` → 指数退避，每次翻倍

这张图体现了两类失败的区别：

- `parseMessage()` 发现的是“脏消息 / 非法消息”，通常不值得重复消费，应该尽快隔离。
- `singleProcess()` 里抛出的通常是“业务暂时失败”，更适合先重试。

---

## 6. 第 3 层：非法消息直接拒绝，避免污染正常消费链路

如果一条消息连最基本的格式都不对，就没有必要在正常链路中反复重试。当前项目在监听器里专门做了这层隔离。

### 6.1 `parseMessage()` 的设计意图

下面这段代码来自 `SeizeCouponListener`，它兼容两种消息格式：

- 新格式：JSON
- 旧格式：`userId:activityId:seizeSeq`

```java
// SeizeCouponListener.java
private SeizeCouponMqMessage parseMessage(String msgStr) {
    if (msgStr == null || msgStr.trim().isEmpty()) {
        // 空消息直接判定为非法，不要再重试
        throw new AmqpRejectAndDontRequeueException("empty seize coupon message");
    }

    String payload = msgStr.trim();
    if (payload.startsWith("{")) {
        try {
            // JSON 消息：反序列化后再做字段校验
            SeizeCouponMqMessage message = JsonUtils.toBean(payload, SeizeCouponMqMessage.class);
            return validateMessage(message, payload);
        } catch (Exception e) {
            // JSON 都解析不了，说明这不是临时故障，而是脏数据
            throw new AmqpRejectAndDontRequeueException("invalid seize coupon json payload");
        }
    }

    // 兼容旧版 userId:activityId:seizeSeq 格式
    return validateMessage(parseLegacyMessage(payload), payload);
}

private SeizeCouponMqMessage validateMessage(SeizeCouponMqMessage message, String payload) {
    if (message == null || message.getUserId() == null || message.getActivityId() == null || message.getSeizeSeq() == null) {
        throw new AmqpRejectAndDontRequeueException("payload missing required fields");
    }
    if (message.getUserId() <= 0 || message.getActivityId() <= 0 || message.getSeizeSeq() <= 0) {
        throw new AmqpRejectAndDontRequeueException("payload contains illegal numeric value");
    }
    return message;
}
```

这里抛 `AmqpRejectAndDontRequeueException` 的含义很明确：

- 这条消息不是“暂时处理不了”
- 而是“本身就不合法”
- 因此不要再把它塞回原队列反复折腾

### 6.2 这类消息为什么会进 DLQ

下面这段代码来自 `RabbitMQConfig`，它给业务队列配置了死信交换机和死信路由。

```java
// RabbitMQConfig.java
public static final String MARKET_EXCHANGE = "market.exchange";
public static final String COUPON_SEIZE_QUEUE = "coupon.seize.queue";
public static final String COUPON_SEIZE_KEY = "coupon.seize.key";

public static final String DLX_EXCHANGE = "market.dlx.exchange";
public static final String DLQ_QUEUE = "coupon.seize.dlq";
public static final String DLQ_ROUTING_KEY = "dlq";

@Bean(COUPON_SEIZE_QUEUE)
public Queue couponSeizeQueue() {
    return QueueBuilder.durable(COUPON_SEIZE_QUEUE)
            // 给正常业务队列绑定死信交换机
            .deadLetterExchange(DLX_EXCHANGE)
            .deadLetterRoutingKey(DLQ_ROUTING_KEY)
            .build();
}

@Bean(DLX_EXCHANGE)
public Exchange dlxExchange() {
    return ExchangeBuilder.directExchange(DLX_EXCHANGE).durable(true).build();
}

@Bean(DLQ_QUEUE)
public Queue dlqQueue() {
    return QueueBuilder.durable(DLQ_QUEUE).build();
}
```

结合上一段 `AmqpRejectAndDontRequeueException`，这条链路就能看明白：

1. 监听器发现消息非法。
2. 主动抛出“拒绝且不重新入队”的异常。
3. Broker 将消息按死信规则投递到 `market.dlx.exchange`。
4. 最终进入 `coupon.seize.dlq`。

这样做的价值有两个：

- 不让脏消息堵塞正常业务队列。
- 失败消息仍然被保留下来，便于后续人工排查。

---

## 7. 第 4 层：业务幂等与顺序控制，防止重复发券

这一层是消费可靠性的核心。因为即使 RabbitMQ 做了重试，也只能保证“消息尽量再来一次”，却不能自动保证“业务不会重复执行”。

当前项目是用 `seizeSeq` 来做幂等与顺序控制的。

### 7.1 消费处理核心代码

下面这段代码来自 `SeizeCouponSyncProcessHandler.singleProcess()`。它是真正决定“要不要发券、能不能发券、发券后是否提交事务”的地方。

```java
// SeizeCouponSyncProcessHandler.java
@Override
@Transactional(rollbackFor = Exception.class)
public void singleProcess(SyncMessage<Object> singleData) {
    SeizeCouponMqMessage message = extractMessage(singleData);
    long userId = message.getUserId();
    long activityId = message.getActivityId();
    long seizeSeq = message.getSeizeSeq();

    // 1. 活动不存在时，认为是脏消息，直接忽略
    Activity activity = activityService.getById(activityId);
    if (activity == null) {
        log.warn("activity not found, ignore dirty message");
        return;
    }

    // 2. 查询这个用户在这个活动下已经成功领到了多少张券
    long count = couponService.lambdaQuery()
            .eq(Coupon::getActivityId, activityId)
            .eq(Coupon::getUserId, userId)
            .count();

    // 3. count >= seizeSeq：说明这条消息已经处理过，或者是重复投递
    if (count >= seizeSeq) {
        log.info("duplicate seize coupon message ignored");
        return;
    }

    // 4. count + 1 < seizeSeq：说明前面的消息还没补齐，当前消息不能越序执行
    if (count + 1 < seizeSeq) {
        throw new CommonException("seize coupon sequence gap detected");
    }

    // 5. 只有 count + 1 == seizeSeq，才允许执行当前这次发券
    Coupon coupon = new Coupon();
    coupon.setId(IdUtils.getSnowflakeNextId());
    coupon.setActivityId(activityId);
    coupon.setUserId(userId);
    coupon.setName(activity.getName());
    coupon.setType(activity.getType());
    coupon.setDiscountAmount(activity.getDiscountAmount());
    coupon.setDiscountRate(activity.getDiscountRate());
    coupon.setAmountCondition(activity.getAmountCondition());
    coupon.setValidityTime(DateUtils.now().plusDays(activity.getValidityDays()));
    coupon.setStatus(CouponStatusEnum.NO_USE.getStatus());
    coupon.setCreateTime(DateUtils.now());
    coupon.setUpdateTime(DateUtils.now());

    boolean saved = couponService.save(coupon);
    if (!saved) {
        throw new CommonException("save coupon failed");
    }

    // 6. 优惠券记录成功后，再扣减数据库库存
    activityService.deductStock(activityId);
}
```

### 7.2 三种判断分支要怎么理解

这一段逻辑建议你牢牢记住，它基本就是当前项目“消费幂等”的标准答案。

#### 分支 1：`count >= seizeSeq`

表示：

- 这条消息已经处理过了，或者
- 这是一条重复消息

举例：

- 当前用户已经成功领了 2 张券
- 现在 MQ 又投递来一条 `seizeSeq = 2` 的消息
- 那就说明“第 2 张券”已经落过库了

处理结果：

- 直接 `return`
- 不再重复插入优惠券记录
- 对监听容器来说，这是一次“成功消费”，最终会自动 `ACK`

#### 分支 2：`count + 1 == seizeSeq`

表示：

- 当前消息就是下一条应该执行的合法消息

举例：

- 当前数据库里已有 1 张券
- 当前消息是 `seizeSeq = 2`
- 那它正好就是“第 2 次抢券成功”的消息

处理结果：

- 正常创建优惠券记录
- 正常扣减数据库库存
- 事务提交成功后，容器自动 `ACK`

#### 分支 3：`count + 1 < seizeSeq`

表示：

- 当前消息序号跳跃了
- 前序消息还没有成功补齐
- 这条消息不能越过前序消息直接落库

举例：

- 数据库里只有 1 张券
- 却来了 `seizeSeq = 3`
- 说明“第 2 张券对应的消息”还没成功处理

处理结果：

- 抛出异常
- 触发监听容器的失败处理
- 进入 `Spring Retry`

这就是为什么说 `seizeSeq` 不只是“防重”，它还承担了“局部顺序约束”的作用。

### 7.3 为什么这个方案适合“一人多券”

很多场景的幂等是靠“唯一业务 ID”去重，但这个项目是一人可以领多张券，所以不能只用 `userId + activityId` 作为唯一标识。

`seizeSeq` 的优势在于：

- 同一个用户、同一个活动，可以有第 1 张、第 2 张、第 3 张
- 同时还能识别重复消息
- 还能识别消息跳号

所以它比单纯的“查是否存在一条记录”更适合这个抢券场景。

---

## 8. 第 5 层：重试耗尽后的 Error Queue 兜底

如果一条消息在业务层反复失败，比如数据库短时故障一直没恢复，或者顺序缺口始终没有补齐，那么只靠 `Spring Retry` 就不够了。此时就要靠 `ErrorMessageRecoverer` 接管。

### 8.1 恢复器代码在做什么

下面这段代码来自 `ErrorMessageRecoverer`。

```java
// ErrorMessageRecoverer.java
public class ErrorMessageRecoverer implements MessageRecoverer {

    private RabbitClient rabbitClient;
    private RabbitmqProperties rabbitmqProperties;

    @Override
    public void recover(Message message, Throwable cause) {
        // 1. 只有在白名单中的 routingKey，才会被转入错误队列
        if (rabbitmqProperties.getError().getWhiteList()
                .contains(message.getMessageProperties().getReceivedRoutingKey())) {

            // 2. 封装原始交换机、原始 routingKey、原始消息内容
            ErrorRabbitMqMessage errorRabbitMqMessage = new ErrorRabbitMqMessage();
            errorRabbitMqMessage.setOriginRoutingKey(message.getMessageProperties().getReceivedRoutingKey());
            errorRabbitMqMessage.setOriginExchange(message.getMessageProperties().getReceivedExchange());
            errorRabbitMqMessage.setMessage(new String(message.getBody()));

            // 3. 发送到 error.exchange / error.queue
            rabbitClient.sendMsg(
                    rabbitmqProperties.getError().getExchange(),
                    rabbitmqProperties.getError().getRoutingKey(),
                    errorRabbitMqMessage
            );
        }
    }
}
```

它的职责可以概括为一句话：

> 当正常消费链路重试耗尽后，不直接丢消息，而是把“原始消息 + 原始路由信息”打包后转移到错误队列。

这里保留 `originExchange` 和 `originRoutingKey` 非常关键，因为后续补偿任务要靠这两个字段把消息重新送回原来的消费链路。

### 8.2 错误队列和 DLQ 的区别

这两个很容易混淆，但它们不是一回事。

| 队列 | 用途 | 典型来源 |
| --- | --- | --- |
| `error.queue` | 承接“业务上可补偿”的失败消息 | 重试耗尽后的消息 |
| `coupon.seize.dlq` | 隔离“脏消息 / 非法消息 / 明确拒绝重回队列的消息” | `AmqpRejectAndDontRequeueException` |

更直白一点说：

- `error.queue` 更像“后续还有希望修复后重放”的暂存区。
- `DLQ` 更像“这条消息已经不适合在正常链路继续滚动”的隔离区。

### 8.3 生效前提说明

这一点非常重要，必须单独说清楚。

当前仓库里可以明确看到：

- `ErrorMessageRecoverer` Bean 已经定义
- `RabbitmqProperties` 里定义了 `rabbit-mq.recoverer.error.whiteList`
- 默认错误交换机 / 队列分别是：
  - `error.exchange`
  - `error.queue`
  - `error.rounting-key`

但仓库里**没有看到显式的白名单配置样例**。这意味着：

- 如果外部配置中心没有把 `coupon.seize.key` 放进白名单
- 那么 `ErrorMessageRecoverer` 即使被调用，也不会把这条消息送进 `error.queue`

所以要让“消费失败 -> error.queue -> 定时补偿重发”这条链路对抢券消息完整生效，至少需要确认：

```yaml
rabbit-mq:
  recoverer:
    error:
      whiteList:
        - coupon.seize.key
```

这个配置是否已经在外部环境中存在，需要你再和 Nacos / 部署配置核对一次。

### 8.4 Error Queue 补偿流程图

**Error Queue 补偿流程文本化表示：**

```
┌──────────────────────────────────────────────────────────────────────────┐
│         【重试耗尽后的错误队列补偿和重投机制】                            │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                            │
│  业务异常触发                                                             │
│     └─→ singleProcess() 中抛出异常（如序号缺口、DB故障等）               │
│                                                                            │
│  Spring Retry 重试阶段                                                    │
│     ├─→ 第1次：1秒后重试 ❌ 仍然失败                                      │
│     ├─→ 第2次：2秒后重试 ❌ 仍然失败                                      │
│     ├─→ 第3次：4秒后重试 ❌ 仍然失败                                      │
│     └─→ 🛑 重试完全耗尽，放弃重试                                         │
│         └─→ 消息仍在队列中，监听容器触发 NACK                            │
│                                                                            │
│  ErrorMessageRecoverer.recover(Message message, Throwable cause)         │
│     └─→ Spring Retry 框架自动调用（在重试耗尽时触发）                    │
│         参数说明：                                                        │
│         • message：包含原始消息内容和元数据                              │
│         • cause：失败的原因异常对象                                      │
│                                                                            │
│  📋 白名单检查（关键决策点）                                             │
│     │                                                                      │
│     └─→ 从 rabbitmqProperties.getError().getWhiteList() 读取配置         │
│         对比 message.getMessageProperties().getReceivedRoutingKey()      │
│         （当前消息的原始 routingKey）                                    │
│         │                                                                  │
│         ├─→ ❌ routingKey 不在白名单中：                                  │
│         │   └─→ 直接返回，不做任何处理                                  │
│         │       📍 消息丢失或保留在原队列                                │
│         │       ⚠️  风险：如果白名单配置不完整，会导致消息丢失             │
│         │                                                                  │
│         └─→ ✅ routingKey 在白名单中：                                    │
│             └─→ 继续后续处理（转移到错误队列）                          │
│                                                                            │
│  📦 构建错误消息体（ErrorRabbitMqMessage）                               │
│     │                                                                      │
│     ├─→ setOriginExchange(...)                                            │
│     │   └─→ 保存消息的原始交换机                                         │
│     │       示例："market.exchange"                                      │
│     │                                                                      │
│     ├─→ setOriginRoutingKey(...)                                          │
│     │   └─→ 保存消息的原始路由键                                         │
│     │       示例："coupon.seize.key"                                     │
│     │                                                                      │
│     └─→ setMessage(new String(message.getBody()))                         │
│         └─→ 保存消息的原始内容                                           │
│             示例："{userId:123, activityId:456, seizeSeq:1}"             │
│                                                                            │
│  🚀 转移到错误队列                                                        │
│     │                                                                      │
│     └─→ rabbitClient.sendMsg(                                             │
│         rabbitmqProperties.getError().getExchange(),  // error.exchange  │
│         rabbitmqProperties.getError().getRoutingKey(),// error routing    │
│         errorRabbitMqMessage                                              │
│     )                                                                      │
│         │                                                                  │
│         ├─→ 消息发送至 error.exchange                                    │
│         ├─→ 通过 error routing key 路由                                  │
│         └─→ 消息进入 error.queue（错误队列）                            │
│             📍 状态：消息现在被暂存，等待补偿任务处理                    │
│                                                                            │
│  ⏰ XXL-JOB 定时补偿任务（rabbitmqErrorMsgPullAndResend）                 │
│     │                                                                      │
│     ├─→ 触发条件：根据 XXL-JOB 配置的调度周期（如每5分钟）              │
│     │                                                                      │
│     ├─→ 任务逻辑：                                                       │
│     │   for (int count = 0; count < 100; count++) {  // 每次最多处理100条│
│     │       // 1. 从 error.queue 中拉取一条消息                         │
│     │       // 2. 手动确认机制（basicGet(..., false)）                 │
│     │       // 3. 解析 ErrorRabbitMqMessage                            │
│     │       // 4. 提取原始信息并重新发送                               │
│     │   }                                                               │
│     │                                                                      │
│     └─→ 可靠性设计：                                                     │
│         ├─→ 先 basicGet(..., false) → 不自动确认                        │
│         ├─→ 手动确认只在"重发成功"后执行 basicAck()                    │
│         └─→ 如果中途异常，消息仍在 error.queue 中，等待下一轮补偿      │
│                                                                            │
│  🔄 重新投递回原业务队列                                                  │
│     │                                                                      │
│     └─→ 按原始 exchange 和 routingKey 重新发送：                        │
│         rabbitClient.sendMsg(                                             │
│             originExchange,      // "market.exchange"                    │
│             originRoutingKey,    // "coupon.seize.key"                  │
│             errorRabbitMqMessage.getMessage()  // 原始消息内容           │
│         )                                                                 │
│         │                                                                  │
│         └─→ 消息重新进入 coupon.seize.queue                             │
│             ├─→ @RabbitListener 再次接收                                │
│             ├─→ 重复完整的消费流程（见上一个流程图）                    │
│             └─→ 这一次可能：                                            │
│                 ✅ 成功消费并 ACK（如故障已恢复）                       │
│                 ❌ 再次失败，重复错误队列→补偿流程                      │
│                                                                            │
└──────────────────────────────────────────────────────────────────────────┘
```

**Error Queue 与 DLQ 的对比：**

| 维度 | Error.queue | Coupon.seize.dlq |
| --- | --- | --- |
| **来源** | 业务重试耗尽后 | 脏消息/格式错误 |
| **消息状态** | 业务上有潜力恢复 | 数据本身无法使用 |
| **处理方式** | 定时任务重投 | 人工排查分析 |
| **重发策略** | 按原始路由重发 | 通常无需重发 |
| **存放时间** | 临时（补偿成功即删除） | 持久保存 |

**白名单配置的重要性：**

```yaml
# 示例配置（需要在 Nacos 中设置）
rabbit-mq:
  recoverer:
    error:
      exchange: error.exchange
      routingKey: error.routing.key
      whiteList:
        - coupon.seize.key      # 抢券消息启用错误队列
        - coupon.snap.key       # 其他需要补偿的消息
        # - some.other.key
```

⚠️  **如果 routingKey 不在白名单中，ErrorMessageRecoverer 虽然被调用但不会处理，导致消息丢失！**

---

## 9. 第 6 层：错误队列与失败消息的补偿重投

当前项目不是“失败了就人工处理”，而是已经内置了两个定时补偿任务。

### 9.1 消费失败补偿：`rabbitmqErrorMsgPullAndResend`

下面这段代码来自 `XxlJobHandler`。

```java
// XxlJobHandler.java
@XxlJob("rabbitmqErrorMsgPullAndResend")
public void rabbitmqErrorMsgPullAndResend() {
    // 1. 每次任务最多拉 100 条错误消息
    for (int count = 0; count < 100; count++) {
        try {
            // 2. 从 error.queue 拉取一条消息并处理
            //    如果队列已经空了，就直接结束
            if (!rabbitMqResender.getOneMessageAndProcess()) {
                break;
            }
        } catch (Exception e) {
            log.error("rabbitmq error message resend failed", e);
        }
    }
}
```

这个任务的作用是：

- 从 `error.queue` 里取出失败消息
- 按原始交换机、原始路由重新发送
- 让消息重新回到正常消费流程

### 9.2 错误消息是如何被重新送回原链路的

下面这段代码来自 `RabbitMqResender`。

```java
// RabbitMqResender.java
public boolean getOneMessageAndProcess() {
    try {
        // 1. 从 error.queue 拉取一条消息，先不自动确认
        GetResponse response = channel.basicGet(rabbitmqProperties.getError().getQueue(), false);
        if (response == null) {
            return false;
        }

        // 2. 反序列化出原始 exchange / routingKey / message
        ErrorRabbitMqMessage errorRabbitMqMessage =
                JsonUtils.toBean(new String(response.getBody()), ErrorRabbitMqMessage.class);

        // 3. 重新发送到原始交换机和原始路由
        Message message = MessageBuilder.withBody(
                errorRabbitMqMessage.getMessage().getBytes(Charset.defaultCharset())
        ).build();
        rabbitTemplate.send(
                errorRabbitMqMessage.getOriginExchange(),
                errorRabbitMqMessage.getOriginRoutingKey(),
                message
        );

        // 4. 只有重发成功，才 ACK 掉 error.queue 中的这条消息
        channel.basicAck(response.getEnvelope().getDeliveryTag(), false);
        return true;
    } catch (IOException e) {
        return false;
    }
}
```

这里的可靠性细节很重要：

- `basicGet(..., false)` 表示先手动控制确认。
- 只有“已经成功重发回原链路”之后，才会 `basicAck()`。
- 如果中途异常，错误队列里的消息不会轻易被误删。

这就保证了“错误队列不是黑洞，而是可恢复中转站”。

### 9.3 生产失败补偿：`producerFailMsgResendJob`

除了消费失败补偿，项目还做了生产失败补偿。代码同样在 `XxlJobHandler` 里。

```java
// XxlJobHandler.java
@XxlJob("producerFailMsgResendJob")
public void producerFailMsgResendJob() {
    int batchSize = 100;
    int maxLoop = 20;

    for (int i = 0; i < maxLoop; i++) {
        // 1. 从 fail_msg 表中分批取消息
        List<FailMsg> failMsgs = failMsgDao.fetch(batchSize);
        if (failMsgs == null || failMsgs.isEmpty()) {
            break;
        }

        for (FailMsg failMsg : failMsgs) {
            try {
                // 2.1 如果是延迟消息，先算剩余延迟时间
                Integer delay = null;
                if (failMsg.getDelayMsgExecuteTime() != null) {
                    int remaining = failMsg.getDelayMsgExecuteTime() - DateUtils.getCurrentTime();
                    delay = Math.max(remaining, -1);
                }

                // 2. 按原 exchange / routingKey 重新投递
                rabbitClient.sendMsg(
                        failMsg.getExchange(),
                        failMsg.getRoutingKey(),
                        failMsg.getMsg(),
                        delay,
                        failMsg.getId(),
                        true
                );
            } catch (Exception e) {
                log.error("producer fail message resend failed", e);
            }
        }
    }
}
```

所以整个项目其实有两种补偿：

- `producerFailMsgResendJob`
  - 补偿“消息没成功发进 MQ”
- `rabbitmqErrorMsgPullAndResend`
  - 补偿“消息发进 MQ 了，但消费端一直失败”

---

## 10. 第 7 层：数据库事务如何参与可靠消费

当前消费业务处理器上有这一行：

```java
@Transactional(rollbackFor = Exception.class)
public void singleProcess(SyncMessage<Object> singleData) {
    ...
}
```

这意味着：

- 插入优惠券记录失败，会回滚事务
- 扣减库存失败，也会回滚事务
- 一旦事务回滚，监听方法就会继续抛异常
- 监听容器就会把本次消费视为失败，继续进入重试 / 恢复链路

这点非常关键，因为如果没有事务：

- 可能出现“券已插入，但库存没扣减”
- 也可能出现“部分业务执行了，但消息仍然被重试”

现在这套设计把“业务成功”和“消息 ACK”尽量对齐了：

- 事务成功提交 -> 方法正常返回 -> 容器自动 ACK
- 事务失败回滚 -> 方法抛异常 -> 容器不 ACK，转失败链路

这就是消费可靠性的一个核心原则：

> 业务真正成功之后再确认消息，而不是先确认消息再赌业务成功。

---

## 11. 场景化说明：几种典型失败分别怎么兜底

### 11.1 场景 A：数据库短时抖动

过程：

1. 消费消息时数据库操作报错。
2. `singleProcess()` 抛异常。
3. 监听容器判定失败。
4. `Spring Retry` 自动重试。
5. 如果后续恢复成功，则正常 `ACK`。

结论：

- 这是“临时故障自动恢复”的典型场景。

### 11.2 场景 B：重复投递

过程：

1. MQ 因为重试、补偿或网络原因，重复投递同一业务消息。
2. 消费端查询到 `count >= seizeSeq`。
3. 直接忽略并返回。

结论：

- 幂等逻辑保证了不会重复发券。

### 11.3 场景 C：消息跳号

过程：

1. 当前已落库数量为 1。
2. 却收到了 `seizeSeq = 3`。
3. 命中 `count + 1 < seizeSeq`。
4. 抛异常进入重试。

结论：

- 当前消息不会越过前序消息直接落库。
- 这是对“局部顺序性”的保护。

### 11.4 场景 D：消息格式非法

过程：

1. 监听器解析 JSON 失败，或字段缺失，或数值非法。
2. 直接抛 `AmqpRejectAndDontRequeueException`。
3. 消息不再回原队列。
4. 进入 `coupon.seize.dlq`。

结论：

- 脏消息被隔离，不会污染正常消费主链路。

### 11.5 场景 E：重试 3 次仍失败

过程：

1. 消息多次消费仍失败。
2. `Spring Retry` 耗尽。
3. `ErrorMessageRecoverer` 接管。
4. 进入 `error.queue`。
5. 后续由定时任务重新拉取并重投。

结论：

- 这保证了“不是立即成功，也不是立即丢弃”。

---

## 12. 一句话总结这套可靠性方案

如果要把整套机制压缩成一句话，可以这样说：

> 抢券消息先由生产端可靠发送进入 MQ；消费时由监听容器自动 ACK/NACK，业务异常先走 Spring Retry；重复消息用 `seizeSeq` 幂等拦住，跳号消息通过异常等待补齐；非法消息直接拒绝进入 DLQ；重试耗尽的消息再由 `ErrorMessageRecoverer` 转入错误队列，最后通过补偿任务重发，配合事务与对账机制实现最终一致性。

---

## 13. 最后给项目落地时的 5 个检查项

如果你要把这份说明拿去答辩、面试或写设计文档，建议最后补上这 5 个检查项，显得会更严谨。

1. 确认 `shared-rabbitmq.yaml` 确实被当前服务加载，并且消费重试参数与线上一致。
2. 确认 `coupon.seize.queue` 的死信交换机配置在线上环境已正确声明。
3. 确认 `rabbit-mq.recoverer.error.whiteList` 是否包含 `coupon.seize.key`。
4. 确认 `rabbitmqErrorMsgPullAndResend` 与 `producerFailMsgResendJob` 已在调度中心正常启用。
5. 确认监控中能看到 `error.queue`、`coupon.seize.dlq`、`fail_msg` 的堆积情况。

---

## 14. 可以直接复用的答题模板

如果你后面要口述这个问题，可以直接按下面这段来讲：

> 我们项目里 MQ 消费可靠性不是靠单一机制保证的，而是多层保障。首先消费者使用 Spring RabbitMQ 的自动确认模式，业务成功自动 ACK，业务抛异常自动进入失败链路；其次开启了 Spring Retry，临时性故障会自动重试 3 次。为了避免重复消费导致重复发券，消费端用 `seizeSeq` 做幂等和顺序控制，`count >= seizeSeq` 直接忽略，`count + 1 < seizeSeq` 抛异常等待前序消息补齐。对于非法消息，会抛 `AmqpRejectAndDontRequeueException`，让消息进入死信队列，避免脏消息阻塞主链路。对于重试耗尽仍失败的消息，框架层通过 `ErrorMessageRecoverer` 转入错误队列，后续再由 `rabbitmqErrorMsgPullAndResend` 定时任务重新投递回原始交换机。再加上生产端失败补偿和事务控制，整体上就能做到消息不轻易丢失，并最终恢复一致性。 
