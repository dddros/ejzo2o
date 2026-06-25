# 抢券秒杀完整改造方案 Codex

## 1. 方案目标

把当前抢券秒杀链路改造成一条 **高并发可用、生产可靠、消费可重试、业务可幂等、失败可补偿、结果可对账** 的完整链路。

本方案基于你当前项目已有实现，尽量复用现有能力：

- Redis Lua 抢券原子扣减
- `RabbitClient.sendMsg(...)` 生产端可靠发送
- Spring RabbitMQ 消费重试
- `ErrorMessageRecoverer` 消费失败转移
- `fail_msg` 表生产端补偿
- `RabbitMqResender` / XXL-JOB 重发能力

---

## 2. 当前链路现状

当前抢券流程大致是：

1. 前端请求进入 `CouponServiceImpl.seizeCoupon(...)`
2. 读活动缓存校验时间窗口
3. 执行 Lua 脚本：
   - 校验用户领券次数
   - 校验 Redis 库存
   - Redis 内完成扣减
   - 返回 `seizeSeq`
4. 若 Lua 成功，直接使用 `rabbitTemplate.convertAndSend(...)` 发送字符串消息
5. `SeizeCouponListener` 收到消息后解析字符串
6. `SeizeCouponSyncProcessHandler.singleProcess(...)`：
   - 查询用户该活动已有券数
   - 用 `count >= seizeSeq` 做幂等
   - 插入优惠券记录
   - 扣减数据库库存

当前核心代码位置：

- 发送入口：
  [CouponServiceImpl.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java:90)
- 消费入口：
  [SeizeCouponListener.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java:20)
- 业务处理：
  [SeizeCouponSyncProcessHandler.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java:42)
- 队列配置：
  [RabbitMQConfig.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RabbitMQConfig.java:16)

---

## 3. 当前方案的主要问题

### 3.1 生产端可靠性不完整

秒杀消息当前直接使用：

```java
rabbitTemplate.convertAndSend(...)
```

问题：

- 没有走 `RabbitClient.sendMsg(...)`
- 没有 `@Retryable`
- 没有 `@Recover -> fail_msg`
- 没有逐条 `CorrelationData` Confirm 跟踪
- 没有补偿消息成功后的 `fail_msg` 删除闭环

结果：

- 当前秒杀消息只有部分 Return 兜底
- 但没有完整的生产端可靠投递能力

### 3.2 消息协议过于脆弱

当前消息体是：

```text
userId:activityId:seizeSeq
```

问题：

- 纯字符串协议，缺少结构化字段定义
- 扩展困难
- 消费端要手工 `split(":")`
- 稍有格式波动就容易出错

### 3.3 消费幂等虽然有，但还不够强

当前幂等规则是：

```java
count >= seizeSeq -> return
```

这是有价值的，但还存在几个风险：

- 只靠查数量，不够显式
- 缺少异常顺序场景处理
- 缺少消费状态记录
- 缺少后续补偿/对账抓手

### 3.4 失败归宿不够闭环

当前已经有：

- 正常队列失败后进入 DLQ 的配置
- 框架层 `error.queue`
- 生产端 `fail_msg`

但秒杀业务还没有形成统一闭环：

- 哪类失败进 DLQ
- 哪类失败进 Error Queue
- 哪类失败进 `fail_msg`
- 失败后如何补偿
- 补偿后如何校验结果

### 3.5 缺少最终一致性对账

抢券本质上是：

- Redis 先成功
- DB 后落库

只要 Redis 和 DB 之间任何一段链路出问题，就可能出现：

- Redis 已扣减，DB 没发券
- DB 发券成功，但库存状态异常
- error queue / DLQ 有堆积

---

## 4. 目标方案

目标是把抢券秒杀链路改造成下面这条完整流程：

```mermaid
flowchart TD
    A[用户请求抢券] --> B[读取活动缓存]
    B --> C[执行 Lua 脚本]
    C --> D{Lua 是否成功?}
    D -- 否 --> E[直接返回抢券失败]
    D -- 是 --> F[组装 SeizeCouponMqMessage DTO]
    F --> G[调用 RabbitClient.sendMsg]

    G --> H{发送是否同步异常?}
    H -- 是 --> I[@Retryable 重试]
    I --> J{是否耗尽?}
    J -- 是 --> K[@Recover 写 fail_msg]
    J -- 否 --> G

    H -- 否 --> L[Broker Confirm]
    L --> M{Confirm 结果}
    M -- ack=true --> N[Broker 成功接收]
    M -- ack=false --> O[写 fail_msg]
    M -- onFailure --> P[写 fail_msg]

    N --> Q{是否路由成功?}
    Q -- 否 --> R[returnedMessage -> fail_msg]
    Q -- 是 --> S[SeizeCouponListener 消费]

    S --> T{消息是否合法?}
    T -- 否 --> U[RejectAndDontRequeue -> DLQ]
    T -- 是 --> V[幂等校验]

    V --> W{是否重复消息?}
    W -- 是 --> X[直接返回成功]
    W -- 否 --> Y[插入券记录 + 扣减DB库存]

    Y --> Z{是否成功?}
    Z -- 是 --> AA[消费完成]
    Z -- 否 --> AB[抛异常触发消费者重试]

    AB --> AC{重试是否耗尽?}
    AC -- 否 --> S
    AC -- 是 --> AD[ErrorMessageRecoverer -> error.queue]

    K --> AE[producerFailMsgResendJob 补偿发送]
    O --> AE
    P --> AE
    R --> AE

    AD --> AF[rabbitmqErrorMsgPullAndResend 补偿消费]
    AF --> G

    AA --> AG[定时对账 Redis / DB / fail_msg / error queue]
```

---

## 5. 最稳的改造原则

### 原则 1：发送统一走 `RabbitClient.sendMsg(...)`

秒杀生产端消息必须统一进入可靠发送封装。

### 原则 2：消息体改成 DTO/JSON

不要继续用裸字符串协议。

### 原则 3：消费端幂等继续围绕 `seizeSeq`

因为你的业务支持一人多券，`seizeSeq` 是最合适的业务幂等锚点。

### 原则 4：非法消息与临时失败要分开处理

- 非法消息：不重试，直接丢入 DLQ
- 临时失败：允许容器重试

### 原则 5：必须补齐补偿和对账

秒杀系统不能只靠 MQ 重试，还要能补偿和核对最终一致性。

---

## 6. 具体改造 Plan

## 6.1 第一阶段：统一消息协议

### 新增 DTO

建议新增类：

- `jzo2o-market/src/main/java/com/jzo2o/market/model/dto/message/SeizeCouponMqMessage.java`

字段建议：

- `Long userId`
- `Long activityId`
- `Long seizeSeq`
- `Long sendTime`
- `String source`

说明：

- `userId`：抢券用户
- `activityId`：活动 ID
- `seizeSeq`：当前用户该活动的第几次成功抢券
- `sendTime`：消息发送时间，便于排障
- `source`：标识来源，如 `coupon-seize`

### 发送端改造

修改：

- [CouponServiceImpl.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java:124)

当前：

```java
rabbitTemplate.convertAndSend(exchange, routingKey, "userId:activityId:seizeSeq");
```

目标：

```java
SeizeCouponMqMessage msg = new SeizeCouponMqMessage(...);
rabbitClient.sendMsg(RabbitMQConfig.MARKET_EXCHANGE, RabbitMQConfig.COUPON_SEIZE_KEY, msg);
```

### 为什么这样最稳

- 直接复用现成可靠发送能力
- 后续扩字段不会破坏消费者
- 文档、日志、排障都统一

---

## 6.2 第二阶段：消费端改造为 DTO 解析

修改：

- [SeizeCouponListener.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java:20)

当前：

- 收 `String`
- 手工 `split(":")`

目标：

- 收 JSON 字符串或直接收 DTO
- 使用 `JsonUtils.toBean(...)` 反序列化

建议写法：

1. Listener 入参仍先接 `String msgStr`
2. 反序列化为 `SeizeCouponMqMessage`
3. 校验关键字段：
   - `userId != null`
   - `activityId != null`
   - `seizeSeq != null`
   - `seizeSeq > 0`
4. 非法消息直接抛 `AmqpRejectAndDontRequeueException`

### 为什么不建议直接收裸对象

因为当前链路里还有日志、补偿、失败表等多处依赖原始消息体字符串，先保留 String 入参更稳，便于灰度和排障。

---

## 6.3 第三阶段：强化消费幂等规则

修改：

- [SeizeCouponSyncProcessHandler.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java:42)

当前逻辑：

```java
count >= seizeSeq -> return
```

建议升级为更明确的三段式：

### 规则 1：`count >= seizeSeq`

说明是重复消息或已处理完成，直接返回成功。

### 规则 2：`count + 1 == seizeSeq`

说明是当前应该处理的下一条合法消息，正常执行业务。

### 规则 3：`count + 1 < seizeSeq`

说明消息序列出现跳跃，前置消息可能缺失。  
这种情况不要直接发券，建议：

- 记录异常日志
- 抛出可重试异常
- 让容器重试
- 最终进入 error queue

### 为什么这样更稳

因为它能区分三类情况：

- 已处理过
- 正常下一条
- 顺序异常

比现在的“只看 `count >= seizeSeq`”更适合长期维护。

---

## 6.4 第四阶段：优化业务事务顺序

当前处理顺序：

1. 插入优惠券
2. 扣减数据库库存

这套顺序不是不能用，但建议补一层异常语义说明：

- 插券成功但扣减库存失败时，事务必须整体回滚
- 依赖 `@Transactional(rollbackFor = Exception.class)` 保证一致性

进一步建议：

- 保持单事务
- 继续用 `Activity.stock_num > 0` 保护 DB 底线库存

也就是说：

- Redis 是第一道库存闸门
- DB `gt(stock_num, 0)` 是第二道底线保护

当前 [ActivityServiceImpl.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/ActivityServiceImpl.java:119) 已经具备这层保护，建议保留。

---

## 6.5 第五阶段：明确消费失败分类

### 一类：非法消息

例如：

- JSON 格式错误
- 字段缺失
- `seizeSeq <= 0`
- `userId/activityId` 非法

处理方式：

- 直接抛 `AmqpRejectAndDontRequeueException`
- 让消息进入 DLQ
- 不做无意义重试

### 二类：可恢复失败

例如：

- 数据库短时抖动
- 锁冲突
- 下游依赖瞬时失败
- 顺序跳号导致暂不可处理

处理方式：

- 抛普通异常
- 由 Spring Listener Retry 自动重试
- 重试耗尽后进入 `ErrorMessageRecoverer -> error.queue`

---

## 6.6 第六阶段：补齐失败消息闭环

### 生产端失败闭环

继续复用现有能力：

- `@Retryable`
- `@Recover`
- `fail_msg`
- `producerFailMsgResendJob`

目标：

- 发送异常
- Confirm `ack=false`
- Confirm `onFailure`
- Return 路由失败

都统一落 `fail_msg` 表，然后由：

- [XxlJobHandler.java](/d:/黑马云岚到家/jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/handler/XxlJobHandler.java:51)

定时重发。

### 消费端失败闭环

继续复用现有能力：

- Spring Retry
- `ErrorMessageRecoverer`
- `error.queue`
- `rabbitmqErrorMsgPullAndResend`

目标：

- 消费重试 3 次仍失败
- 消息进入 `error.queue`
- 由：
  [XxlJobHandler.java](/d:/黑马云岚到家/jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/handler/XxlJobHandler.java:34)

定时拉取并重新投递

### DLQ 的定位

`coupon.seize.dlq` 主要用于收容：

- 非法消息
- 明确不应继续重试的消息

建议给它增加单独监控和人工排查入口，但**不建议默认自动无限重放 DLQ**。

---

## 6.7 第七阶段：增加对账任务

这是秒杀链路最容易被忽略、但最重要的一步。

建议新增一个“抢券结果对账任务”，定时校验：

### 对账维度 1：Redis 抢券结果 vs 优惠券表

检查：

- Redis 中已成功抢券的用户次数
- 是否与 DB 实际发券数量一致

发现不一致：

- 写对账异常表
- 或直接补投消息

### 对账维度 2：活动库存 Redis vs DB

检查：

- Redis Hash 中库存余量
- DB `activity.stock_num`

用于发现：

- Redis 与 DB 长期漂移

### 对账维度 3：`fail_msg` / `error.queue` / DLQ 堆积

检查：

- 是否存在长时间未处理失败消息
- 是否存在某活动异常集中爆发

---

## 7. 文件级改造清单

## 7.1 新增文件

建议新增：

1. `jzo2o-market/src/main/java/com/jzo2o/market/model/dto/message/SeizeCouponMqMessage.java`
2. `jzo2o-market/src/main/java/com/jzo2o/market/job/SeizeCouponReconcileJob.java`
3. 如果需要，也可新增：
   `jzo2o-market/src/main/java/com/jzo2o/market/service/ISeizeCouponReconcileService.java`

## 7.2 修改文件

### 修改 1

- [CouponServiceImpl.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java:90)

改造内容：

- 注入 `RabbitClient`
- 改为发送 DTO 消息
- 不再直接使用 `rabbitTemplate.convertAndSend(...)`

### 修改 2

- [SeizeCouponListener.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java:20)

改造内容：

- JSON 反序列化
- 字段合法性校验
- 区分不可重试异常与可重试异常

### 修改 3

- [SeizeCouponSyncProcessHandler.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java:42)

改造内容：

- 把当前幂等逻辑升级为三段式
- 完善日志
- 对顺序异常抛出可重试异常

### 修改 4

- [RabbitMQConfig.java](/d:/黑马云岚到家/jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RabbitMQConfig.java:16)

改造内容：

- 保留现有 DLQ
- 可补充注释，明确：
  - 正常队列
  - DLX
  - DLQ
  - 用途边界

---

## 8. 灰度上线建议

不要一次性硬切，建议按下面顺序灰度：

### 第一步

先新增 DTO 与消费者 JSON 兼容能力，但生产端暂不切换。

也就是让消费者支持两种格式：

- 老格式：`userId:activityId:seizeSeq`
- 新格式：JSON DTO

### 第二步

把生产端切到 `rabbitClient.sendMsg(...)`。

### 第三步

观察：

- `fail_msg` 增长情况
- `error.queue` 堆积情况
- `coupon.seize.dlq` 是否出现异常消息
- 实际发券成功率

### 第四步

确认稳定后，再去掉消费者对旧字符串协议的兼容。

---

## 9. 我推荐的最终版本

最终我推荐你的抢券秒杀链路是：

1. 请求进入 `CouponServiceImpl.seizeCoupon(...)`
2. 校验活动缓存
3. Redis Lua 原子扣减并返回 `seizeSeq`
4. 组装 `SeizeCouponMqMessage`
5. 调用 `rabbitClient.sendMsg(...)`
6. 生产端通过：
   - `@Retryable`
   - `@Recover`
   - Confirm
   - Return
   完成可靠投递
7. 消费端监听 JSON DTO
8. 使用 `seizeSeq` 做幂等与顺序判断
9. 在一个事务内完成：
   - 插入券
   - 扣减 DB 库存
10. 失败时进入：
   - Spring Retry
   - error.queue
   - DLQ
11. 再由：
   - `producerFailMsgResendJob`
   - `rabbitmqErrorMsgPullAndResend`
   - 对账任务
   做最终补偿

---

## 10. 一句话总结

最适合你这个项目的改法，不是“只把 `convertAndSend()` 换成 `sendMsg()`”，而是把整个抢券链路统一升级为：

`Redis Lua 原子抢券 + DTO 消息协议 + RabbitClient 可靠发送 + seizeSeq 幂等消费 + Spring Retry + error.queue / DLQ 兜底 + 定时补偿 + 对账任务`

这套方案改动可控、能复用你现有框架能力，而且是最稳的长期方案。
