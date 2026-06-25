# RabbitMQ 消息确认流程 Codex 详解

## 1. 文档目标

本文说明一条消息在当前项目中通过 `RabbitClient.sendMsg(...)` 发送后，如何进入 RabbitMQ 的生产者确认链路，并分别触发：

- `onSuccess(result)` 且 `ack = true`
- `onSuccess(result)` 且 `ack = false`
- `onFailure(ex)`
- `returnedMessage(returnedMessage)`

本文重点解释：

- 完整流程
- 各分支的触发条件
- 项目中的对应代码
- 关键代码的注释版说明
- 容易混淆的边界

---

## 2. 先给结论

一条消息**不会同时触发**下面三种 Confirm 结果：

- `onSuccess + ack = true`
- `onSuccess + ack = false`
- `onFailure`

它们是**同一条 Confirm 链路的三种互斥分支**。

但是，`returnedMessage(...)` 不属于 Confirm 分支，它属于 **Return 链路**。  
因此一条消息可以出现下面这种组合：

- `onSuccess + ack = true`
- 同时又触发 `returnedMessage(...)`

这表示：

- Broker 已成功接收消息
- 但 Exchange 没有把消息路由到任何队列

---

## 3. 发送入口

当前项目的消息发送入口在：

- `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/client/RabbitClient.java`

核心方法：

```java
@Retryable(
    value = MqException.class,
    maxAttempts = 3,
    backoff = @Backoff(value = 3000, multiplier = 1.5),
    recover = "saveFailMag"
)
public void sendMsg(String exchange, String routingKey, Object msg, Integer delay, Long msgId, boolean isFailMsg) {
    String jsonMsg = JsonUtils.toJsonStr(msg);
    msgId = NumberUtils.null2Default(msgId, IdUtil.getSnowflakeNextId());
    delay = NumberUtils.null2Default(delay, -1);

    RabbitMqListenableFutureCallback futureCallback = RabbitMqListenableFutureCallback.builder()
            .exchange(exchange)
            .routingKey(routingKey)
            .msg(jsonMsg)
            .msgId(msgId)
            .delay(delay)
            .isFailMsg(isFailMsg)
            .failMsgDao(failMsgDao)
            .build();

    CorrelationData correlationData = new CorrelationData(msgId.toString());
    correlationData.getFuture().addCallback(futureCallback);

    Message message = MessageBuilder.withBody(StrUtil.bytes(jsonMsg, CharsetUtil.CHARSET_UTF_8))
            .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
            .setMessageId(msgId.toString())
            .build();

    try {
        this.rabbitTemplate.convertAndSend(
                exchange,
                routingKey,
                message,
                new DelayMessagePostProcessor(delay),
                correlationData
        );
    } catch (Exception e) {
        MqException mqException = new MqException();
        mqException.setMsg(ExceptionUtil.getMessage(e));
        mqException.setMqId(msgId);
        throw mqException;
    }
}
```

### 代码块解释

- `JsonUtils.toJsonStr(msg)`：将业务消息序列化为最终发送内容。
- `msgId`：为消息生成唯一标识，用于 Confirm、Return、失败补偿关联。
- `futureCallback`：注册当前消息的异步确认回调。
- `CorrelationData`：把消息发送与后续 Confirm 结果绑定起来。
- `correlationData.getFuture().addCallback(futureCallback)`：关键步骤，后续 Broker 返回确认结果时，会进入 `onSuccess` 或 `onFailure`。
- `convertAndSend(...)`：真正把消息发往 Broker。
- `catch -> throw MqException`：如果发送调用本身同步异常，会触发 `@Retryable` 重试。

---

## 4. 整体流程图

```mermaid
flowchart TD
    A[业务代码调用 RabbitClient.sendMsg] --> B[序列化消息并生成 msgId]
    B --> C[创建 RabbitMqListenableFutureCallback]
    C --> D[创建 CorrelationData 并绑定回调]
    D --> E[rabbitTemplate.convertAndSend]

    E --> F{发送调用是否同步抛异常?}
    F -- 是 --> G[@Retryable 捕获异常并重试]
    G --> H{重试是否耗尽?}
    H -- 是 --> I[@Recover saveFailMag 落库 fail_msg]
    H -- 否 --> E

    F -- 否 --> J[消息发往 Broker]
    J --> K{Confirm 结果}

    K -- 收到成功确认 --> L[onSuccess result]
    L --> M{result.isAck?}
    M -- true --> N[Broker 成功接收消息]
    M -- false --> O[Broker 返回 NACK]
    O --> P[保存到 fail_msg]

    K -- 确认异常中断 --> Q[onFailure ex]
    Q --> R[保存到 fail_msg]

    N --> S{是否路由到队列?}
    S -- 是 --> T[消息进入目标队列]
    S -- 否 --> U[触发 returnedMessage]
    U --> V[保存到 fail_msg]
```

---

## 5. 单条消息的完整过程

### 5.1 发送阶段

业务代码调用：

```java
rabbitClient.sendMsg(exchange, routingKey, msg, delay, msgId, false);
```

此时会发生：

1. 业务对象被序列化为 JSON。
2. 生成唯一 `msgId`。
3. 构造 `RabbitMqListenableFutureCallback`。
4. 将回调绑定到 `CorrelationData`。
5. 调用 `rabbitTemplate.convertAndSend(...)` 将消息发送到 Broker。

到这里，消息已经从生产者发出。  
后续 Broker 的确认结果，会异步回调到 `futureCallback`。

---

## 6. Confirm 三种分支

### 6.1 分支一：`onSuccess(result)` 且 `ack = true`

#### 触发条件

- 消息已经到达 Broker
- Broker 正常处理并成功接收该消息
- Broker 成功返回确认结果

#### 触发流程

1. 消息发出。
2. Broker 成功接管该消息。
3. Broker 返回 Confirm 成功结果。
4. 客户端收到该结果，触发 `onSuccess(result)`。
5. `result.isAck() == true`。
6. 若该消息是补偿重发消息，则删除 `fail_msg` 中的旧记录。

#### 对应代码

```java
@Override
public void onSuccess(CorrelationData.Confirm result) {
    if (failMsgDao == null) {
        return;
    }
    if (!result.isAck()) {
        failMsgDao.save(msgId, exchange, routingKey, msg, delay, DateUtils.getCurrentTime() + 10, "MQ回复nack");
    } else if (isFailMsg && msgId != null) {
        failMsgDao.removeById(msgId);
    }
}
```

#### 注释版代码

```java
@Override
public void onSuccess(CorrelationData.Confirm result) {
    // 项目没开失败表，没有失败消息存储能力时，直接结束
    if (failMsgDao == null) {
        return;
    }

    // 收到了 Confirm 结果，但 ACK=false，说明 Broker 返回负确认
    if (!result.isAck()) {
        failMsgDao.save(
                msgId,
                exchange,
                routingKey,
                msg,
                delay,
                DateUtils.getCurrentTime() + 10,
                "MQ回复nack"
        );
    }
    // ACK=true 且当前消息是 fail_msg 的补偿重发消息
    // 说明补偿发送成功，需要删除旧失败记录
    else if (isFailMsg && msgId != null) {
        failMsgDao.removeById(msgId);
    }
}
```

#### 代码块解释

- `onSuccess(...)` 并不意味着一定成功。
- `onSuccess(...)` 的含义是：**收到了 Broker 的确认结果**。
- 是否真正确认成功，还要继续判断 `result.isAck()`。
- `ack = true` 表示 Broker 已成功接收消息。
- 若该消息原本来自 `fail_msg` 补偿重发，则可删除失败记录。

#### 关键边界

`ack = true` 只表示：

- Broker 成功接收消息

不表示：

- 一定已经成功路由到队列

如果后续 Exchange 没找到匹配队列，仍可能继续触发 `returnedMessage(...)`。

---

### 6.2 分支二：`onSuccess(result)` 且 `ack = false`

#### 触发条件

- 消息已经到达 Broker
- Broker 正常返回了 Confirm 结果
- 但该 Confirm 结果为负确认，即 `ack = false`

#### 触发流程

1. 消息发出。
2. Broker 试图接管该消息。
3. Broker 未成功完成本次接管。
4. Broker 仍返回了一次 Confirm 结果。
5. 客户端触发 `onSuccess(result)`。
6. `result.isAck() == false`。
7. 代码将消息写入 `fail_msg` 表，失败原因标记为 `"MQ回复nack"`。

#### 对应代码

```java
if (!result.isAck()) {
    failMsgDao.save(msgId, exchange, routingKey, msg, delay, DateUtils.getCurrentTime() + 10, "MQ回复nack");
}
```

#### 注释版代码

```java
if (!result.isAck()) {
    // Broker 已返回确认结果，但结果是 NACK
    // 表示消息未被 Broker 成功接收
    failMsgDao.save(
            msgId,
            exchange,
            routingKey,
            msg,
            delay,
            DateUtils.getCurrentTime() + 10,
            "MQ回复nack"
    );
}
```

#### 代码块解释

- 这类情况不是“没收到回包”。
- 而是“收到了 Broker 的失败回包”。
- 因此它进入 `onSuccess(...)`，但 `ack = false`。

#### 常见理解

可以把它理解成：

- Broker 明确告诉生产者：这条消息我没有成功接收

---

### 6.3 分支三：`onFailure(ex)`

#### 触发条件

- 消息已经发出
- 但 Confirm 结果没有正常返回
- 确认链路在等待结果过程中异常中断

#### 典型场景

- 网络异常
- 连接断开
- Channel 异常
- Broker 尚未返回 Confirm，链路已中断

#### 触发流程

1. 消息已经发出。
2. 客户端在等待 Broker 返回 Confirm。
3. 等待过程中出现异常。
4. 没有收到正常 Confirm 结果。
5. 回调进入 `onFailure(ex)`。
6. 将消息直接写入 `fail_msg` 表。

#### 对应代码

```java
@Override
public void onFailure(Throwable ex) {
    if (failMsgDao == null) {
        return;
    }
    failMsgDao.save(msgId, exchange, routingKey, msg, delay, DateUtils.getCurrentTime() + 10, ExceptionUtil.getMessage(ex));
}
```

#### 注释版代码

```java
@Override
public void onFailure(Throwable ex) {
    // 没有失败消息存储组件时，直接结束
    if (failMsgDao == null) {
        return;
    }

    // Confirm 结果未能正常返回，说明确认链路异常中断
    // 这里不是 NACK，而是压根没有拿到正常确认结果
    failMsgDao.save(
            msgId,
            exchange,
            routingKey,
            msg,
            delay,
            DateUtils.getCurrentTime() + 10,
            ExceptionUtil.getMessage(ex)
    );
}
```

#### 代码块解释

- `onFailure(ex)` 表示的是 **Confirm 过程异常**。
- 它和 `ack = false` 的区别在于：
  - `ack = false`：拿到了失败确认
  - `onFailure(ex)`：连确认结果都没正常拿到

---

## 7. Return 分支

### 7.1 `returnedMessage(...)`

#### 触发条件

- Broker 已成功接收消息，通常 Confirm 可能已经是 `ack = true`
- 但 Exchange 根据 `routingKey` 没有找到任何匹配队列
- 且项目开启了：
  - `publisher-returns = true`
  - `mandatory = true`

#### 配置位置

- `DEFAULT_GROUP/shared-rabbitmq.yaml`

```yaml
spring:
  rabbitmq:
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true
```

#### 对应代码

```java
@Override
public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
    RabbitTemplate rabbitTemplate = applicationContext.getBean(RabbitTemplate.class);
    rabbitTemplate.setReturnsCallback(new RabbitTemplate.ReturnsCallback() {
        @Override
        public void returnedMessage(ReturnedMessage returnedMessage) {
            byte[] body = returnedMessage.getMessage().getBody();
            String messageId = returnedMessage.getMessage().getMessageProperties().getMessageId();
            String content = new String(body, Charset.defaultCharset());

            if (failMsgDao != null) {
                failMsgDao.save(
                        NumberUtils.parseLong(messageId),
                        returnedMessage.getExchange(),
                        returnedMessage.getRoutingKey(),
                        content,
                        null,
                        DateUtils.getCurrentTime(),
                        "returnCallback"
                );
            }
        }
    });
}
```

#### 注释版代码

```java
@Override
public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
    // 获取全局 RabbitTemplate
    RabbitTemplate rabbitTemplate = applicationContext.getBean(RabbitTemplate.class);

    // 注册全局 ReturnsCallback
    rabbitTemplate.setReturnsCallback(new RabbitTemplate.ReturnsCallback() {
        @Override
        public void returnedMessage(ReturnedMessage returnedMessage) {
            // 取出被退回的原始消息体
            byte[] body = returnedMessage.getMessage().getBody();

            // 提取原始 messageId
            String messageId = returnedMessage.getMessage().getMessageProperties().getMessageId();

            // 转成字符串内容
            String content = new String(body, Charset.defaultCharset());

            // 路由失败时落库，失败原因标记为 returnCallback
            if (failMsgDao != null) {
                failMsgDao.save(
                        NumberUtils.parseLong(messageId),
                        returnedMessage.getExchange(),
                        returnedMessage.getRoutingKey(),
                        content,
                        null,
                        DateUtils.getCurrentTime(),
                        "returnCallback"
                );
            }
        }
    });
}
```

#### 代码块解释

- `returnedMessage(...)` 不是 Confirm 分支。
- 它表示消息已经到了 Broker，但未能路由到任何队列。
- 它常与 `ack = true` 同时出现。

---

## 8. 四种结果的关系总结

| 类型 | 是否属于 Confirm | 是否与 `onSuccess` 互斥 | 含义 |
| --- | --- | --- | --- |
| `onSuccess + ack=true` | 是 | 与 `onFailure` 互斥 | Broker 成功接收消息 |
| `onSuccess + ack=false` | 是 | 与 `onFailure` 互斥 | Broker 返回负确认 |
| `onFailure(ex)` | 是 | 与 `onSuccess` 互斥 | Confirm 结果未正常返回 |
| `returnedMessage(...)` | 否 | 不与 `ack=true` 互斥 | 消息未路由到任何队列 |

进一步总结：

- `onSuccess` 和 `onFailure` 二选一
- `ack = true` 和 `ack = false` 二选一
- `returnedMessage(...)` 可能和 `ack = true` 同时出现

---

## 9. 容易混淆的几个点

### 9.1 `onSuccess(...)` 不等于一定成功

`onSuccess(...)` 只表示：

- 成功收到了 Confirm 结果

它还需要继续判断：

- `result.isAck() == true`
- 还是 `result.isAck() == false`

### 9.2 `ack = false` 不等于网络异常

- `ack = false`：收到了 Broker 的失败确认
- `onFailure(ex)`：确认链路异常，没有拿到正常 Confirm 结果

### 9.3 `ack = true` 不等于成功进入队列

- `ack = true`：Broker 成功接收消息
- `returnedMessage(...)`：路由失败，消息没有进入任何队列

因此：

- `ack = true` 和 `returnedMessage(...)` 可以同时出现

---

## 10. 一句话总览

在当前项目中，一条消息通过 `RabbitClient.sendMsg(...)` 发送后，会先进入 **Confirm 链路**，在 `onSuccess(ack=true)`、`onSuccess(ack=false)`、`onFailure(ex)` 三种结果中三选一；若 Broker 虽成功接收消息但未能把它路由到任何队列，则还会额外进入 **Return 链路**，触发 `returnedMessage(...)`，并最终统一落入 `fail_msg` 表做后续补偿。
