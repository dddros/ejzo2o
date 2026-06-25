# 重复消费场景说明：秒杀抢券与 Canal 同步 ES

这份文档只分析本项目中两类场景的重复消费问题：

1. 秒杀抢券消息消费
2. Canal 消息同步 ES 消费

重点说明：

- 在什么情况下会出现重复消费
- 对应代码在哪里
- 代码执行时的详细流程是什么
- 项目当前做了哪些应对
- 还剩下什么风险

---

## 1. 先说结论

在本项目中，重复消费并不只是“消费者忘记手动 ACK”才会发生。  
由于项目使用的是自动 ACK 模式，只要**监听方法最终没有被容器成功确认**，或者**同一条业务消息被补偿/重投再次投递**，消费者就可能再次收到同一条消息。

共享 RabbitMQ 配置如下：

```yaml
spring:
  rabbitmq:
    listener:
      simple:
        acknowledge-mode: auto   # 方法成功返回 -> 自动 ACK；方法抛异常 -> 不 ACK
        retry:
          enabled: true          # 开启消费失败重试
          max-attempts: 3        # 最大重试次数
```

代码出处：

- `DEFAULT_GROUP/shared-rabbitmq.yaml`

上面这段配置意味着：

- 消费成功时，由容器自动确认消息
- 消费失败时，消息不会立即被确认
- 失败后会先重试
- 某些场景下还会进入后续补偿链路

因此，**消费者必须具备幂等能力**。

---

## 2. 秒杀抢券：什么时候会重复消费

### 2.1 监听入口代码

秒杀抢券消费者入口在 `SeizeCouponListener`：

```java
@Component
@Slf4j
public class SeizeCouponListener {

    @Resource
    private SeizeCouponSyncProcessHandler seizeCouponSyncProcessHandler;

    @RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
    public void onMessage(String msgStr) {
        log.info("receive seize coupon message: {}", msgStr);
        SeizeCouponMqMessage message = parseMessage(msgStr);

        SyncMessage<Object> syncMessage = SyncMessage.builder()
                .key(String.valueOf(message.getUserId()))
                .value(message.getActivityId() + ":" + message.getSeizeSeq())
                .data(message)
                .build();

        // 这里如果抛异常，容器不会 ACK，消息可能被再次消费
        seizeCouponSyncProcessHandler.singleProcess(syncMessage);
        log.info("seize coupon message processed: userId={}, activityId={}, seizeSeq={}",
                message.getUserId(), message.getActivityId(), message.getSeizeSeq());
    }
}
```

代码出处：

- `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java`

代码解释：

- `@RabbitListener(...)` 表示这是一个 MQ 消费入口
- 容器拿到消息后会调用 `onMessage(...)`
- 真正的业务处理在 `singleProcess(...)`
- 只要 `singleProcess(...)` 抛异常，这次消费就不会被容器当作“成功消费”

---

### 2.2 业务处理代码

抢券落库核心逻辑在 `SeizeCouponSyncProcessHandler`：

```java
@Override
@Transactional(rollbackFor = Exception.class)
public void singleProcess(SyncMessage<Object> singleData) {
    SeizeCouponMqMessage message = extractMessage(singleData);
    long userId = message.getUserId();
    long activityId = message.getActivityId();
    long seizeSeq = message.getSeizeSeq();

    Activity activity = activityService.getById(activityId);
    if (activity == null) {
        // 活动不存在时直接返回，表示这条消息不再继续处理
        return;
    }

    long count = couponService.lambdaQuery()
            .eq(Coupon::getActivityId, activityId)
            .eq(Coupon::getUserId, userId)
            .count();

    if (count >= seizeSeq) {
        // 已处理过的重复消息，直接忽略
        return;
    }

    if (count + 1 < seizeSeq) {
        // 消息序号跳跃，说明前序消息没补齐，抛异常让容器重试/补偿
        throw new CommonException("seize coupon sequence gap detected...");
    }

    Coupon coupon = new Coupon();
    coupon.setId(IdUtils.getSnowflakeNextId());
    coupon.setActivityId(activityId);
    coupon.setUserId(userId);
    ...

    boolean saved = couponService.save(coupon);
    if (!saved) {
        // 保存失败，抛异常，当前消息不会 ACK
        throw new CommonException("save coupon failed");
    }

    activityService.deductStock(activityId);
}
```

代码出处：

- `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java`

代码解释：

- `@Transactional`：当前消息的落库逻辑放在事务中
- `count >= seizeSeq`：表示这条消息已经处理过，或者是重复投递
- `count + 1 < seizeSeq`：表示发生跳号，前面的消息还没处理成功
- `save(...)` 或后续逻辑失败时抛异常，容器不会 ACK

---

### 2.3 秒杀抢券中会导致重复消费的具体场景

#### 场景一：业务抛异常，消息重试

流程如下：

1. MQ 把抢券消息投递给消费者
2. `SeizeCouponListener.onMessage(...)` 被调用
3. `singleProcess(...)` 执行业务
4. 如果 `save(coupon)` 失败，或发生“序号跳跃”等异常，方法抛出异常
5. 由于当前配置是自动 ACK，方法抛异常时这条消息不会被确认
6. 容器会对该消息进行重试
7. 这条消息会再次进入消费者，形成重复消费

对应会触发重复消费的异常点：

```java
if (count + 1 < seizeSeq) {
    throw new CommonException("seize coupon sequence gap detected...");
}

if (!saved) {
    throw new CommonException("save coupon failed");
}
```

这类重复消费是项目中**最常见、也是最正常的一类重复消费**。

---

#### 场景二：业务成功了，但 ACK 前进程异常

流程如下：

1. `singleProcess(...)` 已经成功把优惠券落库
2. `onMessage(...)` 正常返回
3. 理论上容器接下来应该自动 ACK
4. 如果此时 JVM 崩溃、线程中断、连接断开、通道异常
5. Broker 没收到 ACK
6. RabbitMQ 会认为这条消息还没消费成功
7. 之后可能再次投递这条消息

这个场景在代码里看不到一行显式的 `basicAck()`，因为项目使用的是自动 ACK 模式：

```yaml
acknowledge-mode: auto
```

所以这里的关键点是：

- 业务成功 != Broker 一定已经收到 ACK
- 在“业务方法成功返回”和“容器真正发出 ACK”之间，存在一个短暂窗口
- 如果在这个窗口内发生进程或连接异常，就可能重复消费

---

#### 场景三：生产端重复投递，消费者收到同一业务消息两次

虽然这份文档重点是消费端，但抢券链路还要补充一个非常现实的场景：

- 如果生产端因为确认结果不明确，又把消息补偿重发
- 消费者就会再次收到同一条抢券消息

这种情况下，消费端看到的就是“重复消费”。

抢券链路之所以能较好扛住，是因为项目做了明确的幂等校验：

```java
if (count >= seizeSeq) {
    return;
}
```

这表示：

- 同一个用户在同一个活动下
- 如果数据库中的券数量已经不小于当前 `seizeSeq`
- 说明这条消息已经处理过
- 即使再次到达，也直接忽略

---

### 2.4 秒杀抢券为什么能较好应对重复消费

抢券链路是本项目里幂等做得最强的一条链路，原因有三点：

#### 1. 业务序号幂等

```java
if (count >= seizeSeq) {
    return;
}
```

不是简单按“消息 ID”去重，而是按：

- `userId`
- `activityId`
- `seizeSeq`

去判断这次抢券在业务上是不是已经处理过。

#### 2. 顺序缺口检测

```java
if (count + 1 < seizeSeq) {
    throw new CommonException(...);
}
```

这能防止：

- 后面的消息先到
- 前面的消息还没补齐
- 当前消息就越序落库

#### 3. 事务兜底

```java
@Transactional(rollbackFor = Exception.class)
```

表示：

- 落券
- 扣减活动库存

这些动作放在同一个事务里，失败就一起回滚，避免部分成功、部分失败。

---

## 3. Canal 同步 ES：什么时候会重复消费

### 3.1 监听入口代码

Canal -> ES 的监听入口在 `ServeCanalDataSyncHandler`：

```java
@Component
public class ServeCanalDataSyncHandler extends AbstractCanalRabbitMqMsgListener<ServeSync> {

    @Resource
    private ElasticSearchTemplate elasticSearchTemplate;

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-foundations"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-foundations"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message);
    }
}
```

代码出处：

- `jzo2o/jzo2o-foundations/src/main/java/com/jzo2o/foundations/handler/ServeCanalDataSyncHandler.java`

代码解释：

- 这个监听器不是直接消费业务字符串，而是消费原始 `Message`
- `concurrency = "1"` 明确要求单线程消费
- 真正的解析逻辑在父类 `parseMsg(...)`

---

### 3.2 Canal 公共解析逻辑

父类 `AbstractCanalRabbitMqMsgListener` 的核心逻辑如下：

```java
public void parseMsg(Message message) throws Exception {

    try {
        // 1. 把 MQ 消息反序列化成 CanalMqInfo
        CanalMqInfo canalMqInfo = JsonUtils.toBean(new String(message.getBody()), CanalMqInfo.class);

        // 2. 无效操作直接返回
        if (CollUtils.isEmpty(canalMqInfo.getData()) || !(OperateType.canHandle(canalMqInfo.getType()))) {
            return;
        }

        if (canalMqInfo.getData().size() > 1) {
            // 3. 批量数据处理
            batchHandle(canalMqInfo);
        } else {
            // 4. 单条数据处理
            singleHandle(canalMqInfo);
        }
    } catch (Exception e) {
        // 5. 发生异常时继续往外抛，让容器重试
        Thread.sleep(1000);
        throw new RuntimeException(e);
    }
}
```

代码出处：

- `jzo2o/jzo2o-framework/jzo2o-canal-sync/src/main/java/com/jzo2o/canal/listeners/AbstractCanalRabbitMqMsgListener.java`

代码解释：

- `parseMsg(...)` 是 Canal 消费统一入口
- 只要这里抛异常，当前消息就不会被容器当成“成功消费”
- 因此会触发重试，造成重复消费

---

### 3.3 ES 同步核心逻辑

具体写入 ES 的逻辑在子类 `batchSave(...)` 中：

```java
@Override
public void batchSave(List<ServeSync> data) {
    Boolean aBoolean = elasticSearchTemplate.opsForDoc().batchInsert(IndexConstants.SERVE, data);
    if(!aBoolean){
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        throw new RuntimeException("同步失败");
    }
}

@Override
public void batchDelete(List<Long> ids) {
    Boolean aBoolean = elasticSearchTemplate.opsForDoc().batchDelete(IndexConstants.SERVE, ids);
    if(!aBoolean){
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        throw new RuntimeException("同步失败");
    }
}
```

代码出处：

- `jzo2o/jzo2o-foundations/src/main/java/com/jzo2o/foundations/handler/ServeCanalDataSyncHandler.java`

代码解释：

- `batchInsert(...)`：把 Canal 同步数据写入 ES
- `batchDelete(...)`：把已删除数据从 ES 移除
- 一旦 ES 写入/删除返回失败，就抛异常
- 方法抛异常后，当前消费不会 ACK

---

### 3.4 Canal 同步 ES 中会导致重复消费的具体场景

#### 场景一：ES 写入失败，消息重试

流程如下：

1. MQ 把 Canal 消息投递给消费者
2. `ServeCanalDataSyncHandler.onMessage(...)` 被调用
3. 进入 `parseMsg(...)`
4. 根据消息类型进入 `batchSave(...)` 或 `batchDelete(...)`
5. 如果 ES 写入失败，抛出异常
6. 当前消息不 ACK
7. 容器重试
8. 同一条 Canal 消息再次进入消费链路

对应代码：

```java
Boolean aBoolean = elasticSearchTemplate.opsForDoc().batchInsert(IndexConstants.SERVE, data);
if(!aBoolean){
    throw new RuntimeException("同步失败");
}
```

以及：

```java
} catch (Exception e) {
    Thread.sleep(1000);
    throw new RuntimeException(e);
}
```

这就是 Canal -> ES 中最典型的重复消费来源。

---

#### 场景二：ES 已经成功写入，但 ACK 前进程异常

流程如下：

1. `batchInsert(...)` 已经成功
2. `onMessage(...)` 正常返回
3. 容器本应自动 ACK
4. 但如果在 ACK 发出前 JVM 宕机、连接中断、通道异常
5. Broker 仍认为该消息未成功消费
6. RabbitMQ 后续可能再次投递这条消息

这时同一条 Canal 消息会再次进入 `parseMsg(...)`，表现为重复消费。

---

#### 场景三：旧消息补偿重投，再次进入消费链路

如果某条 Canal 消息之前消费失败，后面通过补偿机制再次投递，那么它会重新进入：

- `@RabbitListener`
- `parseMsg(...)`
- `batchInsert(...)` / `batchDelete(...)`

也就是说，从消费者视角看，这依然属于重复消费。

---

### 3.5 Canal 同步 ES 为什么风险比抢券更高

Canal -> ES 这条链路虽然也做了应对，但它的幂等能力明显弱于抢券。

项目当前的针对性应对主要有：

#### 1. 单线程消费

```java
@RabbitListener(..., concurrency = "1")
```

这能降低：

- 同一个监听器多线程并发消费导致的乱序风险
- 同时修改同一份 ES 数据的概率

但它防不住：

- RabbitMQ 的重复投递
- ACK 前进程异常
- 旧消息晚到

#### 2. ES 按固定 ID 写入

`batchInsert(...)` 底层是按文档 ID 写入的，所以同一条数据重复写入时，通常不会生成多条完全重复文档。

但它仍然存在风险：

- 如果旧消息晚到，可能把新状态覆盖成旧状态
- 删除后的数据，可能被旧的新增消息再次写回 ES

因此，Canal -> ES 这条链路更接近“基础幂等”，而不是像抢券那样的“强业务幂等”。

---

## 4. 两条链路的重复消费对比

| 维度 | 秒杀抢券 | Canal 同步 ES |
| --- | --- | --- |
| 消费入口 | `SeizeCouponListener` | `ServeCanalDataSyncHandler` |
| ACK 模式 | 自动 ACK | 自动 ACK |
| 典型重复消费原因 | 业务异常、ACK 前宕机、生产端重投 | ES 写失败、ACK 前宕机、补偿重投 |
| 幂等手段 | `seizeSeq` + 数量判重 + 顺序缺口检测 + 事务 | `concurrency = 1` + 固定 ID 写 ES |
| 幂等强度 | 强 | 相对较弱 |
| 主要剩余风险 | ACK 前宕机、生产端重复投递 | 旧消息覆盖新状态、删除后旧消息回写 |

---

## 5. 最终总结

### 秒杀抢券

秒杀抢券场景下，重复消费主要发生在：

1. `singleProcess(...)` 抛异常，导致当前消息不 ACK 并被重试
2. 业务成功但 ACK 前 JVM/连接异常，导致 Broker 重新投递
3. 生产端补偿重发同一业务消息，消费者再次收到

项目已经做了较强的针对性应对：

- `@Transactional`
- `count >= seizeSeq` 重复判定
- `count + 1 < seizeSeq` 顺序缺口检测

因此这条链路对重复消费的防御较好。

### Canal 同步 ES

Canal 同步 ES 场景下，重复消费主要发生在：

1. ES 写入/删除失败，监听方法抛异常，消息重试
2. ES 已成功写入，但 ACK 前进程或连接异常
3. 后续补偿重投让同一消息再次进入监听器

项目已经做了基础应对：

- `concurrency = "1"` 单线程消费
- 按固定 ID 写入 ES

但这条链路仍然主要属于“基础幂等”，对旧消息覆盖新状态这类问题防御能力弱于抢券链路。

