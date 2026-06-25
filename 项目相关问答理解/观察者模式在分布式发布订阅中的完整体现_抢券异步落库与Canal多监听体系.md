# 观察者模式在分布式发布-订阅中的完整体现

## 整体定性

项目中有两条典型的"分布式发布-订阅"链路，但侧重点不同：

- **抢券异步落库**：主流程发布事件，单个观察者异步补完后续动作
- **Canal + MQ 多监听者**：同一事件总线下，多个观察者按主题订阅各自关心的变更

核心设计思想：**主逻辑只需执行关键路径，附带操作由观察者监听事件后完成**

---

## 一、抢券异步落库链路详解

### 总流程图
```
用户请求 
  ↓
CouponServiceImpl.seizeCoupon()  ← 主流程：Redis原子判断（限领+库存+生成序号）
  ↓
发布 SeizeCouponMqMessage 到 RabbitMQ
  ↓
market.exchange 根据 routingKey 投递
  ↓
coupon.seize.queue 接收消息
  ↓
SeizeCouponListener 监听到消息
  ↓
SeizeCouponSyncProcessHandler 异步处理
  ↓
插入 coupon + 扣减库存 + ACK
  ↓
失败重试 → 重试耗尽 → 死信队列 → 错误队列补偿
```

### 1. 主流程：只做关键路径决策

**出处：** [CouponServiceImpl.java](d:\黑马云岚到家\jzo2o\jzo2o-market\src\main\java\com\jzo2o\market\service\impl\CouponServiceImpl.java#L89)
**类：** `com.jzo2o.market.service.impl.CouponServiceImpl`

```java
@Override
public void seizeCoupon(SeizeCouponReqDTO seizeCouponReqDTO) {
    // 1. 先从活动缓存中校验抢券时间窗口，避免请求落到数据库
    ActivityInfoResDTO activity = activityService.getActivityInfoByIdFromCache(seizeCouponReqDTO.getId());
    LocalDateTime now = DateUtils.now();
    if (activity == null || activity.getDistributeStartTime().isAfter(now)) {
        throw new CommonException(SEIZE_COUPON_FAILD + ":活动未开始");
    }
    if (activity.getDistributeEndTime().isBefore(now)) {
        throw new CommonException(SEIZE_COUPON_FAILD + ":活动已结束");
    }

    // 2. 组装2个Redis Key：库存Hash、抢券成功列表
    int index = Math.floorMod(seizeCouponReqDTO.getId().intValue(), 10);
    String resourceStockRedisKey = String.format(COUPON_RESOURCE_STOCK, index);
    String couponSeizeListRedisKey = String.format(COUPON_SEIZE_LIST, activity.getId(), index);
    Integer userSeizeLimit = activity.getUserSeizeLimit();
    if (ObjectUtils.isNull(userSeizeLimit) || userSeizeLimit < 1) {
        userSeizeLimit = DEFAULT_USER_SEIZE_LIMIT;
    }

    // 3. 执行Lua原子脚本：限领校验+库存校验+扣减库存+生成抢券序号
    Long currentUserId = UserContext.currentUserId();
    Object execute = redisTemplate.execute(
            seizeCouponScript,
            Arrays.asList(resourceStockRedisKey, couponSeizeListRedisKey),
            seizeCouponReqDTO.getId(),
            currentUserId,
            userSeizeLimit);

    // 4. 解析Lua结果码并返回业务语义
    if (execute == null) {
        throw new CommonException(SEIZE_COUPON_FAILD + ":抢券失败");
    }
    long result = NumberUtils.parseLong(execute.toString());
    
    // 【关键】抢券资格确认后，只发布消息，不直接落库
    if (result > 0) {
        SeizeCouponMqMessage message = SeizeCouponMqMessage.builder()
                .userId(currentUserId)           // 用户ID
                .activityId(seizeCouponReqDTO.getId())  // 活动ID
                .seizeSeq(result)                // Lua脚本返回的抢券序号
                .sendTime(System.currentTimeMillis())
                .source("coupon-seize")
                .build();
        // 发布到RabbitMQ，由观察者异步处理落库
        rabbitClient.sendMsg(RabbitMQConfig.MARKET_EXCHANGE, 
                            RabbitMQConfig.COUPON_SEIZE_KEY, 
                            message);
        return;
    }
    
    // 后续错误处理...
    if (result == -1) {
        throw new CommonException(SEIZE_COUPON_FAILD + ":超出限领次数");
    }
    if (result == -2 || result == -4) {
        throw new CommonException(SEIZE_COUPON_FAILD + ":已抢光");
    }
    throw new CommonException(SEIZE_COUPON_FAILD + ":抢券失败");
}
```

**关键点说明：**

| 阶段 | 做什么 | 为什么这样设计 |
|------|-------|-----------|
| 时间窗口校验 | 从缓存读，不查DB | 高并发下减轻数据库压力 |
| Redis Lua原子操作 | 一次解决：限领+库存+序号 | 竞态条件下保证原子性 |
| 发布消息 | 成功后直接发消息 | 异步化，快速响应用户，后续落库由观察者完成 |
| 消息内容 | userId + activityId + seizeSeq | 包含足够信息让观察者做幂等控制 |

---

### 2. 事件通道：交换机、队列、路由

虽然配置文件找不到，但从代码中可以明确推导出配置：

```java
// 从 CouponServiceImpl 调用推导
rabbitClient.sendMsg(RabbitMQConfig.MARKET_EXCHANGE,        // 交换机: market.exchange
                    RabbitMQConfig.COUPON_SEIZE_KEY,        // routingKey: coupon.seize.key
                    message);

// 从 SeizeCouponListener 推导
@RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE) // 队列: coupon.seize.queue
public void onMessage(String msgStr) { ... }
```

**推导的声明代码：**

```java
@Bean("market.exchange")
public Exchange marketExchange() {
    // Direct交换机：根据routingKey精确路由
    return ExchangeBuilder.directExchange("market.exchange")
            .durable(true)  // 持久化
            .build();
}

@Bean("coupon.seize.queue")
public Queue couponSeizeQueue() {
    return QueueBuilder.durable("coupon.seize.queue")
            .deadLetterExchange("market.dlx")          // 死信交换机
            .deadLetterRoutingKey("market.dlq.key")    // 死信路由键
            .build();
}

@Bean
public Binding bindCouponSeizeQueue(
        @Qualifier("market.exchange") Exchange exchange,
        @Qualifier("coupon.seize.queue") Queue queue) {
    // 绑定：exchange + routingKey + queue
    return BindingBuilder.bind(queue)
            .to(exchange)
            .with("coupon.seize.key")  // routingKey
            .noargs();
}
```

**流转路径：**
```
CouponServiceImpl 
  ↓ (发送)
market.exchange (Direct类型)
  ↓ (根据routingKey=coupon.seize.key路由)
coupon.seize.queue
  ↓ (RabbitMQ分发)
SeizeCouponListener (监听此队列)
```

---

### 3. 发布者底层：统一封装消息发送

**出处：** [RabbitClient.java](d:\黑马云岚到家\jzo2o\jzo2o-framework\jzo2o-rabbitmq\src\main\java\com\jzo2o\rabbitmq\client\RabbitClient.java#L47)
**类：** `com.jzo2o.rabbitmq.client.RabbitClient`

```java
@Slf4j
@Service
public class RabbitClient {

    @Resource
    private RabbitTemplate rabbitTemplate;
    
    @Autowired(required = false)
    private FailMsgDao failMsgDao;

    @Resource
    private RabbitClient rabbitClient;

    // 简化版：直接调用完整版
    public void sendMsg(String exchange, String routingKey, Object msg) {
        rabbitClient.sendMsg(exchange, routingKey, msg, null, null, false);
    }

    /**
     * 完整版消息发送：带重试和失败落库
     * @param exchange   交换机名称
     * @param routingKey 路由键
     * @param msg        消息对象（自动JSON序列化）
     * @param delay      延迟时间(秒)
     * @param msgId      消息唯一ID
     * @param isFailMsg  是否来自失败补偿队列
     */
    @Retryable(value = MqException.class, 
               maxAttempts = 3,                    // 最多重试3次
               backoff = @Backoff(value = 3000, multiplier = 1.5),  // 延迟重试：3s, 4.5s, 6.75s
               recover = "saveFailMag")            // 重试耗尽调用恢复方法
    public void sendMsg(String exchange, String routingKey, Object msg, 
                       Integer delay, Long msgId, boolean isFailMsg) {
        
        // 1. 业务对象序列化为JSON字符串
        String jsonMsg = JsonUtils.toJsonStr(msg);
        
        // 2. 生成消息ID（唯一标识这条消息）
        // 如果调用者提供msgId就用，否则用雪花算法生成
        msgId = NumberUtils.null2Default(msgId, IdUtil.getSnowflakeNextId());
        
        // 3. 设置默认延迟（-1表示立即发送）
        delay = NumberUtils.null2Default(delay, -1);
        
        log.debug("消息发送！exchange = {}, routingKey = {}, msg = {}, msgId = {}", 
                  exchange, routingKey, jsonMsg, msgId);

        // 4. 构建异步回调（处理RabbitMQ的确认）
        RabbitMqListenableFutureCallback futureCallback = RabbitMqListenableFutureCallback.builder()
                .exchange(exchange)
                .routingKey(routingKey)
                .msg(jsonMsg)
                .msgId(msgId)
                .delay(delay)
                .isFailMsg(isFailMsg)
                .failMsgDao(failMsgDao)
                .build();
        
        // 5. 关联数据：用于绑定发送确认回调
        CorrelationData correlationData = new CorrelationData(msgId.toString());
        correlationData.getFuture().addCallback(futureCallback);

        // 6. 构造消息对象（设置持久化+消息ID）
        Message message = MessageBuilder.withBody(StrUtil.bytes(jsonMsg, CharsetUtil.CHARSET_UTF_8))
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)  // 持久化：Server重启不丢消息
                .setMessageId(msgId.toString())
                .build();

        try {
            // 7. 真正投递给RabbitMQ
            this.rabbitTemplate.convertAndSend(
                    exchange, 
                    routingKey, 
                    message,
                    new DelayMessagePostProcessor(delay),  // 处理延迟消息
                    correlationData);  // 绑定回调
                    
        } catch (Exception e) {
            log.error("send error:" + e);
            throw new MqException("消息发送失败");  // 触发@Retryable重试
        }
    }

    /**
     * 重试耗尽后的恢复方法（失败落库）
     */
    @Recover
    public void saveFailMag(MqException e, String exchange, String routingKey, Object msg,
                           Integer delay, Long msgId, boolean isFailMsg) {
        log.error("消息发送失败，已落库到失败表，稍后由补偿机制重新发送");
        // 这里会调用failMsgDao存储失败消息，后续定时任务拉取重发
    }
}
```

**关键设计点：**

| 特性 | 作用 |
|------|------|
| `@Retryable` + `@Backoff` | 自动重试3次，间隔递增：3s → 4.5s → 6.75s |
| `MessageDeliveryMode.PERSISTENT` | 消息持久化到磁盘，RabbitMQ重启不丢 |
| `messageId` | 全局唯一ID，消费端用于幂等控制 |
| `CorrelationData + Callback` | 异步监听RabbitMQ的确认，失败自动落库 |
| `recover = "saveFailMag"` | 重试耗尽后调用恢复方法，存储到失败表等待补偿 |

---

### 4. 观察者之一：SeizeCouponListener

**出处：** [SeizeCouponListener.java](d:\黑马云岚到家\jzo2o\jzo2o-market\src\main\java\com\jzo2o\market\listener\SeizeCouponListener.java#L23)
**类：** `com.jzo2o.market.listener.SeizeCouponListener`

```java
@Component
@Slf4j
public class SeizeCouponListener {

    @Resource
    private SeizeCouponSyncProcessHandler seizeCouponSyncProcessHandler;

    /**
     * 监听队列中的消息
     * Spring会自动创建消费者容器持续监听此队列
     */
    @RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
    public void onMessage(String msgStr) {
        log.info("receive seize coupon message: {}", msgStr);
        
        // 1. 解析和校验消息
        SeizeCouponMqMessage message = parseMessage(msgStr);

        // 2. 封装为统一的内部处理对象
        SyncMessage<Object> syncMessage = SyncMessage.builder()
                .key(String.valueOf(message.getUserId()))              // 幂等键（用户ID）
                .value(message.getActivityId() + ":" + message.getSeizeSeq())  // 业务键
                .data(message)
                .build();

        // 3. 交给真正的业务处理器
        // 此处抛异常会让容器自动重试（参考shared-rabbitmq.yaml配置）
        seizeCouponSyncProcessHandler.singleProcess(syncMessage);
        
        log.info("seize coupon message processed: userId={}, activityId={}, seizeSeq={}",
                message.getUserId(), message.getActivityId(), message.getSeizeSeq());
    }

    /**
     * 消息解析：支持新旧格式兼容
     */
    private SeizeCouponMqMessage parseMessage(String msgStr) {
        // 1. 空消息检查
        if (msgStr == null || msgStr.trim().isEmpty()) {
            throw new AmqpRejectAndDontRequeueException("empty seize coupon message");
        }
        
        String payload = msgStr.trim();
        
        // 2. 尝试JSON格式解析
        if (payload.startsWith("{")) {
            try {
                SeizeCouponMqMessage message = JsonUtils.toBean(payload, SeizeCouponMqMessage.class);
                return validateMessage(message, payload);
            } catch (Exception e) {
                log.error("invalid seize coupon json payload: {}", payload, e);
                throw new AmqpRejectAndDontRequeueException("invalid seize coupon json payload");
            }
        }
        
        // 3. 降级兼容：历史遗留格式 "userId:activityId:seizeSeq"
        return validateMessage(parseLegacyMessage(payload), payload);
    }

    /**
     * 历史遗留格式解析（冒号分隔）
     */
    private SeizeCouponMqMessage parseLegacyMessage(String payload) {
        String[] parts = payload.split(":");
        if (parts.length != 3) {
            log.error("invalid seize coupon legacy payload: {}", payload);
            throw new AmqpRejectAndDontRequeueException("invalid seize coupon legacy payload");
        }
        if (!parts[0].matches("^\\d+$") || !parts[1].matches("^\\d+$") || !parts[2].matches("^\\d+$")) {
            log.error("legacy payload contains non-numeric value: {}", payload);
            throw new AmqpRejectAndDontRequeueException("legacy payload contains non-numeric value");
        }
        return SeizeCouponMqMessage.builder()
                .userId(NumberUtils.parseLong(parts[0]))
                .activityId(NumberUtils.parseLong(parts[1]))
                .seizeSeq(NumberUtils.parseLong(parts[2]))
                .source("legacy-string")
                .build();
    }

    /**
     * 消息内容校验
     */
    private SeizeCouponMqMessage validateMessage(SeizeCouponMqMessage message, String payload) {
        // 1. 空值检查
        if (message == null || message.getUserId() == null || 
            message.getActivityId() == null || message.getSeizeSeq() == null) {
            log.error("payload missing required fields: {}", payload);
            throw new AmqpRejectAndDontRequeueException("payload missing required fields");
        }
        
        // 2. 业务值检查（ID和序号不能≤0）
        if (message.getUserId() <= 0 || message.getActivityId() <= 0 || message.getSeizeSeq() <= 0) {
            log.error("payload contains illegal numeric value: {}", payload);
            throw new AmqpRejectAndDontRequeueException("payload contains illegal numeric value");
        }
        
        return message;
    }
}
```

**监听器的关键职责：**

| 职责 | 代码位置 | 说明 |
|------|---------|------|
| 消息接收 | `@RabbitListener` | Spring自动创建容器持续监听队列 |
| 格式解析 | `parseMessage()` | 支持JSON和历史格式兼容 |
| 脏数据拒绝 | `AmqpRejectAndDontRequeueException` | 坏消息直接拒绝，不重试，进死信队列 |
| 转接处理 | `seizeCouponSyncProcessHandler.singleProcess()` | 交给业务处理器，异常会触发重试 |

---

### 5. 真正的业务处理：异步落库、幂等、顺序保护

**出处：** [SeizeCouponSyncProcessHandler.java](d:\黑马云岚到家\jzo2o\jzo2o-market\src\main\java\com\jzo2o\market\handler\SeizeCouponSyncProcessHandler.java#L41)
**类：** `com.jzo2o.market.handler.SeizeCouponSyncProcessHandler`

```java
@Component(COUPON_SEIZE_SYNC_QUEUE_NAME)
@Slf4j
public class SeizeCouponSyncProcessHandler implements SyncProcessHandler<Object> {

    @Resource
    private IActivityService activityService;

    @Resource
    private ICouponService couponService;

    /**
     * 单条消息处理（抢券链路用）
     */
    @Override
    @Transactional(rollbackFor = Exception.class)
    public void singleProcess(SyncMessage<Object> singleData) {
        SeizeCouponMqMessage message = extractMessage(singleData);
        long userId = message.getUserId();
        long activityId = message.getActivityId();
        long seizeSeq = message.getSeizeSeq();
        
        log.info("handle seize coupon sync message: userId={}, activityId={}, seizeSeq={}",
                userId, activityId, seizeSeq);

        // 【第1步】活动存在性校验
        Activity activity = activityService.getById(activityId);
        if (activity == null) {
            // 活动不存在 → 认为是脏消息（活动被删除或消息错误）
            // 直接忽略，不throw异常（避免重试污染）
            log.warn("activity not found, ignore dirty message: userId={}, activityId={}, seizeSeq={}",
                    userId, activityId, seizeSeq);
            return;
        }

        // 【第2步】查询当前用户对此活动已成功的优惠券数
        // 使用case：检查幂等性
        long count = couponService.lambdaQuery()
                .eq(Coupon::getActivityId, activityId)
                .eq(Coupon::getUserId, userId)
                .count();
        
        if (count >= seizeSeq) {
            // 幂等判断：已经处理过这条或更新的序号，直接忽略
            // 场景：消息重复投递或网络重试
            log.info("duplicate seize coupon message ignored: userId={}, activityId={}, seizeSeq={}, currentCount={}",
                    userId, activityId, seizeSeq, count);
            return;
        }
        
        if (count + 1 < seizeSeq) {
            // 顺序保护：本应插入第N个，但现在只有第N-2个
            // 说明前面的消息还没处理到，需要等待
            // 抛异常触发重试，MQ会重新投递这条消息
            throw new CommonException("seize coupon sequence gap detected, userId=" + userId
                    + ", activityId=" + activityId + ", seizeSeq=" + seizeSeq + ", currentCount=" + count);
        }

        // 【第3步】构造Coupon对象
        Coupon coupon = new Coupon();
        coupon.setId(IdUtils.getSnowflakeNextId());          // 优惠券ID
        coupon.setActivityId(activityId);
        coupon.setUserId(userId);
        coupon.setName(activity.getName());                  // 从活动中copy字段
        coupon.setType(activity.getType());
        coupon.setDiscountAmount(activity.getDiscountAmount());
        coupon.setDiscountRate(activity.getDiscountRate());
        coupon.setAmountCondition(activity.getAmountCondition());
        coupon.setValidityTime(DateUtils.now().plusDays(activity.getValidityDays()));
        coupon.setStatus(CouponStatusEnum.NO_USE.getStatus());
        coupon.setCreateTime(DateUtils.now());
        coupon.setUpdateTime(DateUtils.now());

        // 【第4步】插入优惠券
        boolean saved = couponService.save(coupon);
        if (!saved) {
            // 插入失败 → throw异常触发重试
            // MQ会把这条消息重新投递
            throw new CommonException("save coupon failed");
        }

        // 【第5步】扣减活动库存
        activityService.deductStock(activityId);
        
        log.info("seize coupon sync message completed: couponId={}, userId={}, activityId={}, seizeSeq={}",
                coupon.getId(), userId, activityId, seizeSeq);
        
        // 方法正常返回 → Spring会自动ACK此消息
        // MQ会从队列中删除这条消息，不会再投递
    }

    /**
     * 消息转换：支持新旧格式
     */
    private SeizeCouponMqMessage extractMessage(SyncMessage<Object> singleData) {
        if (singleData.getData() instanceof SeizeCouponMqMessage) {
            return (SeizeCouponMqMessage) singleData.getData();
        }
        // 兼容历史格式
        long userId = NumberUtils.parseLong(singleData.getKey());
        String[] payload = singleData.getValue().toString().split(":");
        if (payload.length != 2) {
            throw new CommonException("invalid legacy sync message: " + singleData);
        }
        return SeizeCouponMqMessage.builder()
                .userId(userId)
                .activityId(NumberUtils.parseLong(payload[0]))
                .seizeSeq(NumberUtils.parseLong(payload[1]))
                .source("sync-legacy")
                .build();
    }
}
```

**处理流程的4大保护机制：**

| 机制 | 实现位置 | 保护什么 |
|------|--------|--------|
| **活动校验** | `activityService.getById(activityId)` | 脏消息（活动不存在）直接丢弃 |
| **幂等控制** | `count >= seizeSeq` | 重复消息不会重复处理 |
| **顺序保护** | `count + 1 < seizeSeq` | 消息乱序时自动等待和重试 |
| **事务保证** | `@Transactional(rollbackFor = Exception.class)` | 插入失败自动回滚，触发重试 |

---

### 6. 失败补偿：完整的可靠性设计

**链路图：**
```
SeizeCouponListener.onMessage()
  ↓ (异常或抛出)
RabbitMQ重试（自动重投3次）
  ↓ (仍失败)
ErrorMessageRecoverer.recover()
  ↓ (转存)
error-exchange → 错误队列
  ↓ (定时任务)
RabbitMqResender（定时拉取+重发）
  ↓ (重发成功)
回到正常流程
```

**关键代码框架（参考项目中的模式）：**

```java
// 消费端重试耗尽后：调用恢复方法
@Component
public class ErrorMessageRecoverer {
    
    @Recover
    public void recover(Message message, Throwable cause) {
        // 1. 检查是否在白名单中（值得补偿）
        if (rabbitmqProperties.getError().getWhiteList()
                .contains(message.getMessageProperties().getReceivedRoutingKey())) {
            
            // 2. 构造错误消息对象
            ErrorRabbitMqMessage errorRabbitMqMessage = new ErrorRabbitMqMessage();
            errorRabbitMqMessage.setOriginRoutingKey(
                message.getMessageProperties().getReceivedRoutingKey());
            errorRabbitMqMessage.setOriginExchange(
                message.getMessageProperties().getReceivedExchange());
            errorRabbitMqMessage.setMessage(new String(message.getBody()));
            
            // 3. 发送到错误交换机
            rabbitClient.sendMsg(errorExchange, errorRoutingKey, errorRabbitMqMessage);
        }
    }
}

// 定时任务：拉取错误队列并重发
@Component
public class RabbitMqResender {
    
    @Scheduled(fixedDelay = 60000)  // 每分钟执行一次
    public void reSendFailMessage() throws IOException {
        Channel channel = rabbitTemplate.getConnectionFactory().createConnection().createChannel(false);
        
        // 循环处理错误队列中的消息
        while (true) {
            GetResponse response = channel.basicGet(errorQueue, false);
            if (response == null) {
                break;  // 队列为空，退出
            }
            
            // 1. 解析错误消息
            ErrorRabbitMqMessage errorRabbitMqMessage = JsonUtils.toBean(
                new String(response.getBody()), 
                ErrorRabbitMqMessage.class);
            
            // 2. 重新构造原始消息
            Message message = MessageBuilder
                .withBody(errorRabbitMqMessage.getMessage().getBytes())
                .build();
            
            // 3. 发回到原始交换机和路由键
            rabbitTemplate.send(
                errorRabbitMqMessage.getOriginExchange(),
                errorRabbitMqMessage.getOriginRoutingKey(), 
                message);
            
            // 4. ACK此错误消息（从错误队列中删除）
            channel.basicAck(response.getEnvelope().getDeliveryTag(), false);
        }
        
        channel.close();
    }
}
```

---

## 二、Canal + MQ 多监听者链路详解

### 总流程图

```
MySQL 业务表（如 serve_sync、orders_dispatch等）
  ↓ (写入/更新/删除)
MySQL Binlog
  ↓ (Canal监听)
Canal 服务
  ↓ (封装成CanalMqInfo对象)
RabbitMQ: exchange.canal-jzo2o (Topic类型)
  ↓ (根据routingKey分发)
┌─────────────────────┬──────────────────────┬──────────────────────┬───────────────────┐
│                     │                      │                      │                   │
↓                     ↓                      ↓                      ↓                   ↓
canal-mq-jzo2o-   canal-mq-jzo2o-        canal-mq-jzo2o-    canal-mq-jzo2o-    其他队列...
foundations       orders-dispatch      orders-provider    orders-history
  ↓                 ↓                      ↓                      ↓
ServeCanalData   OrdersDispatch        ServeProvider       HistoryOrders
SyncHandler      SyncHandler           StateSyncHandler    SyncHandler
  ↓                 ↓                      ↓                      ↓
同步到ES          同步到Redis            同步ES+Redis        写入历史库
（Serve索引）      （派单列表）          （服务人员状态）     （历史订单）
```

### 1. 数据源模型：Canal MQ 消息格式

**出处：** [CanalMqInfo.java](d:\黑马云岚到家\jzo2o\jzo2o-framework\jzo2o-canal-sync\src\main\java\com\jzo2o\canal\model\CanalMqInfo.java)
**类：** `com.jzo2o.canal.model.CanalMqInfo`

```java
@Data
public class CanalMqInfo implements Serializable {

    private String database;        // 数据库名（如 jzo2o）
    private String table;           // 表名（如 serve_sync, orders_dispatch）
    private Boolean isDd1;          // 是否DDL操作（建表、删表等）
    private String type;            // 操作类型: INSERT / UPDATE / DELETE
    private Long es;                // Event Sequence
    private Long ts;                // 时间戳

    /**
     * 变更数据列表
     * 每条数据是一个Map：字段名 → 字段值
     * 例如：
     * {
     *   "id": 123,
     *   "name": "服务名",
     *   "status": 1,
     *   ...其他字段
     * }
     */
    private List<Map<String, Object>> data;

    /**
     * 判断是否是"保存"类操作（INSERT或UPDATE）
     * DELETE操作返回false
     */
    public boolean getIsSave() {
        return !OperateType.DELETE.equals(type);
    }
}
```

**消息示例：**

```json
{
  "database": "jzo2o",
  "table": "serve_sync",
  "type": "INSERT",
  "isDd1": false,
  "es": 1234567890,
  "ts": 1704067200000,
  "data": [
    {
      "id": 100,
      "name": "家政服务",
      "description": "专业家政",
      "status": 1
    }
  ]
}
```

---

### 2. 抽象模板：统一的消息解析和分发

**出处：** [AbstractCanalRabbitMqMsgListener.java](d:\黑马云岚到家\jzo2o\jzo2o-framework\jzo2o-canal-sync\src\main\java\com\jzo2o\canal\listeners\AbstractCanalRabbitMqMsgListener.java#L24)
**类：** `com.jzo2o.canal.listeners.AbstractCanalRabbitMqMsgListener<T>`

```java
/**
 * Canal监听者的抽象基类
 * 模板模式：定义处理流程骨架，具体业务由子类实现
 */
public abstract class AbstractCanalRabbitMqMsgListener<T> implements CanalDataHandler<T> {

    /**
     * 核心处理方法：解析Canal MQ消息
     * 此方法被@RabbitListener修饰的onMessage()调用
     */
    public void parseMsg(Message message) throws Exception {
        try {
            // 1. 反序列化RabbitMQ消息体为CanalMqInfo对象
            CanalMqInfo canalMqInfo = JsonUtils.toBean(
                new String(message.getBody()), 
                CanalMqInfo.class);
            
            // 2. 数据有效性检查
            // 如果没有数据，或操作类型不支持（如DDL），则不处理
            if (CollUtils.isEmpty(canalMqInfo.getData()) || 
                !(OperateType.canHandle(canalMqInfo.getType()))) {
                return;
            }

            // 3. 根据数据量分别处理
            if (canalMqInfo.getData().size() > 1) {
                // 多条数据：调用批处理方法
                batchHandle(canalMqInfo);
            } else {
                // 单条数据：调用单条处理方法
                singleHandle(canalMqInfo);
            }
        } catch (Exception e) {
            // 异常时延迟1秒后重新抛异常，让RabbitMQ重试
            Thread.sleep(1000);
            throw new RuntimeException(e);
        }
    }

    /**
     * 单条数据处理流程
     */
    private void singleHandle(CanalMqInfo canalMqInfo) {
        // 1. 从Canal消息中提取单条数据
        CanalBaseDTO canalBaseDTO = BeanUtils.toBean(canalMqInfo, CanalBaseDTO.class);
        Map<String, Object> fieldMap = CollUtils.getFirst(canalMqInfo.getData());
        canalBaseDTO.setId(parseId(fieldMap));
        canalBaseDTO.setFieldMap(fieldMap);
        canalBaseDTO.setIsSave(canalMqInfo.getIsSave());

        // 2. 获取泛型参数（子类在声明时指定，如extends AbstractCanalRabbitMqMsgListener<ServeSync>）
        Class<T> messageType = getMessageType();
        if (messageType == null) {
            return;
        }

        // 3. 根据操作类型分发给子类处理
        if (canalBaseDTO.getIsSave()) {
            // INSERT或UPDATE：转换为业务对象列表，调用batchSave()
            T t1 = JsonUtils.toBean(JsonUtils.toJsonStr(canalBaseDTO.getFieldMap()), messageType);
            List<T> ts = Arrays.asList(t1);
            batchSave(ts);  // 子类实现此方法
        } else {
            // DELETE：提取ID列表，调用batchDelete()
            Long id = canalBaseDTO.getId();
            List<Long> ids = Arrays.asList(id);
            batchDelete(ids);  // 子类实现此方法
        }
    }

    /**
     * 多条数据批处理流程
     */
    private void batchHandle(CanalMqInfo canalMqInfo) {
        Class<T> messageType = getMessageType();
        if (messageType == null) {
            return;
        }

        if (canalMqInfo.getIsSave()) {
            // INSERT或UPDATE：将所有fieldMap转换为业务对象列表
            List<T> collect = canalMqInfo.getData().stream().map(fieldMap -> {
                CanalBaseDTO canalBaseDTO = CanalBaseDTO.builder()
                        .id(parseId(fieldMap))
                        .database(canalMqInfo.getDatabase())
                        .table(canalMqInfo.getTable())
                        .isSave(canalMqInfo.getIsSave())
                        .fieldMap(fieldMap)
                        .build();
                return JsonUtils.toBean(JsonUtils.toJsonStr(canalBaseDTO.getFieldMap()), messageType);
            }).collect(Collectors.toList());
            batchSave(collect);  // 子类实现此方法
        } else {
            // DELETE：批量提取ID列表
            List<Long> ids = canalMqInfo.getData().stream().map(fieldMap -> {
                return parseId(fieldMap);
            }).collect(Collectors.toList());
            batchDelete(ids);  // 子类实现此方法
        }
    }

    /**
     * 从数据Map中解析ID字段
     */
    private Long parseId(Map<String, Object> fieldMap) {
        Object objectId = fieldMap.get(FieldConstants.ID);
        return NumberUtils.parseLong(objectId.toString());
    }

    /**
     * 【抽象方法】批量保存
     * 子类需实现此方法，执行具体的同步逻辑
     *
     * @param data 经过类型转换后的业务对象列表
     */
    public abstract void batchSave(List<T> data);

    /**
     * 【抽象方法】批量删除
     * 子类需实现此方法，处理删除场景
     *
     * @param ids 被删除数据的ID列表
     */
    public abstract void batchDelete(List<Long> ids);

    /**
     * 利用Java反射获取泛型参数类型
     * 例如：class MyListener extends AbstractCanalRabbitMqMsgListener<ServeSync>
     * 则返回 ServeSync.class
     */
    public Class<T> getMessageType() {
        Type superClass = getClass().getGenericSuperclass();
        if (superClass instanceof ParameterizedType) {
            ParameterizedType parameterizedType = (ParameterizedType) superClass;
            Type[] typeArgs = parameterizedType.getActualTypeArguments();
            if (typeArgs.length > 0 && typeArgs[0] instanceof Class) {
                return (Class<T>) typeArgs[0];
            }
        }
        return null;
    }
}
```

**模板模式的优点：**

| 特点 | 效果 |
|------|------|
| **统一的解析流程** | 所有Canal监听者都用同一套反序列化 + 有效性检查逻辑 |
| **自动分发** | 根据data.size()、type（INSERT/UPDATE/DELETE）自动调用合适的子类方法 |
| **可扩展性** | 新增一个Canal数据同步只需继承此类并实现batchSave/batchDelete() |
| **类型安全** | 用泛型参数<T>和反射自动转换为业务对象 |

---

### 3. 观察者 1：服务信息 → ES

**出处：** [ServeCanalDataSyncHandler.java](d:\黑马云岚到家\jzo2o\jzo2o-foundations\src\main\java\com\jzo2o\foundations\handler\ServeCanalDataSyncHandler.java)
**类：** `com.jzo2o.foundations.handler.ServeCanalDataSyncHandler`

```java
@Component
public class ServeCanalDataSyncHandler extends AbstractCanalRabbitMqMsgListener<ServeSync> {

    @Resource
    private ElasticSearchTemplate elasticSearchTemplate;

    /**
     * 订阅Canal数据变更
     * @QueueBinding 声明：
     *   - queue: 此监听者专用的队列名
     *   - exchange: 所有Canal数据共用的交换机 (Topic类型)
     *   - key: 路由键 (Topic支持通配符，但这里是精确匹配)
     *   - concurrency: 同一时刻最多1个线程处理此队列的消息（保证顺序）
     */
    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-foundations"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-foundations"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        // 直接调用父类的模板方法
        parseMsg(message);
    }

    /**
     * 【子类实现】处理INSERT/UPDATE：同步到ES
     * 
     * 当Canal监听到 serve_sync 表的INSERT或UPDATE时：
     * 1. 将数据转换为 ServeSync 对象
     * 2. 调用此方法
     * 3. 此方法负责将数据同步到ES的serve索引
     */
    @Override
    public void batchSave(List<ServeSync> data) {
        // 使用ES Template批量插入/更新
        // IndexConstants.SERVE = "serve_sync_index" (ES索引名)
        Boolean aBoolean = elasticSearchTemplate.opsForDoc().batchInsert(
            IndexConstants.SERVE, 
            data);
        
        if (!aBoolean) {
            // 同步失败 → 延迟1秒后重新throw异常
            // RabbitMQ会自动重试投递这条消息
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            throw new RuntimeException("同步失败");
        }
    }

    /**
     * 【子类实现】处理DELETE：从ES删除
     * 
     * 当Canal监听到 serve_sync 表的DELETE时：
     * 1. 提取被删除数据的ID列表
     * 2. 调用此方法
     * 3. 此方法负责从ES删除对应的文档
     */
    @Override
    public void batchDelete(List<Long> ids) {
        Boolean aBoolean = elasticSearchTemplate.opsForDoc().batchDelete(
            IndexConstants.SERVE, 
            ids);
        
        if (!aBoolean) {
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
            throw new RuntimeException("同步失败");
        }
    }
}
```

**关键设计点：**

```
MySQL: serve_sync 表变更
  ↓ (INSERT/UPDATE/DELETE)
Canal 监听 binlog
  ↓ (发送MQ消息)
exchange.canal-jzo2o (Topic交换机)
  ↓ (routingKey=canal-mq-jzo2o-foundations)
canal-mq-jzo2o-foundations 队列
  ↓ (concurrency=1，保证单线程处理，维持顺序)
@RabbitListener 接收消息
  ↓ (调用parseMsg)
parseMsg分析操作类型
  ├─ INSERT/UPDATE → 调用 batchSave(List<ServeSync>)
  │                    ↓
  │                   同步到ES的serve索引
  │
  └─ DELETE → 调用 batchDelete(List<Long> ids)
                    ↓
                   从ES删除文档
```

---

### 4. 观察者 2：派单记录 → Redis

**出处：** [OrdersDispatchSyncHandler.java](d:\黑马云岚到家\jzo2o\jzo2o-orders\jzo2o-orders-dispatch\src\main\java\com\jzo2o\orders\dispatch\handler\OrdersDispatchSyncHandler.java)
**类：** `com.jzo2o.orders.dispatch.handler.OrdersDispatchSyncHandler`

```java
@Component
public class OrdersDispatchSyncHandler extends AbstractCanalRabbitMqMsgListener<OrdersDispatch> {

    @Resource
    private RedisTemplate redisTemplate;

    /**
     * 监听派单表变更
     * @Queue: canal-mq-jzo2o-orders-dispatch（派单表专用队列）
     * @key: canal-mq-jzo2o-orders-dispatch（对应的Topic路由键）
     */
    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-orders-dispatch"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-orders-dispatch"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message);
    }

    /**
     * 【子类实现】处理INSERT/UPDATE：同步派单到Redis
     */
    @Override
    public void batchSave(List<OrdersDispatch> data) {
        // 1. 过滤派单数据
        // 条件：非人工派单 OR 服务开始时间已到
        // 目的：只把"可抢单"的派单放入派单池
        Set<ZSetOperations.TypedTuple> ordersDispatchIdTypedTupleSet = data.stream()
                .filter(ordersDispatch -> 
                    ordersDispatch.getIsTransferManual() == 0  // 非人工派单
                    || DateUtils.now().compareTo(ordersDispatch.getServeStartTime()) < 0  // 服务时间已到
                )
                .map(ordersDispatch -> 
                    // ZSetOperations.TypedTuple表示Sorted Set的元素
                    // of(value, score): value=派单ID, score=当前时间戳
                    ZSetOperations.TypedTuple.of(
                        ordersDispatch.getId(), 
                        DateUtils.getCurrentTime() * 1d
                    )
                )
                .collect(Collectors.toSet());
        
        // 2. 同步到Redis的派单列表
        // DISPATCH_LIST = "dispatch:list:{cityCode}"
        // 使用Sorted Set存储，可以按score（时间）排序
        redisTemplate.opsForZSet().addIfAbsent(
            DISPATCH_LIST, 
            ordersDispatchIdTypedTupleSet);
    }

    /**
     * 【子类实现】处理DELETE：从派单池清除
     */
    @Override
    public void batchDelete(List<Long> ids) {
        // 从Redis派单列表中删除指定的派单ID
        // 场景：派单被取消或已完成时从派单池移除
        redisTemplate.opsForZSet().remove(DISPATCH_LIST, ids);
    }
}
```

**派单池的作用：**

```
派单表: orders_dispatch (MySQL)
  ├─ 字段: id, orderId, isTransferManual, serveStartTime, ...
  ├─ 插入/更新 → Canal监听
  │
Redis派单池: ZSET类型
  ├─ Key: DISPATCH_LIST
  ├─ 元素: 派单ID (value) + 时间戳 (score)
  ├─ 用途: 抢单模块快速查询可抢派单
  └─ 性能: O(logN)查询，比DB快1000倍
```

---

### 5. 观察者 3：服务人员状态 → ES + Redis

**出处：** [ServeProviderStateSyncHandler.java](d:\黑马云岚到家\jzo2o\jzo2o-orders\jzo2o-orders-dispatch\src\main\java\com\jzo2o\orders\dispatch\handler\ServeProviderStateSyncHandler.java)
**类：** `com.jzo2o.orders.dispatch.handler.ServeProviderStateSyncHandler`

```java
@Component
public class ServeProviderStateSyncHandler extends AbstractCanalRabbitMqMsgListener<ServeProviderSync> {

    @Resource
    private ElasticSearchTemplate elasticSearchTemplate;

    @Resource
    private ServeProviderApi serveProviderApi;

    @Resource
    private RedisTemplate redisTemplate;

    /**
     * 监听服务人员状态表变更
     */
    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-orders-provider"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-orders-provider"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message);
    }

    /**
     * 【子类实现】处理INSERT/UPDATE：同步到ES和Redis
     * 
     * 这个观察者比较特殊：维护两个读模型
     * - ES：用于搜索和分析
     * - Redis Hash：用于实时查询状态
     */
    @Override
    public void batchSave(List<ServeProviderSync> data) {
        // 1. 转换为ES对象
        List<ServeProviderInfo> serveProviderInfos = BeanUtils.copyToList(
            data, 
            ServeProviderInfo.class);
        
        // 2. 同步到ES的serve_provider_info索引
        elasticSearchTemplate.opsForDoc().batchUpsert(
            "serve_provider_info", 
            serveProviderInfos);
        
        // 3. 同步到Redis：服务人员状态
        // 需要分城市存储（因为同一个Redis实例可能存多个城市的数据）
        List<Long> serveProviderIds = data.stream()
                .map(ServeProviderSync::getId)
                .collect(Collectors.toList());
        
        // 4. 批量查询服务人员的城市编码
        // 这是个RPC调用，去customer服务获取
        Map<Long, String> serveProviderIdAndCityCodeMap = serveProviderApi.batchCityCode(
            serveProviderIds);

        // 5. 按城市组织Redis数据
        data.stream().forEach(serveProviderSync -> {
            // 获取服务人员所在城市
            String cityCode = serveProviderIdAndCityCodeMap.get(serveProviderSync.getId());
            int index = RedisUtils.getCityIndex(cityCode);  // 转换为城市索引
            
            // 构造Redis Key: 如 "serve:provider:state:1"
            String serveProviderStateRedisKey = String.format(SERVE_PROVIDER_STATE, index);
            
            // 构造Hash数据：服务时间表和服务数量
            Map<String, Object> map = new HashMap<>();
            map.put(serveProviderSync.getId() + "_times", serveProviderSync.getServeTimes());      // 服务时间段列表
            map.put(serveProviderSync.getId() + "_num", serveProviderSync.getAcceptanceNum());    // 可接单数量
            
            // 写入Redis Hash
            redisTemplate.opsForHash().putAll(serveProviderStateRedisKey, map);
        });
    }

    /**
     * 【子类实现】处理DELETE：从ES和Redis删除
     */
    @Override
    public void batchDelete(List<Long> ids) {
        // 从ES删除
        elasticSearchTemplate.opsForDoc().batchDelete("serve_provider_info", ids);
        
        // 从Redis删除逻辑（未在代码段中展示，但应该类似）
        // 需要遍历每个城市的Hash并删除对应的Key
    }
}
```

**维护双写的好处：**

| 存储 | 用途 | 查询性能 | 更新延迟 |
|------|------|--------|--------|
| **ES** | 全文搜索、条件筛选、聚合统计 | 百毫秒级 | 秒级 |
| **Redis Hash** | 实时查询单个服务人员的状态 | 微秒级 | 毫秒级 |

---

### 6. 观察者 4：历史订单同步

**出处：** [HistoryOrdersSyncHandler.java](d:\黑马云岚到家\jzo2o\jzo2o-orders\jzo2o-orders-history\src\main\java\com\jzo2o\orders\history\handler\HistoryOrdersSyncHandler.java)
**类：** `com.jzo2o.orders.history.handler.HistoryOrdersSyncHandler`

```java
@Component
public class HistoryOrdersSyncHandler extends AbstractCanalRabbitMqMsgListener<HistoryOrdersSync> {

    @Resource
    private IHistoryOrdersSyncService historyOrdersSyncService;

    /**
     * 监听历史订单同步表变更
     * @Queue: canal-mq-jzo2o-orders-history
     * @key: canal-mq-jzo2o-orders-history
     * durable: true 表示队列持久化，RabbitMQ重启后不会丢失
     */
    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-orders-history", durable = "true"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-orders-history"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message);
    }

    /**
     * 【子类实现】处理INSERT/UPDATE：写入历史订单库
     */
    @Override
    public void batchSave(List<HistoryOrdersSync> historyOrdersSyncs) {
        // 调用Service的批量保存方法
        // 这里是单纯的数据转存：同步表 → 历史订单库
        historyOrdersSyncService.saveOrUpdateBatch(historyOrdersSyncs);
    }

    /**
     * 【子类实现】处理DELETE：一般历史数据不主动删除
     */
    @Override
    public void batchDelete(List<Long> ids) {
        // 留空：历史数据通常保留，不主动删除
    }
}
```

**历史数据的流向：**

```
orders 表 (主库)
  ↓ (订单完成)
orders_history_sync 表 (中间表，Canal监听此表)
  ↓ (INSERT)
Canal 发消息
  ↓
HistoryOrdersSyncHandler
  ↓
历史订单库 (独立的DB或库)
```

---

### 7. Canal多监听者体系总览

**整个交换机下的4个观察者对比：**

| 观察者 | 数据源表 | 目标存储 | 同步策略 | routingKey |
|-------|---------|--------|--------|-----------|
| **ServeCanalDataSyncHandler** | serve_sync | ES索引 | batchInsert → ES | canal-mq-jzo2o-foundations |
| **OrdersDispatchSyncHandler** | orders_dispatch | Redis Sorted Set | filter + addIfAbsent | canal-mq-jzo2o-orders-dispatch |
| **ServeProviderStateSyncHandler** | serve_provider_sync | ES + Redis Hash | 双写 | canal-mq-jzo2o-orders-provider |
| **HistoryOrdersSyncHandler** | orders_history_sync | 历史订单库 | 转存 | canal-mq-jzo2o-orders-history |

**拓扑关系：**

```
                    ┌─────────────────────┐
                    │ exchange.canal-jzo2o│
                    │   (Topic类型)       │
                    └──────────┬──────────┘
                               │
                ┌──────────────┼──────────────┐
                │              │              │
     canal-mq-jzo2o-    canal-mq-jzo2o-  canal-mq-jzo2o-
      foundations       orders-dispatch   orders-provider
                │              │              │
     ┌──────────┴────────┐     │              │
     │ ES Serve索引       │     │              │
     │ (SearchService)   │     │              │
     └──────────────────┘     │              │
                          ┌────┴─────┐       │
                          │ Redis     │       │
                          │ DISPATCH  │       │
                          │ _LIST     │       │
                          └───────────┘  ┌────┴──────┐
                                         │ ES + Redis│
                                         │ Provider  │
                                         │ State     │
                                         └───────────┘
```

---

## 三、两条链路对比与总结

### 对比维度

| 维度 | 抢券异步落库 | Canal多监听者 |
|------|-----------|-----------|
| **事件源** | 业务方法调用（CouponServiceImpl.seizeCoupon）| 数据库变更（MySQL Binlog） |
| **观察者数量** | 1个（SeizeCouponListener） | 4个（Serve/Dispatch/Provider/History） |
| **交换机类型** | Direct（精确路由） | Topic（可以支持模糊匹配） |
| **处理粒度** | 单条消息处理 | 批量消息处理 |
| **可靠性** | 完整：重试+死信+补偿 | 基础：重试+延迟 |
| **消息确认** | ACK/NACK模式 | Auto模式（Spring自动） |
| **顺序保证** | 通过seizeSeq序列号 | concurrency=1保证队列级顺序 |

### 设计模式总结

#### 1. 观察者模式

```
事件发布者（CouponServiceImpl / Canal）
  ↓ (发布事件)
消息中间件（RabbitMQ）
  ↓ (路由)
观察者（SeizeCouponListener / 4个SyncHandler）
  ↓ (异步处理)
更新各自的业务状态
```

#### 2. 模板方法模式

```
AbstractCanalRabbitMqMsgListener（模板类）
  ├─ parseMsg()              [模板方法]
  ├─ singleHandle()          [内部实现]
  ├─ batchHandle()           [内部实现]
  ├─ abstract batchSave()    [由子类实现]
  └─ abstract batchDelete()  [由子类实现]

子类（ServeCanalDataSyncHandler等）
  ├─ 实现 batchSave()        [同步到ES/Redis/DB]
  └─ 实现 batchDelete()      [清理数据]
```

#### 3. 发布-订阅模式

```
发布端只关心"发出去"
  ↓
订阅端各自关心"接到后怎么处理"
  ↓
多个订阅端彼此独立，互不耦合
```

### 核心设计优势

| 优势 | 体现 |
|------|------|
| **解耦** | 发布者不需知道观察者的存在和处理逻辑 |
| **异步** | 主流程快速返回，后续处理异步化 |
| **可扩展** | 新增观察者只需继承+实现，不改发布者 |
| **容错** | 重试、死信、补偿等完整的可靠性机制 |
| **性能** | 关键路径优先，附带操作可以慢一点 |

### 实战应用建议

**什么时候用抢券链路的设计？**
- 主流程有严格的SLA要求（必须快）
- 后续操作可以异步且允许短时间延迟
- 单个观察者处理即可

**什么时候用Canal链路的设计？**
- 数据需要多端同步（ES、Redis、不同库）
- 多个业务模块都关心这个数据变更
- 需要以数据库变更作为事件源（不改业务代码）

---

## 四、实现检查清单

### 抢券链路检查项

- [ ] 发送消息前检查Redis Lua脚本的原子性
- [ ] 消息携带足够的幂等控制信息（userId + activityId + seizeSeq）
- [ ] 监听器做严格的消息校验（空值、非法值、脏数据）
- [ ] 处理器实现幂等控制（count >= seizeSeq）
- [ ] 处理器实现顺序保护（count + 1 < seizeSeq）
- [ ] 异常时throw（触发重试），不直接吞掉
- [ ] 配置完整的失败补偿链路

### Canal链路检查项

- [ ] AbstractCanalRabbitMqMsgListener是否正确继承
- [ ] 泛型参数<T>是否指定（用于反射获取类型）
- [ ] batchSave()和batchDelete()是否实现
- [ ] 目标存储（ES、Redis、DB）是否正确初始化
- [ ] concurrency=1是否设置（保证处理顺序）
- [ ] routingKey命名是否符合约定
- [ ] 异常时是否throw（触发MQ重试）

---

