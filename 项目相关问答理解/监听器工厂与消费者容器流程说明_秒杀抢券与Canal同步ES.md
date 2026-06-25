# 监听器工厂与消费者容器流程说明：秒杀抢券与 Canal 同步 ES

这份文档只说明本项目中的两条 MQ 消费链路：

1. 秒杀抢券
2. Canal 同步 ES

目标是回答四个问题：

1. 监听器工厂是怎么创建的
2. 消费者容器是怎么被创建出来的
3. 创建出来的消费者容器是怎么使用的
4. 在秒杀抢券和 Canal 同步 ES 场景中，这套机制是如何落地的

说明：

- 本文不使用 mermaid 图
- 只结合本项目代码说明
- 每个关键步骤都附上代码和解释

---

## 1. 先说结论

在本项目中，**你并不会手动 `new` 一个消费者容器**。  
你真正做的事情是：

1. 提供一个统一的监听器工厂 `SimpleRabbitListenerContainerFactory`
2. 编写 `@RabbitListener` 监听方法
3. Spring 启动时扫描这些监听方法
4. Spring 使用监听器工厂为每个监听方法自动创建对应的消费者容器
5. 消费者容器启动后，负责连接 MQ、监听队列、拉取消息、调用业务方法，并根据结果 ACK 或重试

所以：

- **监听器工厂**负责“统一创建规则”
- **消费者容器**负责“真正运行消费”
- **业务类**只需要写 `@RabbitListener` 和业务逻辑

---

## 2. 监听器工厂是怎么创建的

### 2.1 监听器工厂配置类

本项目统一的 RabbitMQ 配置类在这里：

```java
@Configuration
@ConditionalOnProperty(prefix = "rabbit-mq", name = "enable", havingValue = "true")
@Import({RabbitClient.class, FailMsgDaoImpl.class})
@EnableConfigurationProperties({RabbitmqProperties.class})
@Slf4j
public class RabbitMqConfiguration implements ApplicationContextAware {
```

代码出处：

- `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/config/RabbitMqConfiguration.java`

代码解释：

- `@Configuration`：这是一个 Spring 配置类
- `@ConditionalOnProperty(...)`：只有配置了 `rabbit-mq.enable=true` 时，这个配置类才生效
- `@EnableConfigurationProperties(...)`：把你项目自己的 `RabbitmqProperties` 配置类交给 Spring 管理

这意味着，只有服务启用了 RabbitMQ，这套监听器工厂和错误恢复链路才会被装配。

---

### 2.2 监听器工厂本体

监听器工厂方法如下：

```java
@Bean("defaultContainerFactory")
@Primary
public SimpleRabbitListenerContainerFactory containerFactory(
        SimpleRabbitListenerContainerFactoryConfigurer configurer,
        ConnectionFactory connectionFactory,
        RabbitmqProperties rabbitmqProperties) {

    SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
    factory.setConcurrentConsumers(DEFAULT_CONCURRENT);
    factory.setMaxConcurrentConsumers(DEFAULT_CONCURRENT);
    configurer.configure(factory, connectionFactory);

    RabbitAdmin rabbitAdmin = new RabbitAdmin(connectionFactory);
    Exchange errorExchange = ExchangeBuilder.topicExchange(rabbitmqProperties.getError().getExchange())
            .durable(true).build();
    rabbitAdmin.declareExchange(errorExchange);

    Queue errorQueue = new Queue(rabbitmqProperties.getError().getQueue());
    rabbitAdmin.declareQueue(errorQueue);

    Binding binding = BindingBuilder.bind(errorQueue)
            .to(errorExchange)
            .with(rabbitmqProperties.getError().getRoutingKey()).noargs();
    rabbitAdmin.declareBinding(binding);

    return factory;
}
```

代码出处：

- `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/config/RabbitMqConfiguration.java`

代码解释：

- `SimpleRabbitListenerContainerFactory factory = new ...`：先创建一个空的监听器工厂对象
- `setConcurrentConsumers(...)`：设置默认消费者并发数
- `setMaxConcurrentConsumers(...)`：设置最大并发数
- `configurer.configure(factory, connectionFactory)`：把 Spring Boot 默认 Rabbit 监听参数灌进工厂
- `RabbitAdmin ... declareExchange/Queue/Binding`：顺手把错误队列基础设施也声明出来

这个工厂的本质作用是：

> 给后续所有 `@RabbitListener` 创建消费者容器时，提供统一的连接、ACK、重试和并发规则。

---

### 2.3 工厂依赖的基础参数从哪里来

监听器工厂不是凭空工作的，它依赖以下基础参数。

#### 1. `ConnectionFactory`

`ConnectionFactory` 不是你手动创建的，而是 Spring Boot 根据 `spring.rabbitmq` 自动装配的。

共享配置如下：

```yaml
spring:
  rabbitmq:
    host: 192.168.101.68
    username: xzb
    password: xzb
    port: 5672
    virtual-host: /xzb
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true
    listener:
      simple:
        acknowledge-mode: auto
        retry:
          enabled: true
          max-attempts: 3
```

代码出处：

- `DEFAULT_GROUP/shared-rabbitmq.yaml`

代码解释：

- `host/username/password/port/virtual-host`：决定监听容器将来连接哪台 RabbitMQ
- `acknowledge-mode: auto`：决定监听方法成功后由容器自动 ACK
- `retry.enabled/max-attempts`：决定监听方法失败后的重试行为

#### 2. `SimpleRabbitListenerContainerFactoryConfigurer`

它来自 Spring Boot AMQP 自动装配。

作用是：

> 把 `spring.rabbitmq.listener.simple.*` 下的标准监听配置应用到你自己创建的 `factory` 上。

关键代码：

```java
configurer.configure(factory, connectionFactory);
```

它至少会把这些信息设置到工厂里：

- 使用哪个 RabbitMQ 连接工厂
- ACK 模式
- 重试相关参数
- Spring 默认的监听器标准能力

#### 3. `RabbitmqProperties`

这是你项目自己定义的配置类，不是 Spring Rabbit 自带的。

```java
@ConfigurationProperties(prefix = "rabbit-mq.recoverer")
public class RabbitmqProperties {

    private Error error = new Error();

    public static class Error {
        private String routingKey = "error.rounting-key";
        private String exchange = "error.exchange";
        private String queue = "error.queue";
        private List<String> whiteList = new ArrayList<>();
    }
}
```

代码出处：

- `jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/properties/RabbitmqProperties.java`

代码解释：

- 这不是给正常业务消费用的，而是给错误恢复和补偿队列用的
- 它给工厂方法提供了 `error.exchange`、`error.queue` 等参数

---

## 3. 消费者容器是怎么被创建出来的

### 3.1 不是你手动创建，而是 Spring 扫描 `@RabbitListener` 自动创建

在本项目中，只要你写了一个监听方法，例如：

```java
@RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
public void onMessage(String msgStr) {
    ...
}
```

或者：

```java
@RabbitListener(bindings = @QueueBinding(
        value = @Queue(name = "canal-mq-jzo2o-foundations"),
        exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
        key = "canal-mq-jzo2o-foundations"),
        concurrency = "1"
)
public void onMessage(Message message) throws Exception {
    ...
}
```

Spring 启动时会扫描这些 `@RabbitListener` 方法，并为每个方法创建一个对应的消费者容器。

也就是说，流程不是：

- 你自己 `new 容器`

而是：

- 你声明监听方法
- Spring 用监听器工厂帮你创建容器

---

### 3.2 消费者容器到底是什么

你可以把“消费者容器”理解成：

> 一个真实运行的 MQ 消费执行器。

这个容器内部负责：

1. 使用 `ConnectionFactory` 建立 RabbitMQ 连接
2. 创建 channel
3. 订阅指定队列
4. 启动消费者线程
5. 拉取消息
6. 调用你的监听方法
7. 根据结果决定 ACK、重试或后续恢复

所以容器不是一个普通 POJO，也不是你写的业务类，而是：

> Spring 基于监听器工厂和 `@RabbitListener` 元数据动态创建出来的运行时消费组件。

---

## 4. 秒杀抢券：从监听器工厂到消费者容器再到业务执行的完整流程

---

### 4.1 第一步：先定义好抢券的 MQ 资源

在抢券场景中，交换机、队列、路由关系不是直接写在 `@RabbitListener` 上，而是先单独配置在 `RabbitMQConfig` 中。

```java
public static final String MARKET_EXCHANGE = "market.exchange";
public static final String COUPON_SEIZE_QUEUE = "coupon.seize.queue";
public static final String COUPON_SEIZE_KEY = "coupon.seize.key";
```

```java
@Bean(COUPON_SEIZE_QUEUE)
public Queue couponSeizeQueue() {
    return QueueBuilder.durable(COUPON_SEIZE_QUEUE)
            .deadLetterExchange(DLX_EXCHANGE)
            .deadLetterRoutingKey(DLQ_ROUTING_KEY)
            .build();
}
```

```java
@Bean
public Binding bindCouponSeizeQueue(@Qualifier(MARKET_EXCHANGE) Exchange exchange,
                                    @Qualifier(COUPON_SEIZE_QUEUE) Queue queue) {
    return BindingBuilder.bind(queue).to(exchange).with(COUPON_SEIZE_KEY).noargs();
}
```

代码出处：

- `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RabbitMQConfig.java`

代码解释：

- `market.exchange`：抢券业务交换机
- `coupon.seize.queue`：抢券消费者监听的队列
- `coupon.seize.key`：消息投递到该队列的路由键
- 这一步相当于先把“抢券消息通道”铺好

---

### 4.2 第二步：写抢券监听器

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

        // 这里是真正业务处理入口
        seizeCouponSyncProcessHandler.singleProcess(syncMessage);
        log.info("seize coupon message processed: userId={}, activityId={}, seizeSeq={}",
                message.getUserId(), message.getActivityId(), message.getSeizeSeq());
    }
}
```

代码出处：

- `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java`

代码解释：

- `@Component`：交给 Spring 管理
- `@RabbitListener(...)`：声明这是一个 MQ 消费入口
- 参数是 `String msgStr`：容器把消息体交给该方法
- 业务处理最终交给 `SeizeCouponSyncProcessHandler`

---

### 4.3 第三步：Spring 为这个监听方法创建消费者容器

当 Spring 启动时扫描到：

```java
@RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
```

就会做这些事：

1. 找到监听器工厂 `defaultContainerFactory`
2. 用工厂创建一个监听 `coupon.seize.queue` 的消费者容器
3. 把该监听方法 `onMessage(String msgStr)` 注册到容器里
4. 启动容器
5. 容器开始监听 `coupon.seize.queue`

你可以理解为：

- `SeizeCouponListener` 是“业务回调对象”
- 消费者容器是“执行引擎”
- 容器收到消息后，会反向调用这个业务方法

---

### 4.4 第四步：消费者容器收到消息后如何使用

抢券消息到来后，容器会按以下顺序工作：

#### 第 1 步：从 `coupon.seize.queue` 拉到消息

这是由容器完成的，不是业务代码手写轮询。

#### 第 2 步：调用监听方法

```java
public void onMessage(String msgStr) {
```

说明：

- 容器已经帮你拿到了消息体
- 这里的 `msgStr` 就是当前抢券消息内容

#### 第 3 步：解析并校验消息

```java
SeizeCouponMqMessage message = parseMessage(msgStr);
```

如果这里解析失败，会抛出：

```java
throw new AmqpRejectAndDontRequeueException("invalid seize coupon json payload");
```

这类异常表示：

- 这是脏消息
- 不适合再反复重试

#### 第 4 步：调用抢券业务处理器

```java
seizeCouponSyncProcessHandler.singleProcess(syncMessage);
```

真正业务逻辑在：

```java
@Override
@Transactional(rollbackFor = Exception.class)
public void singleProcess(SyncMessage<Object> singleData) {
    ...

    long count = couponService.lambdaQuery()
            .eq(Coupon::getActivityId, activityId)
            .eq(Coupon::getUserId, userId)
            .count();

    if (count >= seizeSeq) {
        return;
    }

    if (count + 1 < seizeSeq) {
        throw new CommonException("seize coupon sequence gap detected...");
    }

    boolean saved = couponService.save(coupon);
    if (!saved) {
        throw new CommonException("save coupon failed");
    }

    activityService.deductStock(activityId);
}
```

代码出处：

- `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java`

代码解释：

- `@Transactional`：整个抢券落库过程放在事务里
- `count >= seizeSeq`：已经处理过的重复消息直接忽略
- `count + 1 < seizeSeq`：发生顺序缺口，抛异常让容器重试
- 保存券失败时抛异常，当前消息不会被容器确认

#### 第 5 步：容器决定 ACK 还是重试

项目配置了：

```yaml
acknowledge-mode: auto
retry:
  enabled: true
  max-attempts: 3
```

所以：

- `singleProcess(...)` 正常执行完 -> 容器自动 ACK
- `singleProcess(...)` 抛异常 -> 容器不 ACK，而是按重试策略处理

因此，抢券场景里消费者容器的作用不是“跑一段线程”这么简单，而是：

> 负责消费消息、调用业务、感知执行结果，并把 ACK/重试逻辑统一托管起来。

---

## 5. Canal 同步 ES：从监听器工厂到消费者容器再到业务执行的完整流程

---

### 5.1 第一步：直接在监听注解里声明绑定关系

Canal -> ES 场景和抢券不同，它没有先单独写一个业务 MQ 配置类，而是直接把绑定关系写在 `@RabbitListener` 里：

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

- 监听队列：`canal-mq-jzo2o-foundations`
- 交换机：`exchange.canal-jzo2o`
- 路由键：`canal-mq-jzo2o-foundations`
- `concurrency = "1"`：这个监听器要求单线程消费

这说明：

- 抢券场景是“资源单独定义，监听器只订阅现成队列”
- Canal 场景是“监听器注解里把资源绑定关系一起写出来”

---

### 5.2 第二步：Spring 仍然用监听器工厂创建消费者容器

虽然 Canal 这里没有单独 MQ 配置类，但流程本质没变。

Spring 启动时扫描到这个监听方法后，会：

1. 找到监听器工厂
2. 用工厂创建一个消费者容器
3. 把这个监听器的元数据塞进去：
   - 队列名
   - 交换机名
   - 路由键
   - 并发参数 `concurrency = "1"`
4. 启动这个容器

这里有一个细节：

- 工厂默认并发数是 `10`
- 但当前监听器显式写了 `concurrency = "1"`

所以在这个场景中，监听器级别配置覆盖了工厂默认值。

这也是为什么 Canal 同步类消费者通常更强调单线程、顺序消费。

---

### 5.3 第三步：消费者容器收到消息后怎么使用

Canal 场景中，消费者容器拿到的是原始 `Message`：

```java
public void onMessage(Message message) throws Exception {
    parseMsg(message);
}
```

说明：

- 这里不像抢券那样直接收业务字符串
- 需要先自己解析 MQ 消息内容

父类 `AbstractCanalRabbitMqMsgListener` 负责统一解析：

```java
public void parseMsg(Message message) throws Exception {

    try {
        CanalMqInfo canalMqInfo = JsonUtils.toBean(new String(message.getBody()), CanalMqInfo.class);

        if (CollUtils.isEmpty(canalMqInfo.getData()) || !(OperateType.canHandle(canalMqInfo.getType()))) {
            return;
        }

        if (canalMqInfo.getData().size() > 1) {
            batchHandle(canalMqInfo);
        } else {
            singleHandle(canalMqInfo);
        }
    } catch (Exception e) {
        Thread.sleep(1000);
        throw new RuntimeException(e);
    }
}
```

代码出处：

- `jzo2o/jzo2o-framework/jzo2o-canal-sync/src/main/java/com/jzo2o/canal/listeners/AbstractCanalRabbitMqMsgListener.java`

代码解释：

- 把原始 MQ 消息反序列化成 Canal 数据结构
- 判断是否是要处理的变更类型
- 再分发到单条处理或批量处理
- 只要出现异常，就继续向外抛，让容器进入重试

---

### 5.4 第四步：子类完成 ES 同步

ES 同步逻辑在子类中：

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
- `batchDelete(...)`：把 ES 中旧数据删掉
- 失败时继续抛异常

这意味着：

- 容器不是只负责“收消息”
- 它还负责感知 ES 同步成功还是失败
- 再根据结果决定 ACK 或重试

---

## 6. 抢券和 Canal -> ES 两条链路的核心区别

### 6.1 资源声明方式不同

#### 抢券

- 队列/交换机/路由关系在配置类 `RabbitMQConfig` 里单独声明
- `@RabbitListener` 只监听现成队列

#### Canal -> ES

- 队列/交换机/路由关系直接写在 `@RabbitListener(bindings = ...)` 里

---

### 6.2 监听方法参数不同

#### 抢券

```java
public void onMessage(String msgStr)
```

说明：

- 更偏业务消息消费
- 容器已经把消息体转成字符串交给你

#### Canal -> ES

```java
public void onMessage(Message message)
```

说明：

- 更偏底层同步消息处理
- 需要自己从原始 `Message` 中反序列化和解析

---

### 6.3 并发控制策略不同

#### 抢券

```java
@RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
```

没有显式写 `concurrency`，更依赖工厂默认并发配置。

#### Canal -> ES

```java
concurrency = "1"
```

显式要求单线程消费，避免同步链路出现更多乱序覆盖问题。

---

## 7. 你如果还要“再创建一个新的消费者”，在项目里该怎么做

按当前项目风格，一般有两种方式。

### 方式一：像秒杀抢券一样

适合业务比较正式、要单独管理交换机、队列、死信队列等资源。

步骤：

1. 单独写一个 MQ 配置类，定义：
   - Exchange
   - Queue
   - Binding
2. 写一个 `@Component`
3. 在方法上加：

```java
@RabbitListener(queues = "你的队列名")
public void onMessage(String msg) {
    ...
}
```

### 方式二：像 Canal -> ES 一样

适合同步类场景，直接在注解里写完整绑定关系。

```java
@Component
public class XxxListener {

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "xxx"),
            exchange = @Exchange(name = "xxx", type = ExchangeTypes.TOPIC),
            key = "xxx"),
            concurrency = "1"
    )
    public void onMessage(Message message) {
        ...
    }
}
```

无论哪一种方式，最终都不是你手动创建消费者容器，而是：

- Spring 扫描监听器
- 用监听器工厂创建容器
- 容器启动后自动消费

---

## 8. 最终总结

在本项目中，监听器工厂 `SimpleRabbitListenerContainerFactory` 是 RabbitMQ 消费者的统一创建入口。它在 `RabbitMqConfiguration` 中被定义出来，负责统一承接 Spring Boot 自动装配的 RabbitMQ 连接、ACK 模式和重试策略，并作为后续创建消费者容器的模板。

当 Spring 启动扫描到 `@RabbitListener` 方法后，并不会让业务类自己去建立连接、创建线程或订阅队列，而是通过监听器工厂自动为每个监听方法生成一个对应的消费者容器。消费者容器启动后，负责连接 MQ、监听队列、拉取消息、调用业务方法，并根据执行结果决定自动 ACK、重试或后续恢复。

对于秒杀抢券场景，项目先通过 `RabbitMQConfig` 单独定义交换机、队列和绑定关系，再由 `SeizeCouponListener` 监听现成队列，容器收到消息后调用 `onMessage()`，再进入 `SeizeCouponSyncProcessHandler.singleProcess()` 完成幂等校验和落库。  
对于 Canal 同步 ES 场景，项目直接在 `@RabbitListener` 注解中声明队列、交换机和路由键绑定，同时通过 `concurrency = "1"` 控制单线程消费，容器收到消息后调用 `ServeCanalDataSyncHandler.onMessage()`，再由父类 `parseMsg()` 解析 Canal 数据，最终执行 `batchInsert()` 或 `batchDelete()` 完成 ES 同步。

因此，业务层真正需要写的只有监听方法和业务处理逻辑，而消费者容器的创建、运行、线程管理、连接管理、消费确认和重试机制，都由监听器工厂和 Spring 容器统一完成。

