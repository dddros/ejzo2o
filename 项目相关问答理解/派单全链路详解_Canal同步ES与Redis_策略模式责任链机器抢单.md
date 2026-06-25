# 派单全链路详解：Canal 同步 ES 与 Redis、策略模式 + 责任链、机器抢单

## 1. 问题背景

在项目里，自动派单不是“查一次数据库然后直接挑一个人”这么简单，而是一条完整的异步链路：

1. 使用 Canal + MQ 将服务提供者信息同步到 Elasticsearch，形成可检索的服务提供者池。
2. 使用 Canal + MQ 将待派单订单同步到 Redis，形成派单池。
3. 定时任务从 Redis 派单池中扫描待处理订单。
4. 每个订单交给线程池中的一个线程执行派单逻辑。
5. 派单线程根据订单的服务地址、服务项目、服务时间等条件，从 Elasticsearch 中筛选候选服务提供者。
6. 如果候选人不止一个，则根据当前城市配置的派单策略，使用策略模式 + 责任链模式逐层过滤。
7. 最终选出一个服务提供者后，调用抢单接口进行机器抢单，完成订单与服务提供者的撮合。

这篇文档的目标是把这条链路结合项目代码完整讲清楚，尤其说明下面几个问题：

- 服务提供者为什么要同步到 Elasticsearch
- 派单订单为什么要同步到 Redis
- 定时任务和线程池是如何驱动派单的
- 派单策略为什么使用策略模式
- 多规则过滤为什么使用责任链模式
- 距离优先策略在项目里是如何真实落地的

---

## 2. 整体时序图

```text
MySQL 业务表
  ├─ 服务提供者同步表 / 服务人员状态表
  └─ orders_dispatch 派单表
        │
        ▼
Canal 监听 binlog
        │
        ▼
RabbitMQ
  ├─ canal-mq-jzo2o-orders-provider
  └─ canal-mq-jzo2o-orders-dispatch
        │
        ├──────────────────────────────────────┐
        ▼                                      ▼
ServeProviderStateSyncHandler           OrdersDispatchSyncHandler
  ├─ 同步 serve_provider_info 到 ES      └─ 同步待派单订单到 Redis ZSet
  └─ 同步服务状态到 Redis
                                                │
                                                ▼
                                      Redis 派单池 DISPATCH_LIST
                                                │
                                                ▼
                                     DispatchJobHandler 定时扫描
                                                │
                                                ▼
                                   线程池并发调用 ordersDispatchService.dispatch(id)
                                                │
                                                ▼
                                  OrdersDispatchServiceImpl.searchDispatchInfo(...)
                                                │
                                                ▼
                               Elasticsearch 按条件筛选候选服务提供者
                                                │
                                                ▼
                      策略模式选择派单策略 + 责任链模式逐层过滤候选人
                                                │
                                                ▼
                                  ordersSeizeApi.machineSeize(...)
                                                │
                                                ▼
                                      订单与服务提供者撮合成功
```

---

## 3. 第一步：Canal + MQ 同步服务提供者信息到 Elasticsearch

### 3.1 为什么这一步必须放到 ES

自动派单要按下面这些条件快速过滤服务提供者：

- 城市是否一致
- 服务项目是否匹配
- 接单开关是否开启
- 当前状态是否正常
- 服务时间是否冲突
- 与用户下单地址的距离是否在服务范围内

尤其是“按经纬度计算距离”和“按距离排序”，天然适合 Elasticsearch 的地理位置检索能力。如果每次派单都在 MySQL 做这些过滤和排序，代价会非常高，所以项目把派单检索池放在 ES 中。

### 3.2 代码入口：服务提供者状态同步监听器

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/handler/ServeProviderStateSyncHandler.java`

**类：**
`com.jzo2o.orders.dispatch.handler.ServeProviderStateSyncHandler`

```java
@Component
public class ServeProviderStateSyncHandler extends AbstractCanalRabbitMqMsgListener<ServeProviderSync> {

    @Resource
    private ElasticSearchTemplate elasticSearchTemplate;

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-orders-provider"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-orders-provider"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message); // 解析 Canal 投递到 MQ 的消息
    }

    @Override
    public void batchSave(List<ServeProviderSync> data) {
        // 1. 把 Canal 同步对象转成派单检索对象
        List<ServeProviderInfo> serveProviderInfos = BeanUtils.copyToList(data, ServeProviderInfo.class);

        // 2. 批量写入 / 更新 ES 索引 serve_provider_info
        elasticSearchTemplate.opsForDoc().batchUpsert("serve_provider_info", serveProviderInfos);
    }
}
```

### 3.3 ES 中的服务提供者结构

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-base/src/main/java/com/jzo2o/orders/base/model/domain/ServeProviderInfo.java`

**类：**
`com.jzo2o.orders.base.model.domain.ServeProviderInfo`

```java
@Data
public class ServeProviderInfo {
    private Long id;                    // 服务人员或机构 id
    private Integer serveProviderType;  // 2: 服务人员，3: 机构
    private List<Long> serveItemIds;    // 可服务项目列表
    private Location location;          // 经纬度位置
    private String cityCode;            // 城市编码
    private Integer pickUp;             // 接单开关，1 表示开启接单
    private Double evaluationScore;     // 评分
    private List<Integer> serveTimes;   // 已占用服务时间
    private Integer settingStatus;      // 是否完成接单配置
    private Integer acceptanceNum;      // 当前接单数
    private Integer status;             // 状态，0 正常，1 冻结
}
```

### 3.4 索引名常量

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-base/src/main/java/com/jzo2o/orders/base/constants/EsIndexConstants.java`

```java
public class EsIndexConstants {
    public static final String SERVER_PROVIDER_INFO = "serve_provider_info";
}
```

### 3.5 这一步做完之后得到了什么

服务提供者的关键派单属性被整理进 ES，后续派单线程就不需要再去多个表做联表、算距离、手动排序，而是直接对 `serve_provider_info` 做一次检索即可。

---

## 4. 第二步：Canal + MQ 同步待派单订单到 Redis 派单池

### 4.1 为什么待派单订单不直接每次查库

自动派单是定时、多线程、反复执行的。如果每轮都去 MySQL 查“哪些订单待派单”，数据库压力会比较大，而且不方便控制“下一轮什么时候再派”。所以项目把待派单订单同步到 Redis 的 ZSet 中：

- `member`：派单单 id
- `score`：下次可执行派单的时间戳

这样就能：

- 按 score 快速找出“当前到时间可派”的订单
- 给订单延迟下一轮派单时间
- 避免频繁查库

### 4.2 代码入口：派单池同步监听器

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/handler/OrdersDispatchSyncHandler.java`

**类：**
`com.jzo2o.orders.dispatch.handler.OrdersDispatchSyncHandler`

```java
@Component
public class OrdersDispatchSyncHandler extends AbstractCanalRabbitMqMsgListener<OrdersDispatch> {

    @Resource
    private RedisTemplate redisTemplate;

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-orders-dispatch"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-orders-dispatch"),
            concurrency = "1"
    )
    public void onMessage(Message message) throws Exception {
        parseMsg(message); // 解析 Canal 发来的订单派单消息
    }

    @Override
    public void batchSave(List<OrdersDispatch> data) {
        // 1. 过滤出可参与自动派单的订单
        Set<ZSetOperations.TypedTuple> ordersDispatchIdTypedTupleSet = data.stream()
                .filter(ordersDispatch ->
                        ordersDispatch.getIsTransferManual() == 0
                        || DateUtils.now().compareTo(ordersDispatch.getServeStartTime()) < 0)
                // 2. 组装为 ZSet 元素：value=派单单id，score=当前时间
                .map(ordersDispatch ->
                        ZSetOperations.TypedTuple.of(ordersDispatch.getId(), DateUtils.getCurrentTime() * 1d))
                .collect(Collectors.toSet());

        // 3. 放入 Redis 派单池
        redisTemplate.opsForZSet().addIfAbsent(DISPATCH_LIST, ordersDispatchIdTypedTupleSet);
    }

    @Override
    public void batchDelete(List<Long> ids) {
        // 当派单单失效、完成、取消时，从派单池移除
        redisTemplate.opsForZSet().remove(DISPATCH_LIST, ids);
    }
}
```

### 4.3 这里的过滤逻辑是什么意思

```java
.filter(ordersDispatch ->
    ordersDispatch.getIsTransferManual() == 0
    || DateUtils.now().compareTo(ordersDispatch.getServeStartTime()) < 0)
```

这段代码的含义可以理解为：

- 非人工转派的订单，允许进入自动派单池
- 或者还没到服务开始时间的订单，也可以进入池中等待自动派单

它的核心目的就是：只把“仍然可以继续自动派单”的单子放到 Redis 派单池里。

---

## 5. 第三步：定时任务从 Redis 派单池扫描订单，并交给线程池并发派单

### 5.1 代码入口：定时派单任务

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/handler/DispatchJobHandler.java`

**类：**
`com.jzo2o.orders.dispatch.handler.DispatchJobHandler`

```java
@Component
public class DispatchJobHandler {

    @Resource
    private RedisTemplate redisTemplate;

    @Resource(name = "dispatchExecutor")
    private Executor dispatchExecutor; // 派单线程池

    @Resource
    private IOrdersDispatchService ordersDispatchService;

    @XxlJob("dispatch")
    public void dispatchDistributeJob(){
        while (true) {
            // 1. 从 Redis ZSet 中取出当前到时间可派单的订单
            Set<Long> ordersDispatchIds = redisTemplate.opsForZSet()
                    .rangeByScore(DISPATCH_LIST, 0, DateUtils.getCurrentTime(), 0, 100);

            if (CollUtils.isEmpty(ordersDispatchIds)) {
                return;
            }

            // 2. 每个订单交给线程池中的一个线程去执行
            for (Long ordersDispatchId : ordersDispatchIds) {
                dispatch(ordersDispatchId);
            }

            Thread.sleep(1000);
        }
    }

    @Lock(formatter = RedisConstants.RedisFormatter.JSONDISPATCHLIST, time = 180)
    public void dispatch(Long id) {
        dispatchExecutor.execute(() -> {
            ordersDispatchService.dispatch(id);
        });
    }
}
```

### 5.2 这一步的执行逻辑

这一层做的事情非常清晰：

1. 从 Redis 派单池中批量取出一批 `score <= 当前时间` 的订单
2. 这些订单表示“这一轮该派了”
3. 对每个订单提交一个线程池任务
4. 一个线程只负责一个订单的派单过程

这样做的好处是：

- Redis 做“可派订单调度”
- 线程池做“订单并发执行”
- 派单逻辑和调度逻辑解耦

### 5.3 为什么使用分布式锁

```java
@Lock(formatter = RedisConstants.RedisFormatter.JSONDISPATCHLIST, time = 180)
```

这层锁的作用是避免同一订单在短时间内被重复提交到线程池执行，防止并发重复派单。

---

## 6. 第四步：派单线程进入派单服务，先准备订单上下文

### 6.1 派单主入口

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

**类：**
`com.jzo2o.orders.dispatch.service.impl.OrdersDispatchServiceImpl`

```java
public void dispatch(Long id) {
    // 1. 查询派单单
    OrdersDispatch ordersDispatch = ordersDispatchService.getById(id);
    if (ordersDispatch == null) {
        // 如果派单单已经不存在，直接从 Redis 派单池中移除
        redisTemplate.opsForZSet().remove(DISPATCH_LIST, id);
        return;
    }

    // 2. 服务时间转成整数格式 yyyyMMddHH，用于后续匹配服务时间冲突
    int serveTime = ServeTimeUtils.getServeTimeInt(ordersDispatch.getServeStartTime());

    // 3. 查询当前城市的派单配置
    ConfigRegionInnerResDTO configRegionInnerResDTO =
            regionApi.findConfigRegionByCityCode(ordersDispatch.getCityCode());

    // 4. 根据城市配置拿到派单策略枚举
    DispatchStrategyEnum dispatchStrategyEnum =
            DispatchStrategyEnum.of(configRegionInnerResDTO.getDispatchStrategy());
}
```

### 6.2 这里准备了哪些关键数据

派单服务正式开始前，先准备三类上下文：

- 订单本身：服务项目、经纬度、城市等
- 服务时间：转成 `yyyyMMddHH`
- 城市派单策略：距离优先、评分优先、最少接单优先

这些数据是后续“查候选池”和“跑策略链”的输入。

---

## 7. 第五步：先更新下一轮派单时间，避免同一订单被频繁重复处理

在真正查询候选人之前，代码会先把该订单在 Redis 派单池中的 score 往后推迟一轮。

```java
ConfigRegionInnerResDTO configRegion =
        regionApi.findConfigRegionByCityCode(ordersDispatch.getCityCode());

redisTemplate.opsForZSet().incrementScore(
        DISPATCH_LIST, id, configRegion.getDispatchPerRoundInterval());
```

### 7.1 这一步的作用

如果这一轮派单失败，或者还没抢到，订单并不会马上再次被线程池捞起来执行，而是等到下一个派单周期再执行。这样可以：

- 避免热点订单被短时间内反复处理
- 给系统留出重试间隔
- 让派单节奏受城市配置控制

---

## 8. 第六步：根据订单信息到 Elasticsearch 中查候选服务提供者

这一部分是自动派单的“候选人召回阶段”。

### 8.1 检索方法

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

**方法：**
`searchDispatchInfo(...)`

```java
public List<ServeProviderDTO> searchDispatchInfo(String cityCode, long serveItemId,
                                                 double maxDistance, int serveTime,
                                                 DispatchStrategyEnum dispatchStrategyEnum,
                                                 Double lon, Double lat, int limit) {
    SearchRequest.Builder builder = new SearchRequest.Builder();

    builder.query(qb ->
            qb.bool(b -> {
                // 1. 服务时间不能冲突
                b.mustNot(mn -> mn.term(t -> t.field("serve_times").value(serveTime)));

                // 2. 必须开启接单
                b.must(m -> m.term(t -> t.field("pick_up").value(1)));

                // 3. 必须完成接单设置
                b.must(m -> m.term(t -> t.field("setting_status").value(1)));

                // 4. 城市必须匹配
                b.must(m -> m.term(t -> t.field("city_code").value(cityCode)));

                // 5. 服务项目必须匹配
                b.must(m -> m.term(t -> t.field("serve_item_ids").value(serveItemId)));

                // 6. 服务提供者状态必须正常
                b.must(m -> m.term(t -> t.field("status").value(0)));

                // 7. 位置必须在最大服务距离之内
                b.must(m -> m.geoDistance(geoDistance -> {
                    geoDistance.distance(maxDistance + "km");
                    geoDistance.field("location");
                    geoDistance.location(location ->
                            location.latlon(latlon -> latlon.lon(lon).lat(lat)));
                    return geoDistance;
                }));

                return b;
            }));

    // 8. 根据派单策略决定 ES 排序方式
    builder.sort(getSortOptions(dispatchStrategyEnum, lon, lat));

    // 9. 只返回派单需要的字段
    builder.source(s -> s.filter(ss -> ss.includes(INCLUDE_FIELD_NAMES)));

    // 10. 限制查询数量
    builder.size(30);

    // 11. 查询 ES 索引
    builder.index(SERVER_PROVIDER_INFO);

    SearchResponse<ServeProviderDTO> searchResponse =
            elasticSearchTemplate.opsForDoc().search(builder.build(), ServeProviderDTO.class);
}
```

### 8.2 这一步过滤掉了哪些人

经过 ES 基础条件过滤后，剩下的服务提供者都满足：

- 当前城市一致
- 可服务当前订单项目
- 当前打开接单开关
- 状态正常
- 已完成接单配置
- 当前服务时间不冲突
- 与用户服务地址距离在可接受范围内

所以责任链模式并不是从“所有服务人员”里开始选，而是从“已经符合派单基础条件的一批候选人”里再做精排。

---

## 9. 第七步：ES 根据策略先做第一层排序

### 9.1 排序策略代码

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

**方法：**
`getSortOptions(...)`

```java
private List<SortOptions> getSortOptions(DispatchStrategyEnum dispatchStrategyEnum,
                                         Double lon, Double lat) {
    List<SortOptions> sortOptions = new ArrayList<>();

    switch (dispatchStrategyEnum) {
        case DISTANCE:
            GeoLocation.Builder geoLocationBuilder = new GeoLocation.Builder();
            geoLocationBuilder.latlon(latlon -> latlon.lon(lon).lat(lat));

            sortOptions.add(SortOptions.of(fn -> fn.geoDistance(geoDistance -> {
                geoDistance.field("location");
                geoDistance.location(CollUtils.singletonList(geoLocationBuilder.build()));
                geoDistance.distanceType(GeoDistanceType.Arc);
                geoDistance.unit(DistanceUnit.Kilometers);
                geoDistance.order(SortOrder.Asc); // 距离升序，越近越靠前
                return geoDistance;
            })));
            break;

        case EVELUATION_SCORE:
            sortOptions.add(SortOptions.of(fn -> fn.field(field -> {
                field.field("evaluation_score");
                field.missing(5);
                field.order(SortOrder.Desc); // 评分降序，越高越靠前
                return field;
            })));
            break;

        case LEAST_ACCEPT_ORDER:
            sortOptions.add(SortOptions.of(fn -> fn.field(field -> {
                field.field("acceptance_num");
                field.order(SortOrder.Asc); // 接单数升序，越少越靠前
                field.missing(0);
                return field;
            })));
    }
    return sortOptions;
}
```

### 9.2 距离优先时，ES 返回的距离值如何落到 DTO 中

当策略是距离优先时，ES 不仅帮我们排序，还把排序值带回来了。项目会把这个距离值写入 `ServeProviderDTO.acceptanceDistance`。

```java
if (DispatchStrategyEnum.DISTANCE.equals(dispatchStrategyEnum)) {
    return SearchResponseUtils.getResponse(searchResponse, (hit, source) -> {
        // ES 返回的距离排序值通常是小数，这里转为整数
        source.setAcceptanceDistance(NumberUtils.parseInt(CollUtils.getFirst(hit.sort())));

        // 接单数如果为空，则补成 0，避免后续规则比较空指针
        source.setAcceptanceNum(ObjectUtils.isNull(source.getAcceptanceNum()) ? 0 : source.getAcceptanceNum());
    });
}
```

### 9.3 为什么还要责任链，ES 不是已经排好序了吗

这是很多人第一次看这段代码时最容易疑惑的地方。

答案是：**ES 排序只负责先把候选人按某一个维度排好，但业务规则要求的是“相同优先级继续比下一条规则”**。

例如距离优先策略不是简单地“取 ES 第一个”：

- 先比距离
- 如果最近距离相同，再比接单数
- 如果接单数还相同，再随机

所以 ES 只完成了“按第一优先级粗排序”，真正的“并列继续比第二规则”是责任链来做的。

---

## 10. 第八步：策略模式负责选择当前派单策略

### 10.1 为什么要用策略模式

项目中有三种派单策略：

- 距离优先
- 评分优先
- 最少接单优先

如果不用策略模式，所有逻辑都堆在一个 `if-else` 里，代码会越来越难维护。使用策略模式后：

- 每种策略一个独立类
- 每种策略只关心自己如何组装规则
- 入口只需要根据枚举拿到对应策略即可

### 10.2 策略接口

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/IDispatchStrategy.java`

```java
public interface IDispatchStrategy {
    // 从候选服务提供者中选出优先级最高的一个
    ServeProviderDTO getPrecedenceServeProvider(List<ServeProviderDTO> serveProviderDTOS);
}
```

### 10.3 策略管理器

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/DispatchStrategyManagerImpl.java`

```java
@Component
public class DispatchStrategyManagerImpl implements IDispatchStrategyManager {
    private static final Map<DispatchStrategyEnum, IDispatchStrategy> DISPATCH_STRATEGY_MAP = new HashMap<>(8);

    @Override
    public void put(DispatchStrategyEnum dispatchStrategyEnum, IDispatchStrategy dispatchStrategy) {
        DISPATCH_STRATEGY_MAP.put(dispatchStrategyEnum, dispatchStrategy);
    }

    @Override
    public IDispatchStrategy get(DispatchStrategyEnum dispatchStrategyEnum) {
        return DISPATCH_STRATEGY_MAP.get(dispatchStrategyEnum);
    }
}
```

### 10.4 策略自动注册

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/plugins/DispatchStrategyBeanPostProcessor.java`

```java
@Component
public class DispatchStrategyBeanPostProcessor implements BeanPostProcessor {

    private final IDispatchStrategyManager dispatchStrategyManager;

    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) {
        if(bean instanceof IDispatchStrategy) {
            // 读取策略类上的注解
            DispatchStrategy dispatchStrategy = bean.getClass().getAnnotation(DispatchStrategy.class);

            // 把策略注册到策略管理器
            dispatchStrategyManager.put(ArrayUtil.get(dispatchStrategy.value(), 0), (IDispatchStrategy) bean);
        }
        return BeanPostProcessor.super.postProcessBeforeInitialization(bean, beanName);
    }
}
```

### 10.5 派单时如何获取策略

```java
IDispatchStrategy dispatchStrategy = dispatchStrategyManager.get(dispatchStrategyEnum);
ServeProviderDTO serveProvider = dispatchStrategy.getPrecedenceServeProvider(serveProvidersOfServe);
```

这就完成了“根据城市配置动态切换派单策略”的能力。

---

## 11. 第九步：责任链模式负责对候选服务提供者逐层匹配规则

### 11.1 为什么要用责任链模式

派单规则有明显的“层层递进”特征：

- 第一条规则先过滤一轮
- 如果过滤后还剩多人，再用第二条规则继续过滤
- 如果还有并列，再用第三条处理

这正是责任链模式非常适合的场景。

### 11.2 责任链接口

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/IDispatchRule.java`

```java
public interface IDispatchRule {
    // 根据当前规则过滤候选服务提供者
    List<ServeProviderDTO> filter(List<ServeProviderDTO> serveProviderDTOS);

    // 获取下一条规则
    IDispatchRule next();
}
```

### 11.3 责任链抽象父类

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/AbstractIDispatchRule.java`

```java
public abstract class AbstractIDispatchRule implements IDispatchRule {
    private IDispatchRule next; // 下一条规则

    public AbstractIDispatchRule(IDispatchRule next) {
        this.next = next;
    }

    public abstract List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS);

    @Override
    public List<ServeProviderDTO> filter(List<ServeProviderDTO> serveProviderDTOS) {
        // 1. 当前规则先执行过滤
        List<ServeProviderDTO> result = this.doFilter(serveProviderDTOS);

        // 2. 如果过滤后还剩多个，并且存在下一条规则，则继续交给下一条规则处理
        if(CollUtils.size(result) > 1 && next != null) {
            return next.filter(result);
        } else {
            // 3. 否则直接返回当前结果
            return result;
        }
    }
}
```

这段代码就是整个责任链的核心。

---

## 12. 第十步：距离优先策略如何组装责任链

### 12.1 距离优先策略定义

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/DistanceDispatchStrategyImpl.java`

**类：**
`com.jzo2o.orders.dispatch.strategys.impl.DistanceDispatchStrategyImpl`

```java
@Component("distanceDispatchStrategy")
@DispatchStrategy(DispatchStrategyEnum.DISTANCE)
public class DistanceDispatchStrategyImpl extends AbstractDispatchStrategyImpl {
    @Override
    protected IDispatchRule getRules() {
        // 第二条规则：接单数少优先
        IDispatchRule acceptNumDispatchRule = new AcceptNumDispatchRule(null);

        // 第一条规则：距离近优先
        IDispatchRule distanceDispatchRule = new DistanceDispatchRule(acceptNumDispatchRule);

        return distanceDispatchRule;
    }
}
```

### 12.2 这条责任链的真实含义

距离优先策略的规则顺序是：

```text
DistanceDispatchRule  -->  AcceptNumDispatchRule
   先比距离                 距离相同再比接单数
```

也就是说，项目里的业务含义并不是“距离最近的人直接中选”，而是：

1. 先把距离最近的一批人找出来
2. 如果这批人里有多个人距离一样
3. 再在这一批人里比较接单数
4. 接单数少的人优先
5. 如果接单数还一样，最后随机选一个

这和你的业务描述是完全对应的。

---

## 13. 第十一步：距离规则如何执行

### 13.1 距离规则代码

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/DistanceDispatchRule.java`

**类：**
`com.jzo2o.orders.dispatch.rules.impl.DistanceDispatchRule`

```java
public class DistanceDispatchRule extends AbstractIDispatchRule {

    public DistanceDispatchRule(IDispatchRule next) {
        super(next);
    }

    @Override
    public List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS) {
        // 1. 如果候选人数不到 2 个，就不用比较了
        if (CollUtils.size(originServeProviderDTOS) < 2) {
            return originServeProviderDTOS;
        }

        // 2. 按距离升序排序，距离越近优先级越高
        originServeProviderDTOS = originServeProviderDTOS.stream()
                .sorted(Comparator.comparing(ServeProviderDTO::getAcceptanceDistance))
                .collect(Collectors.toList());

        // 3. 取出排序后的第一个候选人，也就是当前距离最近的人
        ServeProviderDTO first = CollUtils.getFirst(originServeProviderDTOS);

        // 4. 只保留与第一名距离相同的候选人
        return originServeProviderDTOS.stream()
                .filter(origin ->
                        Comparator.comparing(ServeProviderDTO::getAcceptanceDistance)
                                .compare(origin, first) == 0)
                .collect(Collectors.toList());
    }
}
```

### 13.2 这段代码在业务上做了什么

假设 ES 召回了下面 4 个候选人：

| 服务提供者 | 距离 | 当前接单数 |
| --- | --- | --- |
| A | 3 | 5 |
| B | 3 | 2 |
| C | 5 | 1 |
| D | 6 | 0 |

执行 `DistanceDispatchRule` 后，只会保留：

- A
- B

因为它们是“距离最近且距离相同”的那一批。

后面的 C、D 虽然接单数更少，但由于第一优先级是距离，所以它们已经在这一层被淘汰了。

---

## 14. 第十二步：最少接单规则如何执行

### 14.1 接单数规则代码

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/AcceptNumDispatchRule.java`

**类：**
`com.jzo2o.orders.dispatch.rules.impl.AcceptNumDispatchRule`

```java
public class AcceptNumDispatchRule extends AbstractIDispatchRule {

    public AcceptNumDispatchRule(IDispatchRule next) {
        super(next);
    }

    @Override
    public List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS) {
        // 1. 如果只剩 1 个候选人，就不用再比较接单数
        if (CollUtils.size(originServeProviderDTOS) < 2) {
            return originServeProviderDTOS;
        }

        // 2. 按接单数升序排序，接单越少优先级越高
        originServeProviderDTOS = originServeProviderDTOS.stream()
                .sorted(Comparator.comparing(ServeProviderDTO::getAcceptanceNum))
                .collect(Collectors.toList());

        // 3. 取出接单数最少的人
        ServeProviderDTO first = CollUtils.getFirst(originServeProviderDTOS);

        // 4. 只保留与第一名接单数相同的候选人
        return originServeProviderDTOS.stream()
                .filter(origin ->
                        Comparator.comparing(ServeProviderDTO::getAcceptanceNum)
                                .compare(origin, first) == 0)
                .collect(Collectors.toList());
    }
}
```

### 14.2 这段代码在业务上做了什么

继续上面的例子，`DistanceDispatchRule` 后剩下：

| 服务提供者 | 距离 | 当前接单数 |
| --- | --- | --- |
| A | 3 | 5 |
| B | 3 | 2 |

执行 `AcceptNumDispatchRule` 后只剩：

- B

因为 B 的接单数更少，所以它成为最终优先服务提供者。

---

## 15. 第十三步：如果规则跑完仍然并列，系统如何处理

### 15.1 策略抽象类中的最终返回逻辑

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/AbstractDispatchStrategyImpl.java`

**类：**
`com.jzo2o.orders.dispatch.strategys.impl.AbstractDispatchStrategyImpl`

```java
public abstract class AbstractDispatchStrategyImpl implements IDispatchStrategy {
    private final IDispatchRule dispatchRule;

    public AbstractDispatchStrategyImpl() {
        this.dispatchRule = getRules();
        Objects.requireNonNull(this.dispatchRule);
    }

    @Override
    public ServeProviderDTO getPrecedenceServeProvider(List<ServeProviderDTO> serveProviderDTOS) {
        if (CollUtils.isEmpty(serveProviderDTOS)){
            return null;
        }

        // 1. 执行责任链，过滤出优先级最高的一组候选人
        serveProviderDTOS = dispatchRule.filter(serveProviderDTOS);

        // 2. 如果责任链跑完只剩 1 个候选人，直接返回
        if(CollUtils.size(serveProviderDTOS) == 1) {
            return serveProviderDTOS.get(0);
        }

        // 3. 如果仍然有多个完全并列的候选人，则随机选一个
        int randomIndex = (int) (Math.random() * serveProviderDTOS.size());
        return serveProviderDTOS.get(randomIndex);
    }
}
```

### 15.2 为什么最后要随机

如果已经比较完当前策略下的所有规则，仍然还有多个候选人完全并列，说明从业务规则角度无法再区分优先级。这时随机选择有两个意义：

- 保证系统总能选出一个人，不会卡死
- 避免完全固定落到同一个人身上，尽量保持一定公平性

---

## 16. 第十四步：另外两种策略在项目中的组装方式

虽然本文重点讲的是“距离优先策略”，但把另外两种策略也补上，会更完整。

### 16.1 评分优先策略

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/EvaluationScoreDispatchStrategyImpl.java`

```java
@Component("evaluationScoreDispatchStrategy")
@DispatchStrategy(DispatchStrategyEnum.EVELUATION_SCORE)
public class EvaluationScoreDispatchStrategyImpl extends AbstractDispatchStrategyImpl{
    @Override
    protected IDispatchRule getRules() {
        IDispatchRule acceptNumDispatchRule = new AcceptNumDispatchRule(null);
        IDispatchRule evaluationScoreDispatchRule = new EvaluationScoreDispatchRule(acceptNumDispatchRule);
        return evaluationScoreDispatchRule;
    }
}
```

对应责任链：

```text
EvaluationScoreDispatchRule --> AcceptNumDispatchRule
先比评分                        评分相同再比接单数
```

### 16.2 最少接单优先策略

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/LeastAcceptOrderDispatchStrategyImpl.java`

```java
@Component("leastAcceptOrderDispatchStrategy")
@DispatchStrategy(DispatchStrategyEnum.LEAST_ACCEPT_ORDER)
public class LeastAcceptOrderDispatchStrategyImpl extends AbstractDispatchStrategyImpl {
    @Override
    protected IDispatchRule getRules() {
        IDispatchRule evaluationDispatchRule = new EvaluationScoreDispatchRule(null);
        IDispatchRule acceptNumDispatchRule = new AcceptNumDispatchRule(evaluationDispatchRule);
        return acceptNumDispatchRule;
    }
}
```

对应责任链：

```text
AcceptNumDispatchRule --> EvaluationScoreDispatchRule
先比接单数               接单数相同再比评分
```

这也正好说明：**策略模式负责“怎么组装规则链”，责任链模式负责“按链路顺序逐条过滤”**。

---

## 17. 第十五步：调用抢单接口，完成最终撮合

当策略和责任链选出最终服务提供者后，系统会调用抢单接口，进入真正的机器抢单阶段。

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

```java
// 1. 根据策略枚举拿到当前策略
IDispatchStrategy dispatchStrategy = dispatchStrategyManager.get(dispatchStrategyEnum);

// 2. 按策略选出优先级最高的服务提供者
ServeProviderDTO serveProvider = dispatchStrategy.getPrecedenceServeProvider(serveProvidersOfServe);

// 3. 组装机器抢单请求
OrderSeizeReqDTO orderSeizeReqDTO = new OrderSeizeReqDTO();
orderSeizeReqDTO.setSeizeId(id);
orderSeizeReqDTO.setServeProviderId(serveProvider.getId());
orderSeizeReqDTO.setServeProviderType(serveProvider.getServeProviderType());

// 4. 调用抢单接口
ordersSeizeApi.machineSeize(orderSeizeReqDTO);
```

### 17.1 这一步意味着什么

前面的所有步骤，本质上都还处于“派单决策阶段”：

- 找候选人
- 排序
- 比规则
- 选最终人选

调用 `machineSeize(...)` 才意味着真正进入“撮合落地阶段”，即把订单正式派给该服务提供者。

---

## 18. 把 6 个步骤重新串起来

下面用项目视角，把整个流程重新压缩成一段可以直接讲给面试官或答辩老师的话。

### 18.1 全流程说明

在我们的项目里，自动派单采用的是“异步数据同步 + 定时调度 + 策略选择 + 责任链过滤 + 机器抢单”的整体方案。

首先，系统通过 Canal 监听 MySQL 的 binlog，再借助 RabbitMQ 把服务提供者的状态数据同步到 Elasticsearch 的 `serve_provider_info` 索引中，这样服务人员和机构的经纬度、服务项目、评分、接单状态、当前接单数等信息就会形成一个适合地理位置检索的服务提供者池。

同时，系统也会通过 Canal + MQ 把 `orders_dispatch` 表中的待派单订单同步到 Redis 的 ZSet 派单池 `DISPATCH_LIST` 中，其中 member 是派单单 id，score 是下次可执行派单时间。这样定时任务不需要反复查 MySQL，而是可以直接从 Redis 中高效扫描当前到时间可处理的订单。

然后，XXL-Job 定时任务 `DispatchJobHandler.dispatchDistributeJob()` 会周期性扫描 Redis 派单池，取出一批待处理订单，并交给线程池并发执行。线程池中的每个线程负责一个订单的派单过程。

在线程执行派单时，会进入 `OrdersDispatchServiceImpl.dispatch(id)`。这里先查询派单单信息，再结合城市配置获取当前城市采用的派单策略，例如距离优先、评分优先或最少接单优先。接着根据订单的服务地址经纬度、服务项目、服务时间等信息，到 Elasticsearch 的服务提供者池中筛选候选服务提供者。

Elasticsearch 先完成基础条件过滤，比如城市一致、服务项目匹配、接单开关开启、状态正常、服务时间不冲突、距离在服务范围内等。随后再根据当前策略进行第一层排序，例如距离优先策略下会按地理距离升序排序，并把 ES 返回的距离值写入 `ServeProviderDTO.acceptanceDistance`。

如果查出来的候选服务提供者不止一个，系统就会进入策略模式和责任链模式的配合阶段。策略模式负责根据当前策略枚举找到对应策略类，并由策略类组装当前使用的规则链。以距离优先策略为例，它会组装成 `DistanceDispatchRule -> AcceptNumDispatchRule`。责任链执行时，先由距离规则过滤出距离最近且距离相同的一批候选人；如果还不止一个，再由最少接单规则过滤出接单数最少的一批；如果最终仍然完全并列，则随机选出一个。

最后，系统把选中的服务提供者 id、类型以及派单单 id 组装成 `OrderSeizeReqDTO`，调用 `ordersSeizeApi.machineSeize(...)` 发起机器抢单，完成订单与服务提供者的撮合匹配。

---

## 19. 关键设计总结

### 19.1 为什么服务提供者数据进 ES

- 因为需要做地理位置检索和距离排序
- 因为要高效按多条件筛选候选人
- 因为派单读多写少，适合建立检索池

### 19.2 为什么订单进 Redis 派单池

- 因为需要高效调度“当前该派哪些单”
- 因为需要通过 score 控制下一轮派单时间
- 因为能减少数据库压力

### 19.3 为什么用线程池

- 因为一轮会有多个订单同时待派
- 因为一个订单的派单过程相对独立
- 因为并发处理能提升吞吐量

### 19.4 为什么用策略模式

- 因为存在多种派单策略
- 因为策略之间只是规则组装顺序不同
- 因为可以降低 if-else 的复杂度

### 19.5 为什么用责任链模式

- 因为规则具有明显的递进过滤关系
- 因为“某条规则过滤后若仍并列，则交给下一条规则”非常适合责任链
- 因为后续如果增加新规则，扩展成本较低

---

## 20. 一句话总结

你们项目的自动派单，本质上是：

**先通过 Canal + MQ 把“服务提供者池”同步到 Elasticsearch、把“待派订单池”同步到 Redis；再由定时任务 + 线程池驱动派单线程执行；线程基于订单条件从 ES 召回候选人；随后由策略模式决定当前策略、由责任链模式按规则层层过滤；最后调用机器抢单接口完成订单与服务提供者的撮合。**

---

## 21. 从用户下单到派单结束的完整主线

前面的内容重点讲了“派单服务内部怎么工作”，这一节从用户真正下单开始，把订单是怎么一步步进入派单池、再被责任链选人、最后机器抢单成功的过程完整串起来。

整体主线如下：

```text
用户提交下单请求
    ↓
OrdersCreateServiceImpl.place(...)
    ↓
校验地址、服务项、价格、优惠券
    ↓
保存 orders 主订单，初始状态为待支付
    ↓
用户支付成功，订单状态变为派单中
    ↓
订单进入分流逻辑 OrdersDiversionCommonServiceImpl.diversion(...)
    ↓
生成 orders_seize 抢单池记录
    ↓
如果距离服务开始时间小于城市分流间隔，则生成 orders_dispatch 待派单记录
    ↓
Canal 监听 orders_dispatch 的 binlog
    ↓
RabbitMQ 投递 canal-mq-jzo2o-orders-dispatch 消息
    ↓
OrdersDispatchSyncHandler 把待派单记录放入 Redis 的 DISPATCH_LIST
    ↓
XXL-Job 定时扫描 Redis 派单池
    ↓
线程池并发派单，每个线程处理一个订单
    ↓
从 ES 的 serve_provider_info 中筛选候选服务提供者
    ↓
策略模式选择派单策略，责任链模式逐层过滤候选人
    ↓
选出服务提供者
    ↓
调用 ordersSeizeApi.machineSeize(...)
    ↓
抢单服务执行机器抢单，成功后生成服务单
    ↓
删除 orders_dispatch / orders_seize 中的待处理记录
    ↓
派单结束
```

---

## 22. 用户下单阶段：先生成主订单

用户下单入口在订单管理模块。

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-manager/src/main/java/com/jzo2o/orders/manager/service/impl/OrdersCreateServiceImpl.java`

**类：**
`com.jzo2o.orders.manager.service.impl.OrdersCreateServiceImpl`

### 22.1 下单入口

```java
@Override
public PlaceOrderResDTO place(PlaceOrderReqDTO placeOrderReqDTO) {
    Long userId = UserContext.currentUserId();
    return owner.placeOrder(userId, placeOrderReqDTO);
}
```

这里先拿到当前登录用户 id，然后进入真正的下单方法 `placeOrder(...)`。

### 22.2 组装订单数据

```java
@Lock(formatter = "ORDERS:CREATE:LOCK:#{userId}:#{placeOrderReqDTO.serveId}",
        time = 30, waitTime = 1, unlock = false)
public PlaceOrderResDTO placeOrder(Long userId, PlaceOrderReqDTO placeOrderReqDTO) {
    // 1. 校验服务地址
    AddressBookResDTO detail = addressBookApi.detail(placeOrderReqDTO.getAddressBookId());
    if (detail == null) {
        throw new BadRequestException("预约地址异常，无法下单");
    }

    // 2. 校验服务是否可售
    ServeAggregationResDTO serveResDTO = serveApi.findById(placeOrderReqDTO.getServeId());
    if (serveResDTO == null || serveResDTO.getSaleStatus() != 2) {
        throw new BadRequestException("服务不可用");
    }

    // 3. 创建订单对象
    Orders orders = new Orders();
    orders.setId(generateOrderId());
    orders.setUserId(userId);
    orders.setServeId(placeOrderReqDTO.getServeId());
    orders.setServeItemId(serveResDTO.getServeItemId());
    orders.setServeItemName(serveResDTO.getServeItemName());
    orders.setServeTypeId(serveResDTO.getServeTypeId());
    orders.setServeTypeName(serveResDTO.getServeTypeName());

    // 4. 初始订单状态：待支付
    orders.setOrdersStatus(OrderStatusEnum.NO_PAY.getStatus());
    orders.setPayStatus(OrderPayStatusEnum.NO_PAY.getStatus());

    // 5. 服务时间、城市、经纬度、服务地址
    orders.setServeStartTime(placeOrderReqDTO.getServeStartTime());
    orders.setCityCode(serveResDTO.getCityCode());
    orders.setLon(detail.getLon());
    orders.setLat(detail.getLat());
    orders.setServeAddress(detail.getProvince()
            + detail.getCity()
            + detail.getCounty()
            + detail.getAddress());

    // 6. 计算订单金额
    orders.setPurNum(NumberUtils.null2Default(placeOrderReqDTO.getPurNum(), 1));
    orders.setTotalAmount(orders.getPrice().multiply(new BigDecimal(orders.getPurNum())));
    orders.setDiscountAmount(BigDecimal.ZERO);
    orders.setRealPayAmount(NumberUtils.sub(orders.getTotalAmount(), orders.getDiscountAmount()));

    // 7. 保存订单
    owner.add(orders);

    return new PlaceOrderResDTO(orders.getId());
}
```

这一阶段生成的是 `orders` 主订单。注意：**刚下单时还没有进入派单池**，因为此时订单还是待支付状态，不能派给服务人员。

### 22.3 保存主订单

```java
@Override
@Transactional(rollbackFor = Exception.class)
public void add(Orders orders) {
    boolean save = this.save(orders);
    if (!save) {
        throw new DbRuntimeException("下单失败");
    }
}
```

所以第一阶段的结果是：

- 用户下单成功
- `orders` 主订单落库
- 订单状态是待支付
- 还没有写入 `orders_dispatch`
- 还没有进入 Redis 派单池

---

## 23. 支付成功后：订单进入派单中状态

订单支付成功后，会通过订单状态处理器把订单状态从“待支付”改成“派单中”。

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-base/src/main/java/com/jzo2o/orders/base/handler/OrderPayedHandler.java`

**类：**
`com.jzo2o.orders.base.handler.OrderPayedHandler`

```java
@Slf4j
@Component("order_payed")
public class OrderPayedHandler implements StatusChangeHandler<OrderSnapshotDTO> {

    @Resource
    private IOrdersCommonService ordersService;

    @Override
    public void handler(String bizId,
                        StatusChangeEvent statusChangeEventEnum,
                        OrderSnapshotDTO bizSnapshot) {
        // 支付成功后，将订单从待支付改为派单中
        OrderUpdateStatusDTO orderUpdateStatusDTO = OrderUpdateStatusDTO.builder()
                .id(Long.valueOf(bizId))
                .originStatus(OrderStatusEnum.NO_PAY.getStatus())
                .targetStatus(OrderStatusEnum.DISPATCHING.getStatus())
                .payStatus(OrderPayStatusEnum.PAY_SUCCESS.getStatus())
                .payTime(LocalDateTime.now())
                .tradingOrderNo(bizSnapshot.getTradingOrderNo())
                .transactionId(bizSnapshot.getThirdOrderId())
                .tradingChannel(bizSnapshot.getTradingChannel())
                .build();

        int result = ordersService.updateStatus(orderUpdateStatusDTO);
        if (result <= 0) {
            throw new DbRuntimeException("支付事件处理失败");
        }
    }
}
```

这一步很重要。只有支付成功后，订单才有资格进入后面的分流、抢单和派单流程。

可以理解为：

```text
用户下单成功 ≠ 可以派单
用户支付成功，订单进入 DISPATCHING 状态，才进入派单准备流程
```

---

## 24. 订单分流阶段：生成抢单记录和待派单记录

订单进入可分流阶段后，会进入 `OrdersDiversionCommonServiceImpl.diversion(...)`。

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-base/src/main/java/com/jzo2o/orders/base/service/impl/OrdersDiversionCommonServiceImpl.java`

**类：**
`com.jzo2o.orders.base.service.impl.OrdersDiversionCommonServiceImpl`

### 24.1 分流入口

```java
@Override
public void diversion(Orders orders) {
    // 如果当前时间已经超过服务预约时间，则不再分流
    if (orders.getServeStartTime().compareTo(DateUtils.now()) < 0) {
        return;
    }

    // 查询城市配置
    ConfigRegionInnerResDTO configRegion =
            regionApi.findConfigRegionByCityCode(orders.getCityCode());

    // 查询服务聚合信息
    ServeAggregationResDTO serveAggregationResDTO =
            serveApi.findById(orders.getServeId());

    // 提交分流数据
    owner.diversionCommit(orders, configRegion, serveAggregationResDTO);
}
```

这里先做三个准备：

- 判断订单是否已经过了服务开始时间
- 查询城市派单/分流配置
- 查询服务项、服务类型等基础信息

### 24.2 分流提交：一定写抢单池，满足条件再写派单池

```java
@Transactional(rollbackFor = Exception.class)
public void diversionCommit(Orders orders,
                            ConfigRegionInnerResDTO configRegion,
                            ServeAggregationResDTO serveAggregationResDTO) {
    // 城市配置中的分流间隔，单位是分钟
    Integer diversionInterval = configRegion.getDiversionInterval();

    // 当前时间距离服务开始时间还有多久
    Duration between = DateUtils.between(DateUtils.now(), orders.getServeStartTime());

    // 1. 先生成抢单池记录
    OrdersSeize ordersSeize = OrdersSeize.builder()
            .id(orders.getId())
            .ordersAmount(orders.getRealPayAmount())
            .cityCode(orders.getCityCode())
            .serveItemId(orders.getServeItemId())
            .serveStartTime(orders.getServeStartTime())
            .serveAddress(orders.getServeAddress())
            .lon(orders.getLon())
            .lat(orders.getLat())
            .purNum(orders.getPurNum())
            .build();
    ordersSeizeMapper.insert(ordersSeize);

    // 2. 如果距离服务开始时间已经小于分流间隔，则进入派单表
    if (between.toMinutes() < diversionInterval) {
        OrdersDispatch ordersDispatch = OrdersDispatch.builder()
                .id(orders.getId())
                .ordersAmount(orders.getRealPayAmount())
                .cityCode(orders.getCityCode())
                .serveItemId(orders.getServeItemId())
                .serveStartTime(orders.getServeStartTime())
                .serveAddress(orders.getServeAddress())
                .lon(orders.getLon())
                .lat(orders.getLat())
                .purNum(orders.getPurNum())
                .build();

        ordersDispatchMapper.insert(ordersDispatch);
    }
}
```

这里要特别分清两个表：

| 表 | 含义 | 作用 |
| --- | --- | --- |
| `orders_seize` | 抢单池表 | 给人工抢单或机器抢单使用 |
| `orders_dispatch` | 待派单表 | 给自动派单使用 |

也就是说，**派单池里的单子不是监听用户下单接口直接来的，而是监听 `orders_dispatch` 这张待派单表来的**。

---

## 25. orders_dispatch 进入 Redis 派单池

当 `ordersDispatchMapper.insert(ordersDispatch)` 执行后，MySQL 的 `orders_dispatch` 表会产生 binlog。Canal 监听到这条 binlog 后，把消息发送到 RabbitMQ。

派单模块的消费者是：

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/handler/OrdersDispatchSyncHandler.java`

```java
@RabbitListener(bindings = @QueueBinding(
        value = @Queue(name = "canal-mq-jzo2o-orders-dispatch"),
        exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
        key = "canal-mq-jzo2o-orders-dispatch"),
        concurrency = "1"
)
public void onMessage(Message message) throws Exception {
    parseMsg(message);
}
```

真正写 Redis 的方法是：

```java
@Override
public void batchSave(List<OrdersDispatch> data) {
    Set<ZSetOperations.TypedTuple> ordersDispatchIdTypedTupleSet = data.stream()
            .filter(ordersDispatch ->
                    ordersDispatch.getIsTransferManual() == 0
                    || DateUtils.now().compareTo(ordersDispatch.getServeStartTime()) < 0)
            .map(ordersDispatch ->
                    ZSetOperations.TypedTuple.of(
                            ordersDispatch.getId(),
                            DateUtils.getCurrentTime() * 1d))
            .collect(Collectors.toSet());

    redisTemplate.opsForZSet().addIfAbsent(DISPATCH_LIST, ordersDispatchIdTypedTupleSet);
}
```

这里 Redis 派单池是一个 ZSet：

```text
key    = DISPATCH_LIST
member = ordersDispatch.id，也就是派单单 id，本项目里也是订单 id
score  = 当前时间戳，也就是这张单下一次允许被定时任务捞出来派单的时间
```

刚进入 Redis 时，score 是当前时间，所以这张单马上就有资格被定时任务扫描到。

---

## 26. 定时派单：从 Redis 取出到时间的单子

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/handler/DispatchJobHandler.java`

```java
@XxlJob("dispatch")
public void dispatchDistributeJob(){
    while (true) {
        // 取出 score <= 当前时间 的派单单
        Set<Long> ordersDispatchIds = redisTemplate.opsForZSet()
                .rangeByScore(DISPATCH_LIST, 0, DateUtils.getCurrentTime(), 0, 100);

        if (CollUtils.isEmpty(ordersDispatchIds)) {
            return;
        }

        // 每个派单单交给线程池处理
        for (Long ordersDispatchId : ordersDispatchIds) {
            dispatch(ordersDispatchId);
        }

        Thread.sleep(1000);
    }
}

@Lock(formatter = RedisConstants.RedisFormatter.JSONDISPATCHLIST, time = 180)
public void dispatch(Long id) {
    dispatchExecutor.execute(() -> {
        ordersDispatchService.dispatch(id);
    });
}
```

这里的 `score` 就是“调度时间”。定时任务只取：

```text
score <= 当前时间
```

所以 Redis ZSet 在这里承担的是一个轻量级延迟调度队列的角色。

---

## 27. 派单执行：先查订单，再找候选服务提供者

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

### 27.1 派单主方法

```java
public void dispatch(Long id) {
    // 1. 根据派单单 id 查询 orders_dispatch
    OrdersDispatch ordersDispatch = ordersDispatchService.getById(id);
    if (ordersDispatch == null) {
        redisTemplate.opsForZSet().remove(DISPATCH_LIST, id);
        return;
    }

    // 2. 服务时间转为 yyyyMMddHH，用于判断服务时间冲突
    int serveTime = ServeTimeUtils.getServeTimeInt(ordersDispatch.getServeStartTime());

    // 3. 查询城市配置，得到派单策略
    ConfigRegionInnerResDTO configRegionInnerResDTO =
            regionApi.findConfigRegionByCityCode(ordersDispatch.getCityCode());
    DispatchStrategyEnum dispatchStrategyEnum =
            DispatchStrategyEnum.of(configRegionInnerResDTO.getDispatchStrategy());

    // 4. 推迟下一轮派单时间，避免短时间重复派
    redisTemplate.opsForZSet().incrementScore(
            DISPATCH_LIST,
            id,
            configRegionInnerResDTO.getDispatchPerRoundInterval());

    // 5. 从 ES 查询符合基础条件的候选服务提供者
    List<ServeProviderDTO> serveProvidersOfServe = searchDispatchInfo(
            ordersDispatch.getCityCode(),
            ordersDispatch.getServeItemId(),
            100,
            serveTime,
            dispatchStrategyEnum,
            ordersDispatch.getLon(),
            ordersDispatch.getLat(),
            10);
}
```

这里要注意：派单线程拿到的是 `orders_dispatch.id`，然后再查 `orders_dispatch` 表拿到完整的派单上下文，比如城市、服务项目、服务地址经纬度、服务开始时间。

### 27.2 ES 查询候选人

```java
builder.query(qb ->
        qb.bool(b -> {
            b.mustNot(mn -> mn.term(t -> t.field("serve_times").value(serveTime))); // 时间不冲突
            b.must(m -> m.term(t -> t.field("pick_up").value(1)));                  // 开启接单
            b.must(m -> m.term(t -> t.field("setting_status").value(1)));           // 完成接单设置
            b.must(m -> m.term(t -> t.field("city_code").value(cityCode)));         // 同城
            b.must(m -> m.term(t -> t.field("serve_item_ids").value(serveItemId))); // 服务项目匹配
            b.must(m -> m.term(t -> t.field("status").value(0)));                   // 状态正常
            b.must(m -> m.geoDistance(geoDistance -> {                              // 距离范围内
                geoDistance.distance(maxDistance + "km");
                geoDistance.field("location");
                geoDistance.location(location ->
                        location.latlon(latlon -> latlon.lon(lon).lat(lat)));
                return geoDistance;
            }));
            return b;
        }));
```

这一阶段只是“召回候选人”。候选人必须满足基础条件，但还不代表最终被派中。

---

## 28. 重点：责任链到底是怎么工作的

这一段是整个派单策略最核心的地方。

### 28.1 先明确策略模式和责任链各自负责什么

```text
策略模式负责：选择哪一套规则顺序
责任链负责：按照这套规则顺序，一层一层过滤候选人
```

比如距离优先策略：

```text
DistanceDispatchStrategyImpl
    ↓ 组装规则链
DistanceDispatchRule -> AcceptNumDispatchRule
```

评分优先策略：

```text
EvaluationScoreDispatchStrategyImpl
    ↓ 组装规则链
EvaluationScoreDispatchRule -> AcceptNumDispatchRule
```

最少接单优先策略：

```text
LeastAcceptOrderDispatchStrategyImpl
    ↓ 组装规则链
AcceptNumDispatchRule -> EvaluationScoreDispatchRule
```

所以策略类不是直接比较候选人，它更像是在告诉系统：**这次派单应该按什么规则顺序比较**。

### 28.2 距离优先策略如何组装责任链

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/strategys/impl/DistanceDispatchStrategyImpl.java`

```java
@Component("distanceDispatchStrategy")
@DispatchStrategy(DispatchStrategyEnum.DISTANCE)
public class DistanceDispatchStrategyImpl extends AbstractDispatchStrategyImpl {
    @Override
    protected IDispatchRule getRules() {
        // 下一条规则：接单数少优先
        IDispatchRule acceptNumDispatchRule = new AcceptNumDispatchRule(null);

        // 当前第一条规则：距离近优先
        IDispatchRule distanceDispatchRule = new DistanceDispatchRule(acceptNumDispatchRule);

        return distanceDispatchRule;
    }
}
```

这段代码的关键在构造方法参数：

```java
new DistanceDispatchRule(acceptNumDispatchRule)
```

意思是：`DistanceDispatchRule` 执行完后，如果还剩多个候选人，就把结果交给 `AcceptNumDispatchRule` 继续处理。

### 28.3 责任链抽象父类控制“要不要往下传”

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/AbstractIDispatchRule.java`

```java
public abstract class AbstractIDispatchRule implements IDispatchRule {
    private IDispatchRule next;

    public AbstractIDispatchRule(IDispatchRule next) {
        this.next = next;
    }

    public abstract List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS);

    @Override
    public List<ServeProviderDTO> filter(List<ServeProviderDTO> serveProviderDTOS) {
        // 1. 当前规则先过滤一遍
        List<ServeProviderDTO> result = this.doFilter(serveProviderDTOS);

        // 2. 如果过滤后还剩多个，并且存在下一条规则，就继续传给下一条规则
        if(CollUtils.size(result) > 1 && next != null) {
            return next.filter(result);
        } else {
            // 3. 如果只剩一个，或者没有下一条规则，就结束责任链
            return result;
        }
    }
}
```

责任链的关键判断就是这一句：

```java
if(CollUtils.size(result) > 1 && next != null) {
    return next.filter(result);
}
```

它代表：

- 当前规则已经选出唯一候选人：责任链结束
- 当前规则过滤后还有多个候选人：继续交给下一条规则
- 当前规则过滤后还有多个候选人，但没有下一条规则：返回这一批并列候选人

### 28.4 距离规则不是“取第一个”，而是“取最近的一批”

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/DistanceDispatchRule.java`

```java
public List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS) {
    if (CollUtils.size(originServeProviderDTOS) < 2) {
        return originServeProviderDTOS;
    }

    // 按距离升序排序，最近的人排在最前面
    originServeProviderDTOS = originServeProviderDTOS.stream()
            .sorted(Comparator.comparing(ServeProviderDTO::getAcceptanceDistance))
            .collect(Collectors.toList());

    // 第一名就是最近距离
    ServeProviderDTO first = CollUtils.getFirst(originServeProviderDTOS);

    // 保留所有与第一名距离相同的人
    return originServeProviderDTOS.stream()
            .filter(origin ->
                    Comparator.comparing(ServeProviderDTO::getAcceptanceDistance)
                            .compare(origin, first) == 0)
            .collect(Collectors.toList());
}
```

这点非常重要：责任链每一层不是直接选定一个人，而是保留“当前规则下最高优先级的一批人”。

例如候选人为：

| 服务提供者 | 距离 | 接单数 | 评分 |
| --- | --- | --- | --- |
| A | 3 | 5 | 90 |
| B | 3 | 2 | 80 |
| C | 5 | 1 | 99 |
| D | 6 | 0 | 100 |

距离规则执行后：

```text
输入：A、B、C、D
按距离排序：A(3)、B(3)、C(5)、D(6)
最近距离：3
输出：A、B
```

C 和 D 虽然接单数更少、评分可能更高，但距离优先策略下，第一规则是距离，所以它们在第一层就被淘汰。

### 28.5 接单数规则继续处理“距离相同的一批人”

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/rules/impl/AcceptNumDispatchRule.java`

```java
public List<ServeProviderDTO> doFilter(List<ServeProviderDTO> originServeProviderDTOS) {
    if (CollUtils.size(originServeProviderDTOS) < 2) {
        return originServeProviderDTOS;
    }

    // 按接单数升序排序，接单越少越优先
    originServeProviderDTOS = originServeProviderDTOS.stream()
            .sorted(Comparator.comparing(ServeProviderDTO::getAcceptanceNum))
            .collect(Collectors.toList());

    // 第一名就是接单数最少的人
    ServeProviderDTO first = CollUtils.getFirst(originServeProviderDTOS);

    // 保留所有与第一名接单数相同的人
    return originServeProviderDTOS.stream()
            .filter(origin ->
                    Comparator.comparing(ServeProviderDTO::getAcceptanceNum)
                            .compare(origin, first) == 0)
            .collect(Collectors.toList());
}
```

接上面的例子，距离规则输出 A、B：

| 服务提供者 | 距离 | 接单数 | 评分 |
| --- | --- | --- | --- |
| A | 3 | 5 | 90 |
| B | 3 | 2 | 80 |

接单数规则执行后：

```text
输入：A、B
按接单数排序：B(2)、A(5)
最少接单数：2
输出：B
```

此时只剩 B，责任链结束，B 就是本次派单选中的服务提供者。

### 28.6 如果最后仍然并列，才随机

如果候选人为：

| 服务提供者 | 距离 | 接单数 |
| --- | --- | --- |
| A | 3 | 2 |
| B | 3 | 2 |
| C | 5 | 1 |

责任链执行过程是：

```text
DistanceDispatchRule:
输入 A、B、C
最近距离是 3
输出 A、B

AcceptNumDispatchRule:
输入 A、B
最少接单数是 2
输出 A、B

没有下一条规则:
返回 A、B
```

最后由 `AbstractDispatchStrategyImpl` 随机选一个：

```java
int randomIndex = (int) (Math.random() * serveProviderDTOS.size());
return serveProviderDTOS.get(randomIndex);
```

所以完整规则不是“ES 排第一的人直接派中”，而是：

```text
ES 先召回候选人并按第一优先级排序
    ↓
责任链第一条规则保留最高优先级的一批人
    ↓
如果这一批还有多人，交给第二条规则
    ↓
第二条规则继续保留最高优先级的一批人
    ↓
如果只剩一个，直接返回
    ↓
如果所有规则跑完仍然多人并列，随机返回一个
```

---

## 29. 机器抢单阶段：选中人之后如何结束派单

责任链选出服务提供者后，派单模块会调用抢单服务的内部接口。

### 29.1 派单模块发起机器抢单

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-dispatch/src/main/java/com/jzo2o/orders/dispatch/service/impl/OrdersDispatchServiceImpl.java`

```java
IDispatchStrategy dispatchStrategy = dispatchStrategyManager.get(dispatchStrategyEnum);
ServeProviderDTO serveProvider = dispatchStrategy.getPrecedenceServeProvider(serveProvidersOfServe);

OrderSeizeReqDTO orderSeizeReqDTO = new OrderSeizeReqDTO();
orderSeizeReqDTO.setSeizeId(id);
orderSeizeReqDTO.setServeProviderId(serveProvider.getId());
orderSeizeReqDTO.setServeProviderType(serveProvider.getServeProviderType());

ordersSeizeApi.machineSeize(orderSeizeReqDTO);
```

### 29.2 抢单服务接收机器抢单请求

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-seize/src/main/java/com/jzo2o/orders/seize/controller/inner/SeizeInnerController.java`

```java
@RestController
@RequestMapping("/inner/seize")
public class SeizeInnerController implements OrdersSeizeApi {

    @Resource
    private IOrdersSeizeService ordersSeizeService;

    @Override
    @PostMapping
    public void machineSeize(@RequestBody OrderSeizeReqDTO orderSeizeReqDTO) {
        ordersSeizeService.seize(
                orderSeizeReqDTO.getSeizeId(),
                orderSeizeReqDTO.getServeProviderId(),
                orderSeizeReqDTO.getServeProviderType(),
                true);
    }
}
```

这里最后一个参数 `true` 表示这是机器抢单，也就是自动派单触发的抢单。

### 29.3 抢单服务执行校验和 Redis Lua 脚本

**文件位置：**
`jzo2o/jzo2o-orders/jzo2o-orders-seize/src/main/java/com/jzo2o/orders/seize/service/impl/OrdersSeizeServiceImpl.java`

```java
@Override
@Lock(formatter = RedisConstants.RedisFormatter.SEIZE, time = 300)
public void seize(Long id, Long serveProviderId, Integer serveProviderType, Boolean isMatchine) {
    // 1. 校验服务提供者是否开启接单、是否完成设置
    ServeProviderResDTO detail = serveProviderApi.getDetail(serveProviderId);
    if (!detail.getCanPickUp() || detail.getSettingsStatus() != 1) {
        throw new CommonException(ErrorInfo.Code.SEIZE_ORDERS_FAILD, SEIZE_ORDERS_RECEIVE_CLOSED);
    }

    // 2. 校验抢单记录是否存在
    OrdersSeize ordersSeize = ordersSeizeService.getById(id);
    if (ordersSeize == null || ObjectUtils.isNull(ordersSeize.getId())) {
        throw new CommonException(ErrorInfo.Code.SEIZE_ORDERS_FAILD, SEIZE_ORDERS_FAILD);
    }

    // 3. 校验服务时间是否冲突
    int serveTime = ServeTimeUtils.getServeTimeInt(ordersSeize.getServeStartTime());
    Object serveTimes = redisTemplate.opsForHash().get(serveProviderStateRedisKey, serveProviderId + "_times");
    if(ObjectUtils.isNotNull(serveTimes) && serveTimes.toString().contains(serveTime + "")){
        throw new CommonException(ErrorInfo.Code.SEIZE_ORDERS_FAILD, SEIZE_ORDERS_SERVE_TIME_EXISTS);
    }

    // 4. 校验当前接单数是否达到上限
    Object ordersNum = redisTemplate.opsForHash().get(serveProviderStateRedisKey, serveProviderId + "_num");
    if(ObjectUtils.isNotNull(ordersNum) && NumberUtils.parseInt(ordersNum.toString()) >= receiveOrderMax){
        throw new CommonException(ErrorInfo.Code.SEIZE_ORDERS_FAILD, SEIZE_ORDERS_RECEIVE_ORDERS_NUM_OVER);
    }

    // 5. 执行 Redis Lua 脚本，保证抢单库存和抢单结果写入的原子性
    Object execute = redisTemplate.execute(
            seizeOrdersScript,
            new GenericJackson2JsonRedisSerializer(),
            new GenericJackson2JsonRedisSerializer(),
            Arrays.asList(ordersSeizeSyncRedisKey, resourceStockRedisKey, serveProviderStateRedisKey),
            id,
            serveProviderId,
            serveProviderType,
            isMatchine ? 1 : 0);

    // 6. 判断脚本执行结果
    long result = NumberUtils.parseLong(execute.toString());
    if(result < 0) {
        throw new CommonException(ErrorInfo.Code.SEIZE_ORDERS_FAILD, SEIZE_ORDERS_FAILD);
    }
}
```

这里抢单服务会再次做最终校验，因为派单模块选中一个服务提供者，只代表“根据 ES 数据和规则链看起来合适”。真正落单前，还要在抢单服务里校验：

- 服务提供者是否还开启接单
- 抢单记录是否还存在
- 服务时间是否冲突
- 当前接单数是否达到上限
- Redis 库存是否还能扣减

### 29.4 抢单成功后生成服务单，并清理派单记录

同一个类中，抢单成功后会进入成功处理：

```java
@Transactional(rollbackFor = Exception.class)
public void seizeOrdersSuccess(OrdersSeize ordersSeize,
                               Long serveProviderId,
                               Integer serveProviderType,
                               Boolean isMatchine) {
    // 1. 生成服务单
    OrdersServe ordersServe = BeanUtils.toBean(ordersSeize, OrdersServe.class);

    // 2. 机器抢单来源为派单
    int ordersOriginType = isMatchine ? OrdersOriginType.DISPATCH : OrdersOriginType.SEIZE;
    ordersServe.setOrdersOriginType(ordersOriginType);
    ordersServe.setServeProviderId(serveProviderId);
    ordersServe.setServeProviderType(serveProviderType);

    if(!ordersServeService.save(ordersServe)){
        return;
    }

    // 3. 重新统计服务提供者的服务时间和当前接单数
    serveProviderSyncService.countServeTimesAndAcceptanceNum(serveProviderId, serveProviderType);

    // 4. 如果库存已扣完，删除派单表和抢单表记录
    Object stock = redisTemplate.opsForHash().get(resourceStockRedisKey, ordersSeize.getId());
    if (ObjectUtils.isNull(stock) || NumberUtils.parseInt(stock.toString()) <= 0) {
        ordersDispatchMapper.deleteById(ordersSeize.getId());
        ordersSeizeService.removeById(ordersSeize.getId());
        redisTemplate.opsForHash().delete(resourceStockRedisKey, ordersSeize.getId());
    }
}
```

这一步完成后，派单才算真正结束：

- 服务单 `orders_serve` 已生成
- 服务提供者和订单已经绑定
- 服务提供者的接单数、服务时间会重新统计并同步
- `orders_dispatch` 被删除后，Canal 会继续同步删除事件，Redis 派单池也会移除对应订单

---

## 30. 从用户下单到派单结束的一句话版

用户下单时，系统先在 `OrdersCreateServiceImpl` 中校验地址、服务和价格，并保存 `orders` 主订单；用户支付成功后，订单状态进入派单中；随后订单分流逻辑 `OrdersDiversionCommonServiceImpl` 会生成 `orders_seize` 抢单记录，并在满足城市分流间隔条件时生成 `orders_dispatch` 待派单记录；Canal 监听 `orders_dispatch` 的 binlog 后通过 MQ 通知派单模块，`OrdersDispatchSyncHandler` 把待派单 id 放入 Redis 的 `DISPATCH_LIST`；XXL-Job 定时扫描 Redis，把到时间的单子交给线程池；派单线程从 ES 的 `serve_provider_info` 中筛出候选服务提供者，再由策略模式选择规则链，由责任链逐层过滤候选人；最终选出一个服务提供者后调用 `ordersSeizeApi.machineSeize(...)`，抢单服务校验并生成服务单，删除派单记录，整个派单流程结束。
