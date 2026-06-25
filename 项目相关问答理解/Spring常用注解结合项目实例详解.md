# Spring 常用注解结合项目实例详解

下面按你图里的顺序来讲，每一行就是一个知识点；我把“注解作用 + 项目里的真实例子 + 对应代码 + 出处文件/类 + 我补充的代码注释”放在一起，尽量优先选你关心的布隆过滤器、RabbitMQ/ES 同步、秒杀抢券、登录模块。

- `@Component`：把一个普通类交给 Spring 容器管理，适合通用组件、工具组件、处理器、启动预热器。项目里的典型例子是布隆过滤器工厂 `BloomFilterFactory`，它不是 Controller 也不是 Service，但需要被 Spring 托管，供缓存防穿透链路复用。出处：`jzo2o/jzo2o-foundations/src/main/java/com/jzo2o/foundations/component/bloom/BloomFilterFactory.java`，类：`com.jzo2o.foundations.component.bloom.BloomFilterFactory`，关键行：16、19-26、95-97。

```java
@Component
public class BloomFilterFactory {

    @Resource
    private List<HashStrategy> hashStrategies; // 注入所有哈希策略实现

    @Resource
    private Map<String, HashStrategy> hashStrategyMap; // 按 Bean 名拿到策略实现

    @Resource
    private RedisTemplate<String, Object> redisTemplate; // 布隆过滤器最终写到 Redis Bitmap

    @Bean("serveBloomFilter")
    public BloomFilter serveBloomFilter() {
        return createServeBloomFilter(); // 暴露一个“服务ID布隆过滤器”Bean
    }
}
```

- `@Component` 的业务落地解释：这个类本身不直接处理请求，但它负责创建布隆过滤器 Bean；后面 `ServeServiceImpl` 查询服务详情时，会先经过 `serveBloomFilter` 判断一个服务 id 是否“可能存在”，从而在缓存前面先挡掉一批明显不存在的 id，防止缓存穿透。关联出处：`jzo2o/jzo2o-foundations/src/main/java/com/jzo2o/foundations/service/impl/ServeServiceImpl.java`，类：`ServeServiceImpl`，关键行：47、57、390-403、519-539。

```java
@Service
public class ServeServiceImpl extends ServiceImpl<ServeMapper, Serve> implements IServeService {

    @Resource
    private BloomFilter serveBloomFilter; // 注入前面工厂里生产出来的布隆过滤器 Bean

    public ServeAggregationSimpleResDTO queryAndCacheById(Long id) {
        return redisCaffeineCacheClient.getObject(
                RedisConstants.CacheKey.serveRecord(id),
                ServeAggregationSimpleResDTO.class,
                () -> {
                    if (!serveBloomFilter.mightContain(String.valueOf(id))) {
                        return null; // 布隆过滤器先拦截一定不存在的 id
                    }
                    List<ServeAggregationSimpleResDTO> details = baseMapper.queryServeDetailById(id);
                    return ObjectUtil.isEmpty(details) ? null : details.get(0);
                },
                RedisConstants.CacheTtlSeconds.ONE_DAY,
                true
        );
    }
}
```

- `@Controller`：把类标记为 Spring MVC 控制器，适合返回页面、文件流，或者配合 `@ResponseBody` 返回数据。当前项目里纯 `@Controller` 的直接例子是 Excel 测试控制器。出处：`jzo2o/jzo2o-orders/jzo2o-orders-history/src/main/java/com/jzo2o/orders/history/controller/test/ExcelController.java`，类：`ExcelController`，关键行：24-26、37-49、93-97。

```java
@Controller
@RequestMapping("/excel/test")
public class ExcelController {

    @GetMapping("download")
    public void download(HttpServletResponse response) throws IOException {
        EasyExcel.write(response.getOutputStream(), DemoData.class)
                .sheet("模板")
                .doWrite(data()); // 直接输出 Excel 文件流
    }

    @PostMapping("upload")
    @ResponseBody
    public String upload(MultipartFile file) throws IOException {
        EasyExcel.read(file.getInputStream(), DemoData.class, new DemoDataListener())
                .sheet()
                .doRead();
        return "success"; // 这里配合 @ResponseBody 直接返回字符串
    }
}
```

- `@Controller` 在你这个项目里的更常见形态其实是 `@RestController`：也就是“`@Controller + @ResponseBody`”。登录模块和秒杀抢券模块都主要这么写。登录例子出处：`jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/controller/open/LoginController.java`，类：`LoginController`，关键行：21-27、29-54。抢券例子出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/controller/consumer/CouponController.java`，类：`CouponController`，关键行：26-39。

```java
@RestController("openLoginController")
@RequestMapping("/open/login")
public class LoginController {

    @Resource
    private ILoginService loginService; // 控制层只负责接参和转发

    @PostMapping("/refresh")
    public LoginResDTO refreshToken(@RequestBody RefreshTokenReqDTO refreshTokenReqDTO) {
        return loginService.refreshToken(refreshTokenReqDTO.getRefreshToken());
    }
}
```

- `@Service`：标记业务逻辑层 Bean，通常写“校验、编排、事务、缓存、调用下游接口”。登录模块例子出处：`jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/service/impl/ILoginServiceImpl.java`，类：`ILoginServiceImpl`，关键行：38-59、61-89、159-205。

```java
@Service
public class ILoginServiceImpl implements ILoginService {

    @Resource
    private JwtTool jwtTool; // 生成和解析 token

    @Resource
    private PasswordEncoder passwordEncoder; // 校验密码

    @Resource
    private RedisTemplate<String, String> redisTemplate; // 保存 refreshToken

    @Override
    public LoginResDTO refreshToken(String refreshToken) {
        CurrentUser currentUser = jwtTool.parseToken(refreshToken); // 先解析 refreshToken
        String refreshTokenKey = String.format(CommonRedisConstants.RedisKey.REFRESH_TOKEN, currentUser.getId());
        String refreshTokenInRedis = redisTemplate.opsForValue().get(refreshTokenKey); // 再到 Redis 校验
        String accessToken = jwtTool.createAccessToken(currentUser.getId(), currentUser.getName(),
                currentUser.getAvatar(), currentUser.getUserType());
        redisTemplate.expire(refreshTokenKey, JwtTool.REFRESH_TOKEN_TTL.toSeconds(), TimeUnit.SECONDS);
        return LoginResDTO.of(accessToken, refreshToken, JwtTool.ACCESS_TOKEN_TTL.toSeconds());
    }
}
```

- `@Service` 的秒杀抢券例子：`CouponServiceImpl` 把“活动校验 + Redis Lua 原子扣减 + 发送 MQ 异步落库”串起来了，这就是典型业务服务层。出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java`，类：`CouponServiceImpl`，关键行：54-77、88-143。

```java
@Service
public class CouponServiceImpl extends ServiceImpl<CouponMapper, Coupon> implements ICouponService {

    @Resource(name = "seizeCouponScript")
    private DefaultRedisScript<String> seizeCouponScript; // 注入 Lua 脚本 Bean

    @Resource
    private RabbitClient rabbitClient; // 抢券成功后发 MQ

    @Override
    public void seizeCoupon(SeizeCouponReqDTO seizeCouponReqDTO) {
        ActivityInfoResDTO activity = activityService.getActivityInfoByIdFromCache(seizeCouponReqDTO.getId());
        Object execute = redisTemplate.execute(
                seizeCouponScript,
                Arrays.asList(resourceStockRedisKey, couponSeizeListRedisKey),
                seizeCouponReqDTO.getId(),
                currentUserId,
                userSeizeLimit); // Lua 中一次完成限领校验和库存扣减

        if (result > 0) {
            SeizeCouponMqMessage message = SeizeCouponMqMessage.builder()
                    .userId(currentUserId)
                    .activityId(seizeCouponReqDTO.getId())
                    .seizeSeq(result)
                    .source("coupon-seize")
                    .build();
            rabbitClient.sendMsg(RabbitMQConfig.MARKET_EXCHANGE, RabbitMQConfig.COUPON_SEIZE_KEY, message);
        }
    }
}
```

- `@Repository`：标记持久层 Bean，语义上告诉 Spring“这是 DAO/仓储层组件”。你这个项目业务主链里大量使用 MyBatis 的 `Mapper` 接口，所以很多数据访问类没有直接写 `@Repository`，而是通过 `@Mapper` 或 `@MapperScan` 注册；但框架层有一个很标准的 `@Repository` 例子，就是 RabbitMQ 失败消息落库 DAO。出处：`jzo2o/jzo2o-framework/jzo2o-rabbitmq/src/main/java/com/jzo2o/rabbitmq/dao/impl/FailMsgDaoImpl.java`，类：`FailMsgDaoImpl`，关键行：15-23、43-52、71-89。

```java
@Repository
@ConditionalOnProperty(prefix = "rabbit-mq", name = "persistence.enable", havingValue = "true")
public class FailMsgDaoImpl implements FailMsgDao {

    private final FailMsgMapper failMsgMapper; // DAO 内部再调用 Mapper 执行数据库操作

    public FailMsgDaoImpl(FailMsgMapper failMsgMapper) {
        this.failMsgMapper = failMsgMapper;
    }

    @Override
    public void save(FailMsg failMsg) {
        List<FailMsg> failMsgs = failMsgMapper.queryById(failMsg.getId());
        if (CollUtils.isEmpty(failMsgs)) {
            failMsgMapper.insert(failMsg);
        } else {
            failMsgMapper.updateById(failMsg);
        }
    }
}
```

- `@Autowired`：按类型自动注入 Bean。你这个项目里更常用的是 `@Resource`，但 `@Autowired` 仍然有真实例子。最直观的是缓存工具类 `CacheHelper`，直接按类型注入 `RedisTemplate`。出处：`jzo2o/jzo2o-framework/jzo2o-redis/src/main/java/com/jzo2o/redis/helper/CacheHelper.java`，类：`CacheHelper`，关键行：19-24。

```java
@Component
public class CacheHelper {

    @Autowired
    private RedisTemplate redisTemplate; // 按类型注入 RedisTemplate
}
```

- `@Autowired` 的另一个典型用法是“方法参数注入”，常见在配置类里。这里的意思也是按类型找 Bean，只不过注入点不在字段，而是在 `@Bean` 方法参数上。出处：`jzo2o/jzo2o-framework/jzo2o-mysql/src/main/java/com/jzo2o/mysql/config/MybatisPlusConfiguration.java`，类：`MybatisPlusConfiguration`，关键行：24-40。

```java
@Bean
public MybatisPlusInterceptor mybatisPlusInterceptor(
        @Autowired(required = false) DynamicTableNameInnerInterceptor innerInterceptor,
        MybatisPlusProperties mybatisPlusProperties) {
    MybatisPlusInterceptor interceptor = new MybatisPlusInterceptor();
    if (innerInterceptor != null) {
        interceptor.addInnerInterceptor(innerInterceptor); // 有动态表名插件就装进去
    }
    return interceptor;
}
```

- `@Qualifier`：和 `@Autowired` 一起使用时，表示“同类型 Bean 太多了，我要按名字拿指定的那个”。项目里在 RabbitMQ 配置类里有很标准的例子，因为 `Exchange`、`Queue` 都可能有多个 Bean。出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RabbitMQConfig.java`，类：`RabbitMQConfig`，关键行：25-41、44-57。

```java
@Bean
public Binding bindCouponSeizeQueue(@Qualifier(MARKET_EXCHANGE) Exchange exchange,
                                    @Qualifier(COUPON_SEIZE_QUEUE) Queue queue) {
    return BindingBuilder.bind(queue)
            .to(exchange)
            .with(COUPON_SEIZE_KEY)
            .noargs(); // 指定“这个队列”绑定“这个交换机”
}
```

- `@Qualifier` 的理解可以和抢券脚本再对照一下：`CouponServiceImpl` 里虽然写的是 `@Resource(name = "seizeCouponScript")`，但本质也是“按名字拿 Bean”。也就是说，你们项目里“按类型注入”多用 `@Resource`/`@Autowired`，“按名字精确注入”常见的是 `@Qualifier` 或 `@Resource(name = "...")`。关联出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/service/impl/CouponServiceImpl.java`，关键行：61-62。

- `@Scope`：用来声明 Bean 的作用域，比如 singleton、prototype、request、session。当前项目里我没有检索到直接写 `@Scope` 的业务代码，这说明目前绝大多数 Bean 都使用 Spring 默认的单例作用域。也就是像 `LoginController`、`CouponServiceImpl`、`BloomFilterFactory` 这类 Bean，容器启动后通常只会创建一个实例，整个应用复用这一个对象。

- `@Configuration`：表示这是一个 Spring 配置类，专门负责向容器注册 Bean。秒杀抢券模块中，Lua 脚本就是通过配置类注册进去的。出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/config/RedisLuaConfiguration.java`，类：`RedisLuaConfiguration`，关键行：18-30。

```java
@Configuration
public class RedisLuaConfiguration {

    @Bean("seizeCouponScript")
    public DefaultRedisScript<String> seizeCouponScript() {
        DefaultRedisScript<String> redisScript = new DefaultRedisScript<>();
        redisScript.setScriptSource(new ResourceScriptSource(
                new ClassPathResource("scripts/seizeCouponScript.lua")
        )); // 把 classpath 下的 Lua 文件装配成 Spring Bean
        redisScript.setResultType(String.class);
        return redisScript;
    }
}
```

- `@Configuration` 的另一个高频例子是限流配置，它不只注册脚本，还注册 AOP 切面 Bean。出处：`jzo2o/jzo2o-framework/jzo2o-redis/src/main/java/com/jzo2o/redis/config/RateLimiterConfiguration.java`，类：`RateLimiterConfiguration`，关键行：19-40。

```java
@Configuration
@EnableAspectJAutoProxy
public class RateLimiterConfiguration {

    @Bean("rateLimiterScript")
    public DefaultRedisScript<Long> rateLimiterScript() { ... }

    @Bean
    public RateLimiterAspect rateLimiterAspect(
            RedisTemplate redisTemplate,
            @Qualifier("rateLimiterScript") DefaultRedisScript<Long> rateLimiterScript) {
        return new RateLimiterAspect(redisTemplate, rateLimiterScript); // 注册切面 Bean
    }
}
```

- `@ComponentScan`：告诉 Spring 在哪个包下扫描组件。这个注解在“自动装配模块”里特别常见，因为框架希望把自己包下的 `@Component/@Service/@Aspect` 一次性扫进来。出处：`jzo2o/jzo2o-framework/jzo2o-statemachine/src/main/java/com/jzo2o/statemachine/config/StateConfiguration.java`，类：`StateConfiguration`，关键行：12-22。

```java
@ComponentScan(value = {"com.jzo2o.statemachine"})
public class StateConfiguration {

    @Bean
    public MapperScannerConfigurer mapperScannerConfigurer() {
        MapperScannerConfigurer mapperScannerConfigurer = new MapperScannerConfigurer();
        mapperScannerConfigurer.setBasePackage("com.jzo2o.statemachine.mapper");
        return mapperScannerConfigurer; // 扫描状态机模块自己的 mapper
    }
}
```

- `@Bean`：用在方法上，表示“把这个方法的返回值注册到 Spring 容器里”。秒杀抢券模块里 `seizeCouponScript()` 就是最典型的 `@Bean`；它把一个原本只是普通 Java 对象的 `DefaultRedisScript` 变成了 Spring Bean，后面业务服务才可以注入它。出处同上，关键行：21-29。

```java
@Bean("seizeCouponScript")
public DefaultRedisScript<String> seizeCouponScript() {
    DefaultRedisScript<String> redisScript = new DefaultRedisScript<>();
    redisScript.setScriptSource(new ResourceScriptSource(new ClassPathResource("scripts/seizeCouponScript.lua")));
    redisScript.setResultType(String.class);
    return redisScript;
}
```

- `@Bean` 再看一个布隆过滤器场景会更好理解：`BloomFilterFactory` 先用 `@Component` 把自己交给 Spring，再通过 `@Bean("serveBloomFilter")` 产出真正可注入的布隆过滤器对象。这样 `ServeServiceImpl` 里才能直接注入 `BloomFilter serveBloomFilter`，而不是手动 `new` 一个。

- `@Import`：把别的类直接导入到当前 IoC 容器中，经常用于模块化装配、自动配置。你项目里的 Feign 客户端扫描配置就是这样做的。出处：`jzo2o/jzo2o-api/src/main/java/com/jzo2o/config/ClientScanConfiguration.java`，类：`ClientScanConfiguration`，关键行：14-23。

```java
@Configuration
@EnableFeignClients(basePackages = "com.jzo2o.api")
@Import({com.jzo2o.utils.MyQueryMapEncoder.class})
public class ClientScanConfiguration {

    @Bean
    public FeignInterceptor feignInterceptor(UserInfoHandler userInfoHandler,
                                             RequestIdHandler requestIdHandler) {
        return new FeignInterceptor(userInfoHandler, requestIdHandler);
    }
}
```

- `@Import` 的实际意义：当前配置类自己不一定声明 `MyQueryMapEncoder` 是 `@Component`，但通过 `@Import`，Spring 也会把它放进容器，这样 Feign 编码器扩展就生效了。这个思路和框架模块按需装配非常像，比手动在主启动类里一层层注册更干净。

- `@Aspect`：声明当前类是一个切面类，用来统一拦截某类方法，抽离公共逻辑。项目里最清晰的落地是限流切面 `RateLimiterAspect`。出处：`jzo2o/jzo2o-framework/jzo2o-redis/src/main/java/com/jzo2o/redis/aspect/RateLimiterAspect.java`，类：`RateLimiterAspect`，关键行：26-45、71-110。

```java
@Aspect
public class RateLimiterAspect {

    @Around("@annotation(rateLimiter)")
    public Object around(ProceedingJoinPoint joinPoint, RateLimiter rateLimiter) throws Throwable {
        String key = buildRateLimitKey(joinPoint, rateLimiter); // 先拼限流 key
        Long result = executeSlidingWindowScript(key, rateLimiter.window(), rateLimiter.limit());
        if (result == null || result <= 0L) {
            throw new RateLimitException(rateLimiter.message()); // 超过阈值直接拦截
        }
        return joinPoint.proceed(); // 没超限才放行业务方法
    }
}
```

- `@Around`：环绕通知，意思是“在目标方法前后都能控制”。项目里它比 `@Before/@After` 更适合，因为限流、分布式锁、缓存清理都需要决定“放不放行”和“是否调用原方法”。上面的 `around()` 就是完整例子，它在调用登录方法前先执行 Redis Lua 限流脚本，只有通过了才继续执行真正的登录逻辑。

- `@Aspect + @Around` 和登录模块是怎样串起来的：登录服务方法上加了自定义注解 `@RateLimiter`，运行时就会被 `RateLimiterAspect` 拦截。登录出处：`jzo2o/jzo2o-customer/src/main/java/com/jzo2o/customer/service/impl/ILoginServiceImpl.java`，类：`ILoginServiceImpl`，关键行：61-68、92-99、126-133。

```java
@Override
@RateLimiter(
        key = "LOGIN:RATE:LIMIT:PASSWORD:#{#loginForWorkReqDTO.phone}",
        window = 300,
        limit = 10,
        message = ErrorInfo.Msg.REQUEST_OPERATE_FREQUENTLY
)
public LoginResDTO loginForPassword(LoginForWorkReqDTO loginForWorkReqDTO) {
    // 真正的登录逻辑
}
```

- `@Before`：前置通知，表示“目标方法执行前先做点事”。当前项目我没有检索到 Spring AOP 的 `@Before` 业务落地代码；你们当前风格更偏向 `@Around`，因为它既能在前面校验，也能决定是否执行原方法。

- `@After`：后置通知，表示“目标方法执行后做点事”。当前项目也没有检索到 Spring AOP 的 `@After` 业务落地代码；如果以后要做统一日志、审计、埋点、资源回收，这个注解就可能用上。

- `@Pointcut`：抽取切点表达式，便于多个通知复用同一套拦截规则。当前项目没有直接写 `@Pointcut`，而是更常见地把表达式直接写在 `@Around("@annotation(...)")` 里，优点是直观，缺点是复用性稍差。

- RabbitMQ + ES 同步链路里还可以把上面的注解串起来看一遍：`ServeCanalDataSyncHandler` 被 `@Component` 托管，通过 `@RabbitListener` 监听 Canal 投递到 MQ 的消息，再调用 `ElasticSearchTemplate` 把数据批量写入 ES。出处：`jzo2o/jzo2o-foundations/src/main/java/com/jzo2o/foundations/handler/ServeCanalDataSyncHandler.java`，类：`ServeCanalDataSyncHandler`，关键行：24-42、53-64。

```java
@Component
public class ServeCanalDataSyncHandler extends AbstractCanalRabbitMqMsgListener<ServeSync> {

    @Resource
    private ElasticSearchTemplate elasticSearchTemplate; // 注入 ES 客户端模板

    @RabbitListener(bindings = @QueueBinding(
            value = @Queue(name = "canal-mq-jzo2o-foundations"),
            exchange = @Exchange(name = "exchange.canal-jzo2o", type = ExchangeTypes.TOPIC),
            key = "canal-mq-jzo2o-foundations"),
            concurrency = "1")
    public void onMessage(Message message) throws Exception {
        parseMsg(message); // 解析 MQ 消息
    }

    @Override
    public void batchSave(List<ServeSync> data) {
        elasticSearchTemplate.opsForDoc().batchInsert(IndexConstants.SERVE, data); // 批量同步到 ES
    }
}
```

- 秒杀抢券链路也可以连起来记忆：`CouponController` 用 `@RestController` 暴露接口，`CouponServiceImpl` 用 `@Service` 承接业务，`RedisLuaConfiguration` 用 `@Configuration + @Bean` 注册 Lua 脚本，`RabbitMQConfig` 用 `@Configuration + @Bean + @Qualifier` 配交换机/队列，`SeizeCouponListener` 用 `@Component + @RabbitListener` 消费消息，`SeizeCouponSyncProcessHandler` 用 `@Component` 做最终落库。这样一条链你就能把图里的大部分 Spring 注解串起来了。

- 抢券 MQ 消费的直接例子：出处 `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/listener/SeizeCouponListener.java`，类：`SeizeCouponListener`，关键行：16-35。

```java
@Component
public class SeizeCouponListener {

    @Resource
    private SeizeCouponSyncProcessHandler seizeCouponSyncProcessHandler;

    @RabbitListener(queues = RabbitMQConfig.COUPON_SEIZE_QUEUE)
    public void onMessage(String msgStr) {
        SeizeCouponMqMessage message = parseMessage(msgStr); // MQ 消息转对象
        SyncMessage<Object> syncMessage = SyncMessage.builder()
                .key(String.valueOf(message.getUserId()))
                .value(message.getActivityId() + ":" + message.getSeizeSeq())
                .data(message)
                .build();
        seizeCouponSyncProcessHandler.singleProcess(syncMessage); // 转给落库处理器
    }
}
```

- 抢券最终落库处理器例子：出处 `jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/handler/SeizeCouponSyncProcessHandler.java`，类：`SeizeCouponSyncProcessHandler`，关键行：24-41、49-90。

```java
@Component(COUPON_SEIZE_SYNC_QUEUE_NAME)
public class SeizeCouponSyncProcessHandler implements SyncProcessHandler<Object> {

    @Resource
    private ICouponService couponService;

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void singleProcess(SyncMessage<Object> singleData) {
        SeizeCouponMqMessage message = extractMessage(singleData);
        Coupon coupon = new Coupon();
        coupon.setActivityId(message.getActivityId());
        coupon.setUserId(message.getUserId());
        couponService.save(coupon); // 这里是真正写库的地方
        activityService.deductStock(message.getActivityId()); // 扣减活动库存
    }
}
```

- 最后补一个很容易在面试里说加分的话：图里写的是 `@Repository`，但你们项目的主流持久层风格其实是 `Mapper + @MapperScan`。例如 `MarketApplication` 上的 `@MapperScan("com.jzo2o.market.mapper")` 会把 `CouponMapper` 这一类 Mapper 接口注册进 Spring，所以业务层才能继承 `ServiceImpl<CouponMapper, Coupon>` 并直接使用 `baseMapper`。出处：`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/MarketApplication.java` 第 12 行，`jzo2o/jzo2o-market/src/main/java/com/jzo2o/market/mapper/CouponMapper.java` 第 20-26 行。

## 一句话总结

- 如果你要按“角色”记：`@Controller/@RestController` 管入口，`@Service` 管业务，`@Repository` 或 `Mapper` 管持久层，`@Component` 管通用组件。
- 如果你要按“装配”记：`@Configuration` 是配置类，`@Bean` 是把方法返回值放进容器，`@ComponentScan` 是告诉 Spring 去哪里找组件，`@Import` 是把别的配置或类直接导进来。
- 如果你要按“增强”记：`@Aspect` 定义切面，当前项目最常用的是 `@Around`；`@Before/@After/@Pointcut/@Scope` 在当前项目里没有直接业务例子，可以讲概念，但最好如实说明“项目当前未使用”。
