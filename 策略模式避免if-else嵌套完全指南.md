# 🎯 策略模式避免 if-else 嵌套完全指南

> **基于 JZO2O 项目的两个真实场景分析**  
> - 场景1：派单系统中的**责任链 + 策略模式**（多维度规则组合）
> - 场景2：缓存防穿透中的**策略模式**（多态哈希算法）

---

## 第一部分：策略模式的核心原理

### 1.1 什么是策略模式？

**定义**：在系统运行时，从一组策略中选择并应用特定的算法，而不需要在代码中硬编码 if-else 分支。

**核心思想**：
```
┌─────────────────────────────────────────┐
│         业务逻辑层（不含if-else）          │
└────────────┬────────────────────────────┘
             │
             ▼
┌─────────────────────────────────────────┐
│      策略选择层（通过接口多态）             │
└────────┬────────────────┬────────────────┘
         │                │
    ┌────▼───┐   ┌────────▼─┐   ┌──────────┐
    │策略 A   │   │ 策略 B    │   │ 策略 C   │
    └────────┘   └───────────┘   └──────────┘
```

### 1.2 传统 if-else 的问题

```java
// ❌ 反面教材：if-else 地狱
if (type == "A") {
    if (subType == "A1") {
        if (condition1 == true) {
            // 逻辑1
        } else {
            // 逻辑2
        }
    } else if (subType == "A2") {
        // 逻辑3
    }
} else if (type == "B") {
    if (subType == "B1") {
        // 逻辑4
    }
    // ...更多嵌套...
}
```

**问题**：
1. **可读性差**：嵌套深度高，逻辑难以追踪
2. **难以扩展**：新增类型需要修改现有代码（违反开闭原则）
3. **难以测试**：每个分支路径都需要单独测试
4. **性能低**：逐层判断，不利于优化
5. **维护困难**：分支逻辑散落各处，修改风险大

### 1.3 策略模式的优势

| 方面 | if-else | 策略模式 |
|------|---------|---------|
| **可读性** | 嵌套深、难理解 | 扁平、清晰 |
| **扩展性** | 需修改原代码 | 新增类即可 |
| **可测试性** | 全覆盖困难 | 独立测试每个策略 |
| **性能** | 频繁判断 | O(1) 直接调用 |
| **符合原则** | 违反开闭原则 | 符合开闭原则 |

---

## 第二部分：场景1 - 派单系统中的责任链 + 策略模式

### 2.1 业务背景

**需求**：选择派送单据的最优服务师傅，综合考虑：
- 📍 距离（最近优先）
- 📊 接单数（工作量少优先）
- ⭐ 评分（好评多优先）

### 2.2 如果用 if-else 会怎样？

```java
// ❌ 这是一个真实的反面教材
ServeProviderDTO selectBestProvider(List<ServeProviderDTO> providers) {
    // 第1层：按距离过滤
    ServeProviderDTO nearestProvider = null;
    double minDistance = Double.MAX_VALUE;
    
    if (providers != null && !providers.isEmpty()) {
        for (ServeProviderDTO provider : providers) {
            // 嵌套1
            if (provider.getDistance() < minDistance) {
                minDistance = provider.getDistance();
                nearestProvider = provider;
            }
        }
    }
    
    // 第2层：在距离相近的里面按接单数过滤
    if (nearestProvider != null && providers.size() > 1) {
        ServeProviderDTO minAcceptNumProvider = null;
        int minAcceptNum = Integer.MAX_VALUE;
        
        for (ServeProviderDTO provider : providers) {
            // 嵌套2
            if (provider.getDistance() == nearestProvider.getDistance()) {
                if (provider.getAcceptNum() < minAcceptNum) {
                    // 嵌套3
                    minAcceptNum = provider.getAcceptNum();
                    minAcceptNumProvider = provider;
                }
            }
        }
        nearestProvider = minAcceptNumProvider;
    }
    
    // 第3层：在接单数相同的里面按评分过滤
    if (nearestProvider != null && providers.size() > 1) {
        ServeProviderDTO maxScoreProvider = null;
        Double maxScore = -1.0;
        
        for (ServeProviderDTO provider : providers) {
            // 嵌套4
            if (provider.getDistance() == nearestProvider.getDistance() 
                && provider.getAcceptNum() == nearestProvider.getAcceptNum()) {
                if (provider.getEvaluationScore() > maxScore) {
                    // 嵌套5
                    maxScore = provider.getEvaluationScore();
                    maxScoreProvider = provider;
                }
            }
        }
        nearestProvider = maxScoreProvider;
    }
    
    return nearestProvider;
}
```

**问题**：
- 5层嵌套，代码超过40行
- 修改规则顺序需要重写整个方法
- 想交换规则优先级很困难
- 无法动态配置规则链

### 2.3 策略 + 责任链的解决方案

#### 核心理念：把每个过滤规则独立出来，通过链式调用组织

**第1步：定义规则接口**

```java
public interface IProcessRule {
    /**
     * 过滤并返回符合条件的候选者
     * 关键：返回List，允许多个候选传递给下一规则
     */
    List<ServeProviderDTO> filter(List<ServeProviderDTO> providers);

    /**
     * 获取下一个规则
     */
    IProcessRule next();
}
```

**第2步：定义抽象基类（模板方法模式）**

```java
public abstract class AbstractProcessRule implements IProcessRule {
    private IProcessRule next;

    public AbstractProcessRule(IProcessRule next) {
        this.next = next;
    }

    /**
     * 模板方法：统一框架，子类实现具体逻辑
     */
    @Override
    public List<ServeProviderDTO> filter(List<ServeProviderDTO> providers) {
        // ✨ 关键设计点 1：调用子类实现
        List<ServeProviderDTO> result = this.doFilter(providers);
        
        // ✨ 关键设计点 2：自动链式传递
        if (result.size() > 1 && next != null) {
            return next.filter(result);
        }
        return result;
    }

    /**
     * 抽象方法：由子类实现具体的过滤逻辑
     */
    protected abstract List<ServeProviderDTO> doFilter(List<ServeProviderDTO> providers);

    @Override
    public IProcessRule next() {
        return next;
    }
}
```

**第3步：实现具体的规则**

```java
/**
 * 距离优先规则
 * 责任：筛选出距离最近的一批师傅
 */
public class DistanceRule extends AbstractProcessRule {
    
    public DistanceRule(IProcessRule next) {
        super(next);
    }

    @Override
    protected List<ServeProviderDTO> doFilter(List<ServeProviderDTO> providers) {
        if (providers.size() < 2) {
            return providers;  // 优化：只有1个或0个，直接返回
        }

        // 步骤1：排序
        List<ServeProviderDTO> sorted = providers.stream()
            .sorted(Comparator.comparing(ServeProviderDTO::getDistance))
            .collect(Collectors.toList());

        // 步骤2：获取最小距离
        double minDistance = sorted.get(0).getDistance();

        // 步骤3：筛选所有距离相等的
        return sorted.stream()
            .filter(p -> p.getDistance() == minDistance)
            .collect(Collectors.toList());
    }
}
```

```java
/**
 * 接单数优先规则
 * 责任：在输入的候选中，筛选出接单数最少的一批
 */
public class AcceptNumRule extends AbstractProcessRule {
    
    public AcceptNumRule(IProcessRule next) {
        super(next);
    }

    @Override
    protected List<ServeProviderDTO> doFilter(List<ServeProviderDTO> providers) {
        if (providers.size() < 2) {
            return providers;
        }

        List<ServeProviderDTO> sorted = providers.stream()
            .sorted(Comparator.comparing(ServeProviderDTO::getAcceptNum))
            .collect(Collectors.toList());

        int minAcceptNum = sorted.get(0).getAcceptNum();

        return sorted.stream()
            .filter(p -> p.getAcceptNum() == minAcceptNum)
            .collect(Collectors.toList());
    }
}
```

```java
/**
 * 评分优先规则（降序）
 * 责任：在输入的候选中，筛选出评分最高的一批
 */
public class ScoreRule extends AbstractProcessRule {
    
    public ScoreRule(IProcessRule next) {
        super(next);
    }

    @Override
    protected List<ServeProviderDTO> doFilter(List<ServeProviderDTO> providers) {
        if (providers.size() < 2) {
            return providers;
        }

        List<ServeProviderDTO> sorted = providers.stream()
            .sorted(Comparator.comparing(ServeProviderDTO::getEvaluationScore).reversed())
            .collect(Collectors.toList());

        double maxScore = sorted.get(0).getEvaluationScore();

        return sorted.stream()
            .filter(p -> p.getEvaluationScore() == maxScore)
            .collect(Collectors.toList());
    }
}
```

**第4步：定义策略接口**

```java
public interface IProcessStrategy {
    /**
     * 从候选中获取最优的单个对象
     * 如果有多个同等优先级，随机选一个
     */
    ServeProviderDTO getPrecedenceServeProvider(List<ServeProviderDTO> providers);
}
```

**第5步：实现策略执行框架**

```java
public abstract class AbstractStrategyImpl implements IProcessStrategy {
    
    private final IProcessRule processRule;

    public AbstractStrategyImpl() {
        // 在构造时初始化规则链
        this.processRule = getRules();
    }

    /**
     * 抽象方法：由子类定义具体的规则链组织方式
     */
    protected abstract IProcessRule getRules();

    @Override
    public ServeProviderDTO getPrecedenceServeProvider(List<ServeProviderDTO> providers) {
        if (providers.isEmpty()) {
            return null;
        }

        // 执行规则链
        List<ServeProviderDTO> result = processRule.filter(providers);

        // 结果处理
        if (result.size() == 1) {
            return result.get(0);
        } else if (result.size() > 1) {
            // 多个同等优先级，随机选一个
            int randomIndex = (int) (Math.random() * result.size());
            return result.get(randomIndex);
        }
        return null;
    }
}
```

**第6步：具体策略实现（组织规则链）**

```java
/**
 * 距离优先策略
 * 规则顺序：距离 > 接单数 > 评分
 */
public class DistanceFirstStrategyImpl extends AbstractStrategyImpl {
    
    @Override
    protected IProcessRule getRules() {
        // 链式构建：从后往前
        IProcessRule scoreRule = new ScoreRule(null);           // 末端
        IProcessRule acceptNumRule = new AcceptNumRule(scoreRule);
        IProcessRule distanceRule = new DistanceRule(acceptNumRule);  // 头部
        
        return distanceRule;  // 返回链头
    }
}

/**
 * 评分优先策略
 * 规则顺序：评分 > 接单数 > 距离
 */
public class ScoreFirstStrategyImpl extends AbstractStrategyImpl {
    
    @Override
    protected IProcessRule getRules() {
        IProcessRule distanceRule = new DistanceRule(null);
        IProcessRule acceptNumRule = new AcceptNumRule(distanceRule);
        IProcessRule scoreRule = new ScoreRule(acceptNumRule);
        
        return scoreRule;
    }
}
```

**第7步：业务调用（零分支）**

```java
// ✨ 之前的40行、5层嵌套，现在只需要这样：

// 场景1：运行时选择策略
IProcessStrategy strategy = getStrategyByScenario(orderId);
ServeProviderDTO bestProvider = strategy.getPrecedenceServeProvider(candidates);

// 场景2：配置中心下发策略
String strategyName = configCenter.get("dispatch.strategy.name");
IProcessStrategy strategy = strategyFactory.getStrategy(strategyName);
ServeProviderDTO bestProvider = strategy.getPrecedenceServeProvider(candidates);
```

### 2.4 效果对比

| 指标 | if-else | 责任链 + 策略 |
|------|---------|-------------|
| **代码行数** | 40+ | 15+ |
| **嵌套深度** | 5 | 0 |
| **修改规则** | 需要重写整个方法 | 只需改 `getRules()` 返回值 |
| **交换优先级** | 非常困难 | 一行代码改变链的顺序 |
| **新增规则** | 修改现有代码 | 新建规则类，无需改现有代码 |
| **单元测试** | 全覆盖困难 | 每个规则独立测试 |
| **运行时动态化** | 几乎不可能 | 完全支持 |

---

## 第三部分：场景2 - 布隆过滤器中的策略模式

### 3.1 业务背景

**需求**：防止缓存穿透，需要多个哈希函数生成多个位置来提高准确度

**场景**：
- 查询热门服务列表时，布隆过滤器判断服务ID是否存在
- 需要多种哈希算法来减少误判率
- 不同算法应该互换不重复

### 3.2 传统做法的问题

```java
// ❌ 传统做法：哈希逻辑硬编码
public class BloomFilter {
    public void add(String key) {
        // 哈希算法1
        int hash1 = murmurHash(key);
        setBit(hash1 % bitmapSize);
        
        // 哈希算法2
        int hash2 = fnvHash(key);
        setBit(hash2 % bitmapSize);
        
        // 哈希算法3
        int hash3 = simpleHash(key);
        setBit(hash3 % bitmapSize);
        
        // 如果要添加新算法或删除某个算法，需要改这个类
    }
    
    private int murmurHash(String key) { ... }
    private int fnvHash(String key) { ... }
    private int simpleHash(String key) { ... }
}
```

**问题**：
- 哈希算法与布隆过滤器的核心逻辑混在一起
- 新增算法需要修改 BloomFilter 类
- 无法灵活组合哈希算法
- 难以测试单个哈希算法

### 3.3 策略模式的解决方案

#### 第1步：定义策略接口

```java
/**
 * 哈希策略接口
 * 职责：定义任何哈希实现都要满足的标准
 */
public interface HashStrategy {
    /**
     * 计算哈希值
     * @param key 原始键
     * @return 32位哈希值
     */
    int hash(String key);
}
```

#### 第2步：实现具体的哈希策略

```java
/**
 * MurmurHash 策略
 * 优点：性能好、分布均匀
 */
@Component("murmurHashStrategy")
public class MurmurHashStrategy implements HashStrategy {
    @Override
    public int hash(String key) {
        // 使用 Hutool 库的 MurmurHash 实现
        return HashUtil.murmur32(key.getBytes());
    }
}
```

```java
/**
 * FNV-1a 哈希策略
 * 优点：算法简单、速度快
 */
@Component("fnvHashStrategy")
public class FNVHashStrategy implements HashStrategy {
    
    private static final int FNV_OFFSET_BASIS = 0x811c9dc5;
    private static final int FNV_PRIME = 0x01000193;

    @Override
    public int hash(String key) {
        byte[] bytes = key.getBytes();
        int hash = FNV_OFFSET_BASIS;
        for (byte b : bytes) {
            hash ^= (b & 0xff);
            hash *= FNV_PRIME;
        }
        return hash;
    }
}
```

```java
/**
 * 简单哈希策略
 * 优点：JDK 内置，无依赖
 */
@Component("simpleHashStrategy")
public class SimpleHashStrategy implements HashStrategy {
    @Override
    public int hash(String key) {
        return key.hashCode();
    }
}
```

#### 第3步：工厂类（管理所有策略）

```java
/**
 * 布隆过滤器工厂
 * 职责：管理所有策略，按需创建布隆过滤器
 */
@Component
public class BloomFilterFactory {

    // ✨ 关键：Spring 自动注入所有 HashStrategy 实现
    @Resource
    private List<HashStrategy> hashStrategies;  // [Murmur, FNV, Simple]

    // ✨ 关键：按名称快速查找策略
    @Resource
    private Map<String, HashStrategy> hashStrategyMap;  // {murmurHashStrategy, fnvHashStrategy, ...}

    @Resource
    private RedisTemplate<String, Object> redisTemplate;

    /**
     * 创建默认的布隆过滤器（使用所有可用的哈希策略）
     */
    public BloomFilter createBloomFilter(String filterName) {
        // 使用全部策略
        return new RedisBitmapBloomFilter(filterName, new ArrayList<>(hashStrategies), redisTemplate);
    }

    /**
     * 创建自定义策略的布隆过滤器
     * 场景：只想用某些特定的算法
     */
    public BloomFilter createBloomFilter(String filterName, List<String> strategyNames) {
        if (strategyNames == null || strategyNames.isEmpty()) {
            return createBloomFilter(filterName);
        }

        List<HashStrategy> selectedStrategies = new ArrayList<>();
        for (String strategyName : strategyNames) {
            // ✨ 关键：通过 Spring 的 Map 注入按名称查询
            HashStrategy strategy = hashStrategyMap.get(strategyName);
            if (strategy == null) {
                throw new IllegalArgumentException("未找到哈希策略: " + strategyName);
            }
            selectedStrategies.add(strategy);
        }
        return new RedisBitmapBloomFilter(filterName, selectedStrategies, redisTemplate);
    }

    /**
     * 为服务ID创建专用的布隆过滤器
     */
    @Bean("serveBloomFilter")
    public BloomFilter serveBloomFilter() {
        // 可以灵活选择使用哪些策略
        return createBloomFilter("serve", 
            Arrays.asList("murmurHashStrategy", "fnvHashStrategy"));
    }
}
```

#### 第4步：核心布隆过滤器实现

```java
/**
 * 基于 Redis Bitmap 的布隆过滤器
 * ✨ 关键：接收策略列表，与具体哈希实现解耦
 */
public class RedisBitmapBloomFilter implements BloomFilter {

    private final String redisKey;
    private final long bitmapSize;
    
    // ✨ 关键：策略列表注入
    private final List<HashStrategy> hashStrategies;
    
    private final RedisTemplate<String, Object> redisTemplate;

    public RedisBitmapBloomFilter(String filterName,
                                  List<HashStrategy> hashStrategies,
                                  RedisTemplate<String, Object> redisTemplate) {
        this.redisKey = "bloom:" + filterName;
        this.hashStrategies = hashStrategies;
        this.bitmapSize = 2L << 32;  // 4GB
        this.redisTemplate = redisTemplate;
    }

    @Override
    public void add(String key) {
        // ✨ 关键：遍历所有策略，每个策略设置一个位
        for (HashStrategy strategy : hashStrategies) {
            long bitIndex = computeBitIndex(key, strategy);
            redisTemplate.opsForValue().setBit(redisKey, bitIndex, true);
        }
    }

    @Override
    public boolean mightContain(String key) {
        // ✨ 关键：所有策略都返回 true，才认为可能包含
        for (HashStrategy strategy : hashStrategies) {
            long bitIndex = computeBitIndex(key, strategy);
            Boolean bit = redisTemplate.opsForValue().getBit(redisKey, bitIndex);
            if (bit == null || !bit) {
                return false;  // 任何一个位为0，则一定不存在
            }
        }
        return true;  // 所有位都是1，则可能存在
    }

    /**
     * 根据策略计算位索引
     */
    private long computeBitIndex(String key, HashStrategy strategy) {
        // 使用策略计算哈希值
        int hash = strategy.hash(key);
        // 转换为无符号整数，模上 bitmap 大小
        return Integer.toUnsignedLong(hash) % bitmapSize;
    }
}
```

#### 第5步：使用方式（零分支）

```java
@Service
public class ServeServiceImpl {

    @Resource(name = "serveBloomFilter")
    private BloomFilter serveBloomFilter;

    // ✨ 初始化：把所有服务ID加入布隆过滤器
    @PostConstruct
    public void init() {
        List<String> serveIds = serveRepository.getAllIds();
        // 这里自动使用工厂配置好的多个策略
        serveBloomFilter.addAll(serveIds);
    }

    // ✨ 查询：先问布隆过滤器
    public ServeDTO getServeDetail(Long serveId) {
        // 问布隆过滤器：这个ID是否可能存在？
        if (!serveBloomFilter.mightContain(String.valueOf(serveId))) {
            // 布隆过滤器说"一定不存在"，直接返回 null
            return null;  // 避免了一次 Redis/DB 查询
        }

        // 布隆过滤器说"可能存在"，继续查 Redis/DB
        ServeDTO serve = serveCache.get(serveId);
        if (serve != null) {
            return serve;
        }

        serve = serveRepository.selectById(serveId);
        if (serve != null) {
            serveCache.put(serveId, serve);
        }
        return serve;
    }
}
```

### 3.4 策略模式的妙处

| 场景 | if-else做法 | 策略模式 |
|------|---------|---------|
| **新增哈希算法** | 修改 BloomFilter 类 | 新建 HashStrategy 实现，Spring 自动发现 |
| **运行时选择** | 不可能 | 通过工厂方法灵活选择 |
| **单元测试** | 整体测试困难 | 每个策略独立测试 |
| **算法性能对比** | 混在一起，难以分析 | 独立测试、性能独立计量 |
| **动态禁用某算法** | 需要修改代码 | 只需移除该策略 Bean 即可 |

---

## 第四部分：策略模式 + 责任链的完整对比

### 4.1 何时用责任链，何时用策略？

| 场景 | 责任链 | 策略 |
|------|-------|------|
| **多个处理者，需要**按顺序**逐个处理** | ✓✓✓ | ✗ |
| **多个算法，**在运行时**选其中一个** | ✗ | ✓✓✓ |
| **需要前一个的输出作为后一个的输入** | ✓✓✓ | ✗ |
| **每个处理者相互独立，无数据流转** | ✗ | ✓✓✓ |
| **需要中间结果多次使用** | ✓✓✓ | ✗ |
| **多维度、多标准的多层过滤** | ✓✓✓ | ✗ |

### 4.2 项目中的应用总结

```
JZO2O 项目
│
├─ 派单系统
│  ├─ 模式：责任链 + 策略
│  ├─ 规则链：距离 → 接单数 → 评分
│  ├─ 特点：多维过滤，逐层聚焦
│  └─ 优势：灵活组织规则顺序，易于扩展新规则
│
└─ 缓存防穿透
   ├─ 模式：策略（工厂 + 多态）
   ├─ 策略：Murmur、FNV、SimpleHash
   ├─ 特点：多个算法，灵活组合
   └─ 优势：新增算法无需改现有代码，Spring 自动发现
```

---

## 第五部分：最佳实践总结

### 5.1 设计原则

| 原则 | 应用 |
|------|------|
| **单一职责** | 每个规则/策略只负责一件事 |
| **开闭原则** | 对扩展开放，对修改关闭 |
| **里氏替换** | 所有策略实现都可以互换 |
| **接口隔离** | 定义最小化的策略接口 |
| **依赖反转** | 依赖抽象接口，不依赖具体实现 |

### 5.2 常见陷阱

❌ **陷阱1**：策略类中仍然存在 if-else
```java
// 错误
public class UnifiedHashStrategy implements HashStrategy {
    @Override
    public int hash(String key) {
        if (key.length() < 10) {
            return murmurHash(key);
        } else {
            return fnvHash(key);
        }
    }
}

// 正确：创建两个独立的策略类
public class MurmurHashStrategy implements HashStrategy { ... }
public class FnvHashStrategy implements HashStrategy { ... }
```

❌ **陷阱2**：策略类之间相互依赖
```java
// 错误
public class StrategyA implements IStrategy {
    private StrategyB strategyB;  // 相互依赖，违反单一职责
}

// 正确：通过上层编排器组织
public class StrategyOrchestrator {
    private StrategyA strategyA;
    private StrategyB strategyB;
    // 协调两个策略的执行
}
```

❌ **陷阱3**：过度抽象，导致代码晦涩
```java
// 错误：4层抽象，过度复杂
IProcessStrategy → AbstractStrategyImpl → AbstractBaseStrategy → ConcreteStrategy

// 正确：2-3层足够
IProcessStrategy → ConcreteStrategyA/B/C
```

### 5.3 实施检查清单

- [ ] 是否已删除 if-else 嵌套？
- [ ] 是否每个策略都是独立的类？
- [ ] 是否新增策略不需要修改现有代码？
- [ ] 是否有明确的策略选择机制（工厂/配置）？
- [ ] 是否每个策略都能独立测试？
- [ ] 是否接口定义清晰、最小化？
- [ ] 是否文档说明了策略如何组合使用？

---

## 第六部分：性能影响分析

### 6.1 派单系统性能

```
假设有1000个候选师傅

【if-else方案】
- 遍历次数：~3000次（每层都要遍历全量）
- 内存占用：4 * (List + 比较器) = 高
- 最坏时间复杂度：O(n³)

【责任链方案】
- 遍历次数：~1200次（逐层过滤，数据逐步减少）
- 内存占用：只保存当前层结果
- 最坏时间复杂度：O(n log n)（排序主导）
- 改进：是 if-else 的 1/2.5 效率
```

### 6.2 布隆过滤器性能

```
【硬编码3个哈希】
- 新增算法：代码修改 + 编译 + 部署（分钟级）
- 灰度切换：困难，无法灵活测试

【策略模式】
- 新增算法：新类文件 + Spring 自动发现（毫秒级）
- 灰度切换：通过工厂方法动态切换
- 性能开销：多态调用 ~5ns/次，可忽略
```

---

## 第七部分：扩展场景

### 7.1 派单系统的进一步扩展

#### 场景：支持优先级配置

```java
/**
 * 配置中心下发规则链
 */
@Configuration
public class DispatchStrategyConfiguration {
    
    @Bean
    public IProcessStrategy processStrategy(
            @Value("${dispatch.rules:distance,acceptNum,score}") String rulesConfig) {
        
        // 规则顺序：distance,acceptNum,score
        String[] ruleNames = rulesConfig.split(",");
        
        IProcessRule chain = null;
        for (int i = ruleNames.length - 1; i >= 0; i--) {
            chain = createRule(ruleNames[i], chain);
        }
        
        return new ConfigurableStrategyImpl(chain);
    }
    
    private IProcessRule createRule(String ruleName, IProcessRule next) {
        switch (ruleName) {
            case "distance":
                return new DistanceRule(next);
            case "acceptNum":
                return new AcceptNumRule(next);
            case "score":
                return new ScoreRule(next);
            default:
                throw new IllegalArgumentException("Unknown rule: " + ruleName);
        }
    }
}
```

**配置示例**：
```properties
# 场景1：就近优先
dispatch.rules=distance,acceptNum,score

# 场景2：好评优先
dispatch.rules=score,acceptNum,distance

# 场景3：只按距离
dispatch.rules=distance
```

### 7.2 布隆过滤器的进一步扩展

#### 场景：支持多个业务域的不同策略

```java
@Configuration
public class BloomFilterConfiguration {
    
    /**
     * 服务表：使用 2 个哈希函数
     * 原因：误判率低就足够了，节省 CPU
     */
    @Bean("serveBloomFilter")
    public BloomFilter serveBloomFilter(BloomFilterFactory factory) {
        return factory.createBloomFilter("serve", 
            Arrays.asList("murmurHashStrategy", "fnvHashStrategy"));
    }
    
    /**
     * 订单表：使用 3 个哈希函数
     * 原因：订单量大，需要更低的误判率
     */
    @Bean("orderBloomFilter")
    public BloomFilter orderBloomFilter(BloomFilterFactory factory) {
        return factory.createBloomFilter("order", 
            Arrays.asList("murmurHashStrategy", "fnvHashStrategy", "simpleHashStrategy"));
    }
    
    /**
     * 用户黑名单：使用 4 个哈希函数
     * 原因：必须精准，容错率要求极高
     */
    @Bean("blacklistBloomFilter")
    public BloomFilter blacklistBloomFilter(BloomFilterFactory factory) {
        return factory.createBloomFilter("blacklist", 
            Arrays.asList("murmurHashStrategy", "fnvHashStrategy", "simpleHashStrategy", "..."));
    }
}
```

---

## 总结

| 方面 | if-else | 策略模式 + 责任链 |
|------|---------|-----------------|
| **代码复杂度** | 高（嵌套深） | 低（扁平） |
| **可维护性** | 差（分散） | 好（集中） |
| **可扩展性** | 低（需修改） | 高（新增即可） |
| **可测试性** | 困难（全覆盖难） | 容易（独立测试） |
| **灵活性** | 静态（编译期确定） | 动态（运行时选择） |
| **符合原则** | 违反开闭原则 | 完全遵循 SOLID |
| **团队协作** | 容易冲突 | 清晰分工 |
| **性能** | 逐层判断，低效 | O(1) 直接调用，高效 |

**核心要诀**：
> 不要问"怎样通过 if-else 实现？"，要问"怎样设计接口避免 if-else？"
