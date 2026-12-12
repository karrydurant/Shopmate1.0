# 多级缓存机制

## 读取——ProductDetailService

### ✔️等待方法——awaitInflightFill（防击穿）

```java
private ProductDetailVO awaitInflightFill(Long productId) {
    // 绝对截止时间
    // 如果不设置截止时间，线程就会一直等到 Redis 回填完成，读到回填后的值才会终止，但它可能永远等不到回填完成：
    // 1.持锁者线程拿到锁之后挂了
    // 2.持锁者回填被版本比较拒绝（读 DB 期间有写提交）
    // 等待时间设为 200 ms
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(inflightWaitMs);
    while (System.nanoTime() < deadline) {
        // 先 "睡" 一会，等 Redis 侧写入成功后再去读
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(lockPollMs));
        // 如果线程被要求停下
        if (Thread.currentThread().isInterrupted()) {
            Thread.currentThread().interrupt();
            break;
        }

        // 重读一次 Redis
        CachedProductDetail filled = readRedis(productId);
        if (filled != null) {
            // 命中，持锁者已成功回填 Redis
            // 顺手回填本地 Caffeine
            localFill(productId, filled.version(), filled.detail());

            // 用 debug：热点 key 失效瞬间这条路径会被打很多次，info 会把日志刷爆
            log.debug("[ProductDetail] served by inflight fill | productId={} | version={}",
                    productId, filled.version());

            return filled.detail();
        }

        // 没命中就进入下一轮，可能是回写还没完成，也可能是它回填时被版本比较拒了
        // 读 DB 期间有写提交 —— 线程一直等不到回写 Redis 的结果，靠预算截止兜底
    }

    // 预算耗尽仍未等到回填：降级直读 DB，且只读不回写缓存
    // 之所以不回写缓存：
    // 1.没拿到 "读 DB 之前的版本号"，回写时无法做版本号校验
    // 2.写进去可能把旧值覆盖到持锁者刚写的正确值上
    log.warn("[ProductDetail] inflight wait exhausted, degrading to direct DB read | productId={}", productId);

    return loadFromDB(productId);
}
```

### ✔️读路径主干——loadCachedOrFromDb

```java
private ProductDetailVO loadCachedOrFromDb(Long productId) {
    // L1：本地 Caffeine，正缓存和负缓存都在这份里（detail == null 表示负缓存）
    CachedProductDetail local = readLocal(productId);
    if (local != null) {
        return local.detail();                          // 命中即返回；负缓存时返回 null，上层按 404 处理
    }

    // L2：Redis 分布式缓存
    CachedProductDetail fromRedis = readRedis(productId);
    if (fromRedis != null) {
        // 回填本地时带上 Redis 那份的版本号，让本地缓存也能参与后续的版本裁决
        localFill(productId, fromRedis.version(), fromRedis.detail());
        return fromRedis.detail();
    }

    // L3：布隆过滤器防穿透。两个条件必须同时成立才允许 "否决"：
    // 预热成功（启动和每 5 分钟各做一次 “把 product_spu 里所有未删除的 id 装进一个新布隆过滤器、构建成功后整体替换”）过、位图判定不存在
    if (bloom.isWarmed() && !bloom.mightContain(productId)) {
        // 判定不存在，回写负缓存
        // 写负缓存也需要版本，否则无法参与版本裁决，可能挡住新上架商品
        Long version = readVersion(productId);
        // 读不到 version，Redis 故障，不写负缓存
        // 写入失败（version 更新），不能断言不存在，只有负缓存真正写成功，才允许返回 "不存在"
        if (version != null && tryFillNegative(productId, version)) {
            log.debug("[ProductDetail] filtered by bloom | productId={}", productId);
            return null;
        }
    }

    // 击穿防护：同一商品同时只允许一个请求回源（打到 MySQL 数据库），其余请求等待或降级
    RLock lock = redissonClient.getLock(CacheConstants.LOCK_PRODUCT_DETAIL + productId);
    boolean locked = false;
    try {
        // 显式传 leaseTime：不传会触发 Redisson 看门狗机制，一旦某条路径漏了 unlock，这个商品会被永久锁死
        locked = lock.tryLock(lockWaitMs, lockLeaseMs, TimeUnit.MILLISECONDS);
        if (!locked) {
            return awaitInflightFill(productId);
        }

        // 下述代码只有抢到锁才会执行（先读 Redis 再读 DB）
        // Double-Check：等锁这段时间，持锁者可能已经把结果回填进 Redis 了
        CachedProductDetail doubleCheck = readRedis(productId);
        if (doubleCheck != null) {
            localFill(productId, doubleCheck.version(), doubleCheck.detail());
            // 不直接读 DB，等待回写 Redis 成功后读 Redis，除非预算耗尽才降级直接读库
            return doubleCheck.detail();
        }

        // 版本在读 DB 之前取，这样读库期间发生的写一定会让后续版本比较失败，回填被拒绝
        Long version = readVersion(productId);
        ProductDetailVO vo = loadFromDB(productId);

        if (vo == null) {
            // DB 也没有 → 说明真的不存在，写负缓存（带版本号回写，TTL 较短，默认 60s）
            // 没必要补布隆
            if (version != null) {
                tryFillNegative(productId, version);
            }
        } else {
            // DB 存在，先补布隆，这一步与回填成败无关，补上就能让后续请求在 L3 被放行
            bloom.markPresent(productId);
            if (version != null) {
                // 回填正缓存：Lua 里做「版本仍是 v0 才 SET」，期间有写提交就自动放弃
                tryFillPositive(productId, version, vo);
            }
        }
        return vo;
    } catch (InterruptedException e) {
        // 恢复中断标志（否则中断信号被吞掉，上层线程池无法感知）
        Thread.currentThread().interrupt();
        // 被中断同样不等于「商品不存在」：降级直读 DB，不写缓存
        return loadFromDB(productId);
    } finally {
        if (locked && lock.isHeldByCurrentThread()) {
            lock.unlock();
        }
    }
}
```

读商品详情的步骤：

1.先读本地 Caffeine

2.读 Redis 缓存，如果读到了就回填本地 localFill（带上从 Redis 中读到的版本号 version 和本地的 watermark 进行对比）

3.如果布隆过滤器已经预热就用布隆过滤器拦截 productId 对应商品不存在的情况，并回写负缓存

4.抢分布式锁，如果没抢到锁就进入 awaitInflightFill 方法（在有限预算时间内尝试读 Redis，如果失败，读 MySQL 兜底）

5.如果抢到锁，先 double-check 尝试先读 Redis，接着再去 DB 读，如果 DB 也没有就是真没有，补负缓存，如果 DB 有就先补布隆再回填正缓存（用到的 version 是读 DB 之前取的）

6.释放分布式锁

### ✔️回写正缓存——tryFillPositive

```java
private void tryFillPositive(Long productId, long version, ProductDetailVO vo) {
    // TTL = 3600 + random(0..599)
    // 抖动只加在正缓存上：应对 "一批商品同一秒写入、同一秒集体过期"
    long ttl = CacheConstants.PRODUCT_DETAIL_TTL + ThreadLocalRandom.current().nextLong(600);
    try {
        String payload = CachedProductDetail.positive(version, vo).toJson();
        // 先回写 Redis
        // Lua 内比较 "版本号仍是 v0"，是才 SET
        if (cacheStore.fillIfVersionMatches(productId, version, payload, ttl)) {
            localFill(productId, version, vo); // 回写本地缓存
            log.info("[ProductDetail] loaded from DB | productId={} | skus={} | version={}",
                    productId, vo.getSkus() == null ? 0 : vo.getSkus().size(), version);
        } else {
            // 读 DB 期间有写提交：不能用旧值污染缓存，本次直接放弃
            log.info("[ProductDetail] fill skipped, version advanced during DB read"
                    + " | productId={} | expectedVersion={}", productId, version);
        }
    } catch (Exception e) {
        // 回填失败不能把异常抛回请求链路
        log.warn("[ProductDetail] positive fill failed | productId={} | {}", productId, e.getMessage());
    }
}
```

##### 回写 Redis——fillIfVersionMatches

```java
boolean fillIfVersionMatches(Long productId, long expectedVersion, String payload, long ttlSeconds) {
    Long result = redisTemplate.execute(
            FILL_IF_VERSION_MATCHES,
            List.of(versionKey(productId), detailKey(productId)),
            String.valueOf(expectedVersion), payload, String.valueOf(ttlSeconds));
    return result != null && result == 1L;
}
```

redisTemplate.execute() 方法：

| 形参 | 声明类型 | 本次调用实参 | 脚本内引用形式 |
| - | - | - | - |
| script | RedisScript<Long> | FILL_IF_VERSION_MATCHES | 整个脚本体 |
| keys | List<K> | List.of(versionKey, detailKey) | KEYS[1]/KEYS[2] |
| args | Object... | expectedVersion, payload, ttlSeconds | ARGV[1] / [2] / [3] |

脚本本体 

```java
private static final DefaultRedisScript<Long> FILL_IF_VERSION_MATCHES = new DefaultRedisScript<>(
        "local cur = redis.call('GET', KEYS[1]) or '0' " +
                "if cur ~= ARGV[1] then return 0 end " +
                "redis.call('SET', KEYS[2], ARGV[2], 'EX', ARGV[3]) " +
                "return 1",
        Long.class);
```

##### 回写本地缓存——localFill

```java
private void localFill(Long productId, long version, ProductDetailVO vo) {
    Long watermark = watermarks.getIfPresent(productId);  // 第一次检查：防止数据已更新仍回写旧值
    if (watermark != null && watermark > version) {
        return;                                 
    }
    localCache.put(productId, vo == null
            ? CachedProductDetail.negative(version)
            : CachedProductDetail.positive(version, vo));
    watermark = watermarks.getIfPresent(productId);  // 第二次检查
    if (watermark != null && watermark > version) {
        localCache.invalidate(productId);         
    }
}
```

第二次检查具体防的是什么：

假设有两个线程 A、B，A 线程先去 DB 拿数据，拿到的是第 n 版，然后开始回写本地缓存，期间线程 B 更新了数据库，去本地缓存中 invalidate(productId) 删除旧值，此时如果 A 回写还未完成，B 的删除操作就失去作用，旧值会被 A 重新写回。

在 A 写完后再检查一遍就能预防上述情况

### ✔️回写负缓存——tryFillNegative

```java
private boolean tryFillNegative(Long productId, long version) {
    try {
        // 同一个信封，只是正文用 {"n":true} 表示查无此商品，不另造哨兵串
        String payload = CachedProductDetail.negative(version).toJson();       // {"v":7,"n":true}
        // TTL 是 60 秒，比正缓存短得多
        if (cacheStore.fillIfVersionMatches(productId, version, payload, negativeCacheSeconds)) {
            // 注意在 if 里面：Redis 拒绝了，L1 也不许写空值
            localFill(productId, version, null);      // 第三个参数传 null，localFill 内部转成负缓存信封
            return true;                              // 结论有效，可以被渲染成 404
        }
    } catch (Exception e) {
        log.warn("[ProductDetail] negative fill failed | productId={} | {}", productId, e.getMessage());
    }
    return false;                            
}
```

### 一些读方法

readRedis

```java
// 读 L2 并检查本地水位线。Redis 读失败按未命中处理，让请求继续回源 DB
private CachedProductDetail readRedis(Long productId) {
    CachedProductDetail cached;
    try {
        cached = CachedProductDetail.fromJson(cacheStore.getPayload(productId));
    } catch (Exception e) {
        log.warn("[ProductDetail] redis read failed, falling back to DB | productId={} | {}", productId, e.getMessage());
        return null;
    }
    if (cached == null) {
        return null;
    }
    Long watermark = watermarks.getIfPresent(productId);
    if (watermark != null && watermark > cached.version()) {
        return null;
    }
    return cached;
}
```

readLocal

```java
// 读 L1，并按本地水位线判断是否已经过期
private CachedProductDetail readLocal(Long productId) {
    CachedProductDetail cached = localCache.getIfPresent(productId);
    // 这里不是负缓存，负缓存被存成一个 CachedProductDetail 对象，里面的 detail 字段为 null
    if (cached == null) {
        return null;
    }
    Long watermark = watermarks.getIfPresent(productId);
    if (watermark != null && watermark > cached.version()) {
        localCache.invalidate(productId);
        return null;
    }
    return cached;
}
```

readVersion

```java
// 读版本，Redis 不可用返回 null，跳过缓存回填
private Long readVersion(Long productId) {
    try {
        return cacheStore.version(productId);
    } catch (Exception e) {
        log.warn("[ProductDetail] version read failed, skip cache fill | productId={} | {}", productId, e.getMessage());
        return null; 
    }
}
```

## 写入——ProductWriteService

### 更新商品——update

```java
@Transactional
public void update(Long productId, ProductSaveRequest req) {
    validate(req, false);
    ProductSpu existing = spuMapper.selectById(productId);
    if (existing == null) {
        throw BizException.notFound("商品不存在"); // 抛异常，事务回滚，afterCommit 根本不会注册，也就不会发失效
    }
    ProductSpu spu = new ProductSpu();
    spu.setId(productId);
    applyTo(spu, req);
    spuMapper.updateById(spu);
    if (req.getSkus() != null && !req.getSkus().isEmpty()) {
        updateSkus(productId, req.getSkus());
    }

    invalidateAfterCommit("UPDATE", productId);
    log.info("[ProductWrite] updated | id={}", productId);
}
```

### 删除商品——delete

```java
// 软删 SPU 及其 SKU
@Transactional
public void delete(Long productId) {
    ProductSpu existing = spuMapper.selectById(productId);
    if (existing == null) {
        // 重复删不推进版本
        throw BizException.notFound("商品不存在"); 
    }

    List<Long> skuIds = skuMapper.selectBySpuId(productId).stream().
map(ProductSku::getId).collect(Collectors.toList());
    if (!skuIds.isEmpty()) {
        skuMapper.deleteBatchIds(skuIds); // 先删子表
    }
    spuMapper.deleteById(productId);
    invalidateAfterCommit("DELETE", productId);
    log.info("[ProductWrite] deleted | id={} | skus={}", productId, skuIds.size());
}
```

## 商品变更消息发布——ProductCacheNotifier

### 登记"提交后再失效"的回调——invalidateAfterCommit

```java
private void invalidateAfterCommit(String op, Long productId) {
    // 有事务：就把失效动作登记到提交之后
    // 每事务：就立即执行失效
    if (TransactionSynchronizationManager.isSynchronizationActive()) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                invalidateNow(op, productId);   // ← 这行在 COMMIT 之后才被框架回调
            }
        });
    } else {
        // 没有事务：没有「提交」可等，立即执行（单测裸调走这里）
        invalidateNow(op, productId);
    }
}
```

### invalidateNow

```java
private void invalidateNow(String op, Long productId) {
    Long version = null;   // 初值 null 有三重含义
    try {
        // 一段 Lua 脚本：版本号加 1，续期，删除就数据，返回新版本号
        version = productDetailService.invalidateRedis(productId);  
    } catch (Exception e) {
        // 如果 Redis 失效
        log.error("[ProductWrite] cache version bump failed — Redis invalidation degraded" + " | op={} | id={} | {}", op, productId, e.getMessage());
        // 异常不再继续向上抛出
        // Redis 里那份旧数据只能等 1h TTL，或等下一次成功的写
    }

    try {
         productDetailService.onProductChanged(op, productId, version);
    } catch (Exception e) {
        log.error("[ProductWrite] local cache invalidation failed | op={} | id={} | {}", op, productId, e.getMessage());
    }

    notifier.publish(op, productId, version);
}
```

##### 涉及到的 Lua 脚本本体

```lua
local v = redis.call('INCR', KEYS[1])
redis.call('EXPIRE', KEYS[1], ARGV[1])
redis.call('DEL', KEYS[2])
return v
```

其中 KEYS[1]：versionKey(productId)，KEYS[2]：detailKey(productId)，ARGV[1]：CacheConstants.PRODUCT_DETAIL_VERSION_TTL

## 问题

### 商品信息的存储结构

采用 SPU + SKU 两级模型：一个 SPU（商品主体）对应多个 SKU（具体规格）

##### 商品 SPU 表，主体信息

| 字段 | 类型 | 含义 |
| ---- | ---- | ---- |
| id | BIGINT 主键 | 雪花 ID（ASSIGN_ID 生成） |
| title | VARCHAR(256) | 商品标题 |
| category_id | BIGINT | 品类 ID，有索引 |
| brand_id | BIGINT | 品牌 ID |
| description | TEXT | 商品描述 |
| main_image | VARCHAR(512) | 主图 URL |
| status | TINYINT | 0 下架 / 1 上架 |
| create_time / update_time | DATETIME | 创建、更新时间 |
| deleted | TINYINT(1) | 逻辑删除标记，0 未删 |

| 索引名 | 字段 | 类型 | 服务的查询场景 |
| ---- | ---- | ---- | ---- |
| PRIMARY | id | 主键 | 按商品 ID 查详情 |
| idx_category | category_id | 普通索引 | 按品类筛选/列表 |
| idx_status | status | 普通索引 | 过滤上架/下架商品 |

##### 商品 SKU 表，规格信息

| 字段 | 类型 | 含义 |
| ---- | ---- | ---- |
| id | BIGINT 主键 | SKU 雪花 ID |
| spu_id | BIGINT | 所属 SPU，有索引 |
| title | VARCHAR(256) | 规格标题（如「黑色 / 128G」） |
| price | DECIMAL(10,2) | 售价 |
| original_price | DECIMAL(10,2) | 原价（划线价） |
| stock | INT | 总库存 |
| locked_stock | INT | 锁定库存（下单未支付占用） |
| sale_count | INT | 销量 |
| image | VARCHAR(512) | 规格图片 |
| attributes | JSON | 规格属性（颜色、容量等键值对） |
| create_time / update_time | DATETIME | 创建、更新时间 |
| deleted | TINYINT(1) | 逻辑删除标记 |

| 索引名 | 字段 | 类型 | 服务的查询场景 |
| ---- | ---- | ---- | ---- |
| PRIMARY | id | 主键 | 按 SKU ID 定位规格 |
| idx_spu | spu_id | 普通索引 | 查某 SPU 下全部 SKU（详情页主查询） |
| idx_price | price | 普通索引 | 按价格排序/区间筛选 |

### 缓存中存储的内容有什么

##### 长缓存(Redis 存 JSON，本地 Caffeine 存对象)

Key：product:detail:v2:{spuId}

TTL：Redis 侧正缓存 1 小时 + 0~600s 随机抖动，负缓存 60 s；本地 Caffeine 正负缓存都是 30s。

```plaintext
// 正缓存
{
  "v": 3,
  "d": {
    "id": 1001,
    "title": "商品标题",
    "categoryId": 20,
    "description": "商品描述",
    "mainImage": "https://.../main.jpg",
    "status": 1,
    "minPrice": 99.0,
    "maxPrice": 199.0,
    "totalSaleCount": 128,
    "skus": [
      {
        "id": 100101,
        "title": "黑色 / 128G",
        "price": 99.0,
        "originalPrice": 129.0,
        "stock": 20,
        "image": "https://.../sku1.jpg",
        "attributes": "{\"颜色\":\"黑色\",\"容量\":\"128G\"}"
      }
    ]
  }
}
// 负缓存不写 d 字段，n 字段为 true
```

##### 版本计数器

Key：product:detail:ver:{spuId}；内容：当前版本号；TTL 24h。写时 INCR，回填时 Lua 比较裁决

##### 短缓存(库存/销量短快照，只存在于 Redis)

Key：product:stock:{spuId}；内容：Snapshot 快照对象；TTL：5 秒

```plaintext
{
    "total": 总销量,
    "items": {"skuId1": 库存1, "skuId2": 库存2}
}
```

##### 本地水位线

productId → 最大版本号；容量 5 万条，TTL 10 分钟

### 为什么不把库存/销量也放进 1 小时的长缓存？

商品详情里有两类字段，变更频率和缓存诉求完全不同，所以拆成两份缓存：

1.静态字段：标题、价格区间、SKU 属性、主图、类目。偶尔修改，适合 1 小时长缓存

2.易变字段：库存、销量。下单锁定、支付扣减、取消归还、退款回补时高频变化，适合 5 s 短缓存

如果把库存/销量塞进 1 小时的长缓存，数据高频变化，就要频繁地失效整个长缓存(删缓存简单、幂等、不造脏数据，改缓存要处理并发和两级同步)，热点商品就会反复出现缓存击穿问题。

所以做法是把库存、销量单独拆成一份短 TTL 快照，查库的瞬间，把每个 SKU 的库存读成 `skuId → 库存` 映射，各 SKU 销量求和成一个总销量，打包成快照，写进 Redis，5 秒内就一直用这份数字，不会跟着订单链路的实时扣减、归还再变，5 秒后快照过期，下一次有人读，再重新查一次库，生成一份新的快照。

要展示商品信息时，先把长缓存里的共享 VO 深拷贝出一份副本，用快照覆盖副本对应字段，再返回副本。

### 这份库存/销量数据是实时的吗，最长会延迟多久，为什么可以接受这个延迟？

最长会延迟 5 s，业务上，库存差个几秒通常不影响导购浏览，真正扣减库存、防超卖，走的是下单时数据库侧的原子条件更新，这份数据仅用于展示。

通过这个设计带来了长期稳定性：静态详情不被订单链路反复击穿，热点商品扛得住流量。

### Redis、DB 故障降级路径

##### Redis 不可用但 DB 正常

1. 读 Redis 详情正文：读失败按「未命中」处理，不报错，请求继续往下走：布隆判断 → 加锁 → 回源 DB。

2. 读版本号，版本号存在 Redis，读不到就返回 null，本次 DB 结果照常返回给用户，但跳过缓存回填（不写 Redis、不写本地）；
- 原因：拿不到版本就无法判断数据新旧，宁可这次不缓存，也不把旧值写进去。

3. 库存快照，快照读 Redis 失败，降级直接查 DB 生成，快照写回 Redis 失败也只记日志，下次读再查库。

4. 分布式锁，锁基于 Redis，Redis 挂了大概率抢不到锁，按「抢不到锁」处理：降级直读 DB，只读不写缓存。

##### 二者同时不可用

只有本地 Caffeine 里最近 30 秒访问过的热点商品还能命中

### 缓存穿透一般怎么解决？布隆过滤器的原理是什么，它为什么会有误判，能不能删除元素？你在启动阶段如果数据库抖动导致布隆预热失败，这时候还能不能用布隆拦截？为什么？

用布隆过滤器(布隆参数：预期 10 万商品、误判率 1%)。

布隆过滤器是一种空间高效的概率型集合结构，用来快速判断 "一个 ID 有没有可能存在"。
判定 "不存在" 就一定 "不存在"，判定 "存在"只是可能存在，仍要回源 DB 确认。

底层是一个 bit 数组 + 多个哈希函数。
添加元素时用 k 个哈希函数算出 k 个位置，把对应 bit 置 1。
查询元素时同样算 k 个位置，有任意一个 bit 是 0 → 一定不存在。
一个 bit 位可能被多个元素共享，所以不能安全地移除某个元素；
不存在的元素，其哈希位恰好都被别人置 1，会被误判为存在。

之所以一定要预热成功才能用于拦截是因为：如果过滤器还没从 DB 把真实 ID 装载进来，bit 位几乎全是 0，绝大多数真实商品都会被误判成「不存在」。

另外由于布隆不能移除元素，所以通过定时整体重建过滤器(构建成功才整体替换)来对齐 DB

### 查一个不存在的商品 ID，怎么防止它每次都打到数据库？负缓存存在 Redis 里用什么标识「这是空结果」？

负缓存+布隆过滤器。负缓存是指 DB 里查不到对应商品时，把 "不存在" 这个结论也缓存下来。

项目中缓存信封(内存中存对象，Redis 中存 JSON 字符串)是 `{v: 版本, n: 是否负缓存, d: 数据}` 结构：负缓存用信封里的 `detail == null`(不写 d 字段) 表示，`n = true` 标记。 

### 为什么负缓存的过期时间要比正缓存短，短到多少合理？如果负缓存没清，新上架的商品会发生什么？

Redis 侧负缓存 TTL：60 秒，正缓存 TTL：1 小时 + 0~600 秒随机抖动(防雪崩)。

60 s 既能挡住短时间内对无效 ID 的反复穿透，又不会把新商品挡太久。

走正规写路径的新商品，写库提交后会主动清掉这条负缓存；只有绕过写路径直接改库，才需要等这 60 秒过期

### 什么是缓存击穿？单机的 synchronized 为什么解决不了集群下的击穿问题？

缓存击穿指的是：某个热点商品的缓存刚好失效（过期或被删），一瞬间大量并发请求同时发现缓存没命中，一起回源打到数据库，DB 瞬时承压，可能被压垮。

`synchronized`、`ReentrantLock` 这类 JVM 锁，锁的是单个进程内的对象监视器，互斥范围只在这一台实例内部。
集群部署时有 N 台实例，请求被负载均衡分散到不同机器，每台实例内部都串行，但跨实例之间互不感知，结果 N 台机器各自放一批线程同时打 DB，击穿照样发生。要让所有实例在同一把锁上排队，必须有一个所有实例都能访问的共享存储来协调 —— 这里用 Redis + Redisson。

### 分布式锁的粒度、等待时间、持锁时间分别是怎么考虑的？

项目中分布式锁是商品粒度（只互斥同一个商品的并发回源，不同商品之间不互相阻塞）

等待时间 1000 ms（一次 DB 回源通常毫秒级，正常情况下持锁线程很快释放，后来者短时间内就能等到，设太长会让请求线程排队积压）

持锁时间 10000 ms（必须显式传 leaseTime，不传的话 Redisson 看门狗会后台持续给锁续期，一直续到进程结束；一旦某条路径漏了 unlock，这个商品的锁就永久不释放，别人永远抢不到。10 秒覆盖一次 DB 查询 + 缓存回填的正常耗时足够，又能在持锁线程出问题时兜底自动释放。）

### 拿到锁之后为什么还要再查一次缓存？

之所以要 Double-Check 是因为：线程在等锁期间可能已经有回源线程把缓存回填了，如果拿到锁直接再查 DB，就重复回源了。Double-Check 发现 Redis 已有值就直接返回，不再查 DB。

### 如果一直抢不到锁会怎么处理？

抢锁失败，log.warn 记录锁竞争，loadFromDB(productId) 直读 DB 返回。

抢不到锁不代表商品不存在，说明有人正在回源，降级直读 DB，不回写缓存（实现兜底保可用的目的就够了）

### 最前面那层本地缓存是用什么实现的，容量和过期时间怎么配置的？为什么要有本地缓存这一层？本地缓存的局限是什么？

本地缓存是部署在应用进程内存里的一层缓存(存储商品详情和版本号)，本项目用 Caffeine 实现。最多 5000 条商品详情/版本号，商品详情写入后 30 秒过期，版本号则是 10 分钟。

容量 5000：本地缓存只扛热点，全量商品放不进 JVM 内存，超出按 W-TinyLFU 淘汰冷门条目

过期 30 s：本地缓存多实例间同步比较困难，设置为 30 s 既能挡住瞬时重复读，又压低了一致性风险

##### 本地缓存的作用

1.提升速度：读的是 JVM 内存，不走网络，没有 Redis 往返延迟，热点商品直接命中返回

2.减轻 Redis 压力：高频重复读在本地就挡掉了，不用每次都打 Redis

##### 本地缓存的局限

1.多实例间并不同步

2.容量受 JVM 内存限制，不能放全量数据，只缓存热点

3.进程重启缓存就空了，冷启动后要重新回源预热

### 集群部署下本地缓存的数据一致性怎么保证？

1.写路径主动失效本实例 + 广播通知其它实例

写库事务提交后：Redis 版本 +1、通过 Lua 原子命令删除商品正文数据->清理实例本地 Caffeine->RocketMQ 广播变更事件，其他实例收到后清各自本地缓存

2.版本号 + 本地 "水位线" 兜底

设想一个场景：

有3个线程：A、B、C

A：本地未命中、Redis 未命中，抢到锁

A：读版本号，此时还是 v1；回源 DB，拿到旧内容 v1

C：提交 v2，Redis 版本 INCR 成 v2、删详情，广播消息发出

B：收到广播，执行失效——有水位线：水位线推到 v2，清本地；无水位线：只清本地

A：进入 localFill 第一次查水位线（还没收到广播/水位线不存在），通过

A：put v1 条目进本地 Caffeine

A：第二次查水位线——有水位线：看到 v2 > v1，立即 invalidate 删掉；无水位线：没有参照可比，旧条目留在本地

有了水位线之后就能预防上述写入旧值的问题

### 什么是"水位线"？为什么要有它？

水位线是本实例在本地内存维护的一张表：

每个商品在 Redis 里有一个版本计数器，写一次数据版本就 +1。缓存信封里也带着写入时的版本号。

设想一个场景：

线程 A 从 DB/Redis 读到一个旧版本数据，准备写本地缓存，线程 B 收到失效事件，清掉本地旧条目，线程 A 才把手里那份旧值 put 进本地缓存

结果就是本地缓存又留下一条旧值，而且没有后续事件再来修它，只能等 30 秒 TTL。本地缓存虽然短，但这个窗口内读到的就是脏数据。

水位线是一条过期判定标准：**待写入（或已缓存）条目的版本号 ≤ 水位线，说明这是已失效的旧数据，拒绝。**

##### 项目中用到 "水位线" 的地方

1. 读本地时校验：缓存条目版本 < 水位线，说明已被更新的失效淘汰，清掉按未命中处理。

2. 写本地前校验：水位线已高于待写入版本，直接放弃写入。

3. 写本地后再校验：覆盖「第一次检查之后、put 之前」恰好到达失效事件的窗口；若水位线已变高，立即删掉刚写的条目。

### 介绍一下缓存击穿，是怎么解决的？

把 "查 DB + 回填缓存(Redis + 内存)" 这个动作变成同一时刻只有一个请求能做，防止缓存击穿（即一瞬间有大量请求同时进来查这个商品，DB 连接池瞬间被打爆）

### 热点商品缓存失效的瞬间你怎么避免大量请求同时打到数据库？加了分布式锁之后，拿到锁为什么还要再查一次缓存？

采用旁路缓存模式(Cache Aside)。读的时候缓存里没有就回源 DB 再写缓存；写的时候先更新数据库，再删除缓存。

### 商品更新后，缓存失效的完整顺序是什么？为什么放在事务提交后？

1. Redis 版本 +1、删详情正文（一条 Lua 原子完成）

2. 清本实例本地 Caffeine

3. RocketMQ 广播变更事件，其他实例收到后清各自本地

提交后再失效，保证「DB 已是新值，缓存才被清」

### 版本号在回填时怎么起作用？为什么要用 Lua？

读线程回源前先读当前版本 v0，查完 DB 回填 Redis 时，用 Lua 做「版本仍是 v0 才写入」的比较。如果读 DB 期间有写提交，版本已变 v1，回填直接被拒绝，不会把旧值塞回去。

Lua 把「比较版本 + 写入」放在 Redis 端原子执行，避免比较和写入之间被其他写请求穿插(A 线程比较 version 后通过准备写入，期间 B 线程写入 version+1)。写路径的「版本 +1、删详情」同样是一条 Lua，两步不可分割。

### 写路径某一步失败了怎么办？

每一步失败只记日志，不把异常抛回 afterCommit。

Redis 抛异常：本地照清、广播照发，Redis 存的数据则只能等 TTL 到了自己失效或是下一次成功写入（不用担心版本号少 +1，版本 +1 和删详情是同一条 Lua，要么都成功、要么都不执行。）

本地失效失败：不影响广播，其他实例仍能被通知

广播发送失败：生产者有异步重试，最终由本地 30 秒短 TTL 兜底

### 广播消息丢了或延迟怎么办？

消息有延迟或丢了的兜底是本地 30 秒 TTL，旧值最多停留半分钟自然过期，如果旧值在广播消息到达前写入，通过水位线校验保持一致

### 为什么是删除缓存，而不是更新缓存

1.缓存值是多表聚合的视图（SPU + 多个 SKU 拼出来的 VO），改一个 DB 字段要精确更新整个 VO，不如删了让下次读请求重新拼

2.直接更新缓存有并发竞态：两个写请求交错时，缓存和 DB 的顺序可能反

### 本项目使用的是什么缓存模式？还有其它缓存模式吗？

本项目使用的是 Cache Aside（旁路缓存）。主流还有 Read-Through、Write-Through、Write-Behind 三种。

##### Cache Aside 旁路缓存

读：先查缓存，命中返回；未命中查 DB，再把结果回填缓存

写：先更新 DB，再删除缓存（不是更新缓存）

优点：

1.应用直接控制缓存读写，逻辑透明

2.读多写少场景命中率高

3.缓存宕了可降级直查 DB

缺点：

1.首次未命中有 DB 回源压力

2.读写并发下有短暂不一致窗口，要靠版本号 / 失效策略兜底

##### 其它几种模式

Read-Through：缓存未命中时由缓存层自己加载 DB，应用不感知回源

Write-Through：写缓存时同步写 DB，强一致，但写慢

Write-Behind：先写缓存就返回，后台异步落 DB，吞吐高但可能丢数据
