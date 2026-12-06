# Shopmate1.0

## [多级缓存机制](docs/multi-level-cache.md)

## [RAG 知识库与检索](docs/rag.md)

## [订单库存](docs/order.md)

## [优惠券](docs/coupon.md)

# RAG 检索部分还差一点完成

## 后端文件结构分层及各文件对应功能

工程骨架：

pom.xml

shopmate-server/pom.xml

ShopMateApplication.java

common 公共层：

common/model/Result.java

common/exception/BizException.java

common/handler/GlobalExceptionHandler.java

common/filter/TraceIdFilter.java

基础设施：

docs/docker-compose.yml

docs/init-database.sql

config/MyBatisPlusConfig.java

resources/application.yml

user/model/entity/UserProfile.java

user/repository/UserProfileMapper.java

user/service/UserProfileService.java

user/controller/UserProfileController.java

product 域：

product/model/entity/ProductSpu.java

product/model/entity/ProductSku.java

product/model/vo/ProductDetailVO.java

product/model/dto/ProductSaveRequest.java

... ...

## 数据或请求的流转情况

### 一次对话请求

### 下单 --> 支付 --> 取消

```plaintext
POST /api/orders  {requestId, items, couponCode}
  ↓ AuthFilter 注入 userId（DTO 里没有 userId 字段）
  ↓ OrderService.createOrder() —— 一个本地事务内：
  ① 幂等三层裁决：
     先按 (user_id, request_id) 查库 ──→ 命中则直接返回原单
     Redis setIfAbsent("PENDING") ──→ 失败返回 409（并发重复请求）
     (user_id, request_id) 唯一索引兜底 ──→ 撞索引异常，回查原单返回
  ② 补全订单项快照（名称/单价取自 SKU，防后续改价）
  ③ 用券：门槛/有效期/券型/归属 四道校验
     → markUsed: WHERE status=0 CAS 核销并绑定订单
  ④ 锁库存：UPDATE sku SET locked_stock += n
            WHERE stock - locked_stock >= n
            → affected=0 抛"库存不足"（事务回滚）
  ⑤ 落订单(PENDING) + 订单项
  ⑥ 提交后：Redis 幂等键值从 PENDING 改成 orderNo
     （提交前写会让另一实例查不到单、删键重试、建两单；
      回滚则删键——DB 撤销 lockStock，应用侧不做二次释放）

POST /api/orders/{orderNo}/pay
  ↓ payOrder() —— 同一事务：
  ① 状态 CAS：UPDATE orders SET status=PAID WHERE order_no=? AND status=PENDING
     → affected=0 说明已被取消（或已支付），抛异常
     （支付与取消互斥就靠这条 SQL，无锁）
  ② 扣库存：UPDATE sku SET stock -= n, locked_stock -= n
            WHERE locked_stock >= n
            → 0 行抛异常，状态变更随事务一起回滚
  ③ 写一行 order_status_log（写不进则整笔回滚）

POST /api/orders/{orderNo}/cancel  （或超时任务触发）
  ↓ cancelOrder()：
  ① CAS：PENDING → CANCELLED（和支付抢同一 WHERE）
  ② 归还：locked_stock -= n WHERE locked_stock >= n
     → 0 行说明已归还过，记 warn 不抛（幂等容忍）
  ③ 退券：returnForOrder WHERE order_no=? AND status=1（天然幂等）
```

### 商品详情读

### 领券
