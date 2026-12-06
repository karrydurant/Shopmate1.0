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

common/model/Result.java：统一返回体（code/message/data），前后端唯一契约

common/exception/BizException.java

common/handler/GlobalExceptionHandler.java

common/filter/TraceIdFilter.java

基础设施：

docs/docker-compose.yml

docs/init-database.sql

config/MyBatisPlusConfig.java

resources/application.yml

## 数据或请求的流转情况

### 一次对话请求

### 下单 --> 支付 --> 取消
