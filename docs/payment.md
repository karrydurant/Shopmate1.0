# 支付

## 支付主链路

### markPaidAndAdvance

```java
private PaymentOrder markPaidAndAdvance(PaymentOrder payment, PayNotifyPayload payload) {
    LocalDateTime now = LocalDateTime.now();

    // 第一次 CAS：0 待支付 -> 1 成功
    int affected = paymentOrderMapper.markPaid(payment.getId(),
            PayStatus.CREATED.getCode(),
            PayStatus.SUCCESS.getCode(),
            paidTime, now);

    if (affected == 0) {
        
    }
}
```

##

