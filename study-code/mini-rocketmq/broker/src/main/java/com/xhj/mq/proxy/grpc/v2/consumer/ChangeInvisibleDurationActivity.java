package com.xhj.mq.proxy.grpc.v2.consumer;

import static com.xhj.mq.protocol.converter.ProtocolValueConverter.toDuration;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.protocol.ChangeInvisibleDurationRequest;
import com.xhj.mq.protocol.ChangeInvisibleDurationResponse;
import com.xhj.mq.protocol.Code;
import com.xhj.mq.proxy.grpc.v2.common.ResponseBuilder;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * ChangeInvisibleDurationActivity
 *
 * @author XJks
 * @description 对照上游同名 Activity，负责请求校验、协议模型转换与核心 Processor 调用。
 * <p>源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity}。
 * 官方继承 {@link org.apache.rocketmq.proxy.grpc.v2.AbstractMessagingActivity} 并使用 MessagingProcessor；
 * 本例裁剪该公共父类的设置与通道设施，直接调用同进程 BrokerController 的 Processor。
 */
@Slf4j
public class ChangeInvisibleDurationActivity {
    /**
     * 本地 Broker 装配入口；Activity 不持有投递状态或存储快照。
     */
    private final BrokerController brokerController;

    /**
     * 组装本例的本地 Broker 通道。
     */
    public ChangeInvisibleDurationActivity(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 调整本次领取的不可见时长并返回替代凭据；失败重试和续期共用此操作。
     * 源码对照：{@link org.apache.rocketmq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration(org.apache.rocketmq.proxy.common.ProxyContext, apache.rocketmq.v2.ChangeInvisibleDurationRequest)}。
     * 本例核心处理：{@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}；结果交回 Application，状态异常不在此转换成 SDK 异常。
     */
    public CompletableFuture<ChangeInvisibleDurationResponse> changeInvisibleDuration(
            ChangeInvisibleDurationRequest request) {
        CompletableFuture<ChangeInvisibleDurationResponse> responseFuture =
                new CompletableFuture<>();
        try {

            // 1. 读取领取身份与客户端请求的不可见时长。
            String group = request.getConsumerGroup();
            ReceiptHandle receiptHandle =
                    brokerController.findReceiptHandle(group, request.getReceiptHandle());
            Duration invisibleDuration = toDuration(request.getInvisibleDuration());
            long invisibleDurationNanos = invisibleDuration.toNanos();

            // 2. Broker 复核当前领取，更新期限并产生替代凭据；不递增领取次数。
            ReceiptHandle renewedHandle =
                    brokerController
                            .getChangeInvisibleTimeProcessor()
                            .changeInvisibleDuration(group, receiptHandle, invisibleDurationNanos);

            // 3. 新凭据作为响应结果返回，后续确认不能继续使用已被替换的旧令牌。
            ChangeInvisibleDurationResponse response =
                    ChangeInvisibleDurationResponse.newBuilder()
                            .setStatus(ResponseBuilder.getInstance().buildStatus(Code.OK, "OK"))
                            .setReceiptHandle(renewedHandle.getDeliveryId())
                            .build();
            responseFuture.complete(response);

        } catch (Throwable throwable) {
            responseFuture.completeExceptionally(throwable);
        }
        return responseFuture;
    }
}
