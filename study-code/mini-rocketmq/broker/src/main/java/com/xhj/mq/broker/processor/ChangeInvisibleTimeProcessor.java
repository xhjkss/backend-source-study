package com.xhj.mq.broker.processor;

import com.xhj.mq.broker.BrokerController;
import com.xhj.mq.model.consumer.MessageDeliveryState;
import com.xhj.mq.model.message.ReceiptHandle;
import com.xhj.mq.proxy.grpc.v2.GrpcMessagingApplication;

import lombok.extern.slf4j.Slf4j;

/**
 * ChangeInvisibleTimeProcessor
 *
 * @author XJks
 * @description 处理消费失败后的延期和长任务续期；统一调整不可见时长并返回替代凭据。
 * <p>源码对照：{@link org.apache.rocketmq.broker.processor.ChangeInvisibleTimeProcessor}。
 * 本例不复制 RemotingCommand 与集群设施，直接使用共享消息模型；操作仍由处理器实现，而非回到 Controller 执行业务。
 * TODO:状态修改与磁盘检查点保存统一持有 brokerController 监视器。
 *  这把共享状态锁是本例存储适配，不是官方每队列锁的原样实现；不要给各处理器换成独立锁。
 */
@Slf4j
public class ChangeInvisibleTimeProcessor {
    /**
     * 所属 Broker，拥有共享存储、状态和其他处理器。
     */
    protected final BrokerController brokerController;

    /**
     * 对应上游处理器的 Controller 持有关系。
     */
    public ChangeInvisibleTimeProcessor(BrokerController brokerController) {
        this.brokerController = brokerController;
    }

    /**
     * 调整不可见时长产生替代凭据；续期时 SDK 更新本地映射，失败延期后 SDK 结束本次消费并解除登记。
     * <p>RPC 入口：{@link GrpcMessagingApplication#changeInvisibleDuration}。
     * <p>
     * TODO:
     *  <ol>
     *  <li>唯一业务根入口：{@link com.xhj.mq.proxy.grpc.v2.consumer.ChangeInvisibleDurationActivity#changeInvisibleDuration}
     *  → {@link com.xhj.mq.broker.processor.ChangeInvisibleTimeProcessor#changeInvisibleDuration}
     *  → getMessageDeliveryState
     *  → 替换 {@link com.xhj.mq.model.consumer.MessageDeliveryState#handle MessageDeliveryState.handle} 与 {@link com.xhj.mq.model.consumer.MessageDeliveryState#availableAt MessageDeliveryState.availableAt}。
     *  </li>
     *  </ol>
     *  不改 {@link com.xhj.mq.model.store.MessageConsumeProgress}、不保存检查点、不更改批次表；消费失败时 SDK 传重试间隔，续期时传新的处理时长。
     *
     * @param invisibleDurationNanos 从本次请求起计算的不可见时长；0 表示允许立即重新领取，不传客户端时钟绝对值
     */
    public ReceiptHandle changeInvisibleDuration(
            String group, ReceiptHandle receiptHandle, long invisibleDurationNanos) {
        synchronized (brokerController) {
            // 1. 核对当前领取仍有效，并校验客户端请求的不可见时长。
            MessageDeliveryState messageDeliveryState =
                    brokerController.getMessageDeliveryState(group, receiptHandle);
            brokerController.checkActiveDelivery(receiptHandle, messageDeliveryState);
            if (invisibleDurationNanos < 0 || invisibleDurationNanos > Long.MAX_VALUE / 4) {
                throw new IllegalArgumentException("不可见时长必须为合理非负值");
            }

            // 2. Broker 生成替代凭据并重设不可见期限；客户端后续确认必须使用新凭据。
            messageDeliveryState.setHandle(
                    brokerController.createReceiptHandle(
                            receiptHandle.getMessageQueue(), receiptHandle.getOffset()));
            messageDeliveryState.setAvailableAt(
                    brokerController.nanoTime() + invisibleDurationNanos);
            log.debug(
                    "BROKER_INVISIBLE_DURATION_CHANGED group={} queue={} offset={} invisibleDurationNanos={}",
                    group,
                    receiptHandle.getMessageQueue(),
                    receiptHandle.getOffset(),
                    invisibleDurationNanos);
            return messageDeliveryState.getHandle();
        }
    }
}
