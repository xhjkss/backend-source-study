package com.xhj.mq.client.java.message;

import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageView;
import com.xhj.mq.model.message.ReceiptHandle;

import lombok.Getter;
import lombok.Setter;

/**
 * MessageViewImpl
 *
 * @author XJks
 * @description SDK 收到协议响应后创建的消费视图；共用内容字段，不复制另一份消息正文。
 * <p>对应 {@link org.apache.rocketmq.client.java.message.MessageViewImpl} 的本地次数状态；
 * 业务异常只保留在客户端，不进入 common、Broker 状态或协议。
 */
public final class MessageViewImpl extends MessageView {
    /**
     * 最近一次业务尝试的原始异常，仅用于客户端诊断和失败文本上报。
     * <p>
     * TODO:
     *  <ol>
     *  <li>创建入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#receive(String, com.xhj.mq.model.message.MessageQueue, int, long) ClientManagerImpl.receive} → {@link com.xhj.mq.protocol.converter.ClientProtocolConverter#toMessageView ClientProtocolConverter.toMessageView} → MessageViewImpl 构造器；初始 null。
     *  </li>
     *  <li>业务尝试根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link com.xhj.mq.client.java.impl.consumer.StandardConsumeService#consume StandardConsumeService.consume} 或 {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#consume FifoConsumeService.consume} → {@link com.xhj.mq.client.java.impl.consumer.ConsumeService#consume(MessageView, java.time.Duration) ConsumeService.consume} → 工作线程 {@link com.xhj.mq.client.java.impl.consumer.ConsumeTask#call() ConsumeTask.call}，调用监听器前先 setConsumeThrowable(null)。
     *  </li>
     *  <li>同一次 {@link com.xhj.mq.client.java.impl.consumer.ConsumeTask#call() ConsumeTask.call} 中，监听器抛出的 Throwable 被原样保存；未返回 SUCCESS 时保存说明该结果的 IllegalStateException。若 FIFO 再试，下次 call 会先清空，因此它不是历史异常列表。
     *  </li>
     *  </ol>
     *  业务失败经 failureConsumer 写入消费者首个诊断；FIFO 最终失败时 {@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#forwardMessageToDeadLetterQueue PushConsumerImpl.forwardMessageToDeadLetterQueue} 读取最新异常并转为文本上报。普通失败仅调整不可见时间，不上传此字段；确认失败不覆写成监听器异常。
     */
    @Getter
    @Setter
    private Throwable consumeThrowable;

    /**
     * 网络响应中的领取身份只创建一次，本地重试不生成新领取。
     */
    public MessageViewImpl(
            String messageId, Message message, ReceiptHandle receiptHandle, int deliveryAttempt) {
        super(messageId, message, receiptHandle, deliveryAttempt);
    }

    /**
     * 对应上游本地重试计数；不发 RPC、不修改服务端计数。
     * <p>
     * TODO:
     *  <ol>
     *  <li>初值根入口：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 接收链 → {@link com.xhj.mq.client.java.impl.ClientManagerImpl#receive(String, com.xhj.mq.model.message.MessageQueue, int, long) ClientManagerImpl.receive} → {@link com.xhj.mq.protocol.converter.ClientProtocolConverter#toMessageView ClientProtocolConverter.toMessageView}，构造时把响应中的 deliveryAttempt 交给父类保存。
     *  </li>
     *  <li>唯一自增链：{@link com.xhj.mq.client.java.impl.consumer.PushConsumerImpl#start() PushConsumerImpl.start} 消费链 → {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#consume FifoConsumeService.consume} → {@link com.xhj.mq.client.java.impl.consumer.FifoConsumeService#consumeIteratively FifoConsumeService.consumeIteratively} → {@link com.xhj.mq.client.java.impl.consumer.ConsumeTask#call() ConsumeTask.call} 返回 FAILURE → {@link com.xhj.mq.client.java.impl.consumer.ProcessQueueImpl#eraseFifoMessage ProcessQueueImpl.eraseFifoMessage} 检查尚未耗尽 → 调用本方法，再安排延迟业务。
     *  </li>
     *  </ol>
     *  实际修改的是父类 {@link MessageView#deliveryAttempt MessageView.deliveryAttempt}；自增发生在安排下一次尝试之前。若之后任务被拒绝/取消，不代表监听器已执行那一次。普通消息重新领取会创建新的视图，Ack/续期/结果 RPC 重试都不自增。
     */
    public int incrementAndGetDeliveryAttempt() {
        return ++deliveryAttempt;
    }
}
