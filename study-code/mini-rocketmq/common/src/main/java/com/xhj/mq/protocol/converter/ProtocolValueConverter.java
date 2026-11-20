package com.xhj.mq.protocol.converter;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;

import java.time.Duration;

/**
 * ProtocolValueConverter
 *
 * @author XJks
 * @description 转换两端共用的消息、队列和时间值；不依赖 Broker 配置或客户端调度。
 * <p>这里只转换对象字段；Protobuf 字节编解码由生成代码与 gRPC 完成。
 */
public final class ProtocolValueConverter {
    /**
     * 工具类不创建实例。
     */
    private ProtocolValueConverter() {}

    /**
     * 转换正文，保留 messageGroup 和 deliveryTimestamp 各自是否填写。
     *
     * TODO:messageGroup 的 Java 属性名对应 Proto 的 message_group，不是 consumer_group。
     *   生产者发送和 Broker 返回领取响应都会调用本方法；非 null 才 setMessageGroup，所以既保留原值，也保留是否填写。这里映射模型字段，真正的字节编解码由生成代码与 gRPC 完成。
     */
    public static com.xhj.mq.protocol.Message toProtocolMessage(Message message) {
        ByteString body = ByteString.copyFrom(message.getBody());
        com.xhj.mq.protocol.Message.Builder builder =
                com.xhj.mq.protocol.Message.newBuilder().setTopic(message.getTopic()).setBody(body);
        if (message.getMessageGroup() != null) {
            builder.setMessageGroup(message.getMessageGroup());
        }
        if (message.getDeliveryTimestamp() != null) {
            Timestamp deliveryTimestamp = toTimestamp(message.getDeliveryTimestamp());
            builder.setDeliveryTimestamp(deliveryTimestamp);
        }
        com.xhj.mq.protocol.Message protocolMessage = builder.build();

        return protocolMessage;
    }

    /**
     * 转换为不可变消息，重新执行本地模型的参数校验。
     *
     * TODO:Broker 收到发送请求、SDK 收到领取响应，都会沿本方法还原 Message.messageGroup。
     *   hasMessageGroup=false 时返回 null；getter 在未设置时返回空字符串，不能只用 getMessageGroup 推断存在性。显式设置空字符串会被 Message 构造器拒绝；转换过程不根据消费者组补一个消息组。
     */
    public static Message toMessage(com.xhj.mq.protocol.Message message) {
        return new Message(
                message.getTopic(),
                message.getBody().toByteArray(),
                message.hasMessageGroup() ? message.getMessageGroup() : null,
                message.hasDeliveryTimestamp()
                        ? toEpochMilli(message.getDeliveryTimestamp())
                        : null);
    }

    /**
     * 转换队列身份。
     */
    public static com.xhj.mq.protocol.MessageQueue toProtocolQueue(MessageQueue messageQueue) {
        com.xhj.mq.protocol.MessageQueue protocolMessageQueue =
                com.xhj.mq.protocol.MessageQueue.newBuilder()
                        .setBrokerName(messageQueue.getBrokerName())
                        .setTopic(messageQueue.getTopic())
                        .setQueueId(messageQueue.getQueueId())
                        .build();

        return protocolMessageQueue;
    }

    /**
     * 转换队列身份，不创建服务端消息队列。
     */
    public static MessageQueue toMessageQueue(com.xhj.mq.protocol.MessageQueue messageQueue) {
        return new MessageQueue(
                messageQueue.getBrokerName(), messageQueue.getTopic(), messageQueue.getQueueId());
    }

    /**
     * 将 Java 时长转换为协议中的 seconds/nanos；本 MQ 的期限和间隔必须非负。
     */
    public static com.google.protobuf.Duration toProtocolDuration(Duration duration) {
        if (duration.isNegative() || duration.getSeconds() > 315_576_000_000L) {
            throw new IllegalArgumentException("时长超出 Protobuf Duration 的非负范围");
        }
        com.google.protobuf.Duration protocolDuration =
                com.google.protobuf.Duration.newBuilder()
                        .setSeconds(duration.getSeconds())
                        .setNanos(duration.getNano())
                        .build();

        return protocolDuration;
    }

    /**
     * 解析协议时长；先校验范围，不能让 Java 自动把不合法 nanos 归一化。
     */
    public static Duration toDuration(com.google.protobuf.Duration duration) {
        if (duration.getSeconds() < 0
                || duration.getSeconds() > 315_576_000_000L
                || duration.getNanos() < 0
                || duration.getNanos() > 999_999_999) {
            throw new IllegalArgumentException("时长必须是合法的非负 seconds/nanos");
        }
        return Duration.ofSeconds(duration.getSeconds(), duration.getNanos());
    }

    /**
     * SDK 的 deliveryTimestamp 使用 Unix 毫秒；线上 Timestamp 使用秒和纳秒。
     */
    private static Timestamp toTimestamp(long millis) {
        long seconds = Math.floorDiv(millis, 1000);
        if (seconds < -62_135_596_800L || seconds > 253_402_300_799L) {
            throw new IllegalArgumentException("时间超出 Protobuf Timestamp 范围");
        }
        Timestamp timestamp =
                Timestamp.newBuilder()
                        .setSeconds(seconds)
                        .setNanos((int) Math.floorMod(millis, 1000) * 1_000_000)
                        .build();

        return timestamp;
    }

    /**
     * 本例按毫秒调度；拒绝无法精确表示的亚毫秒时间，避免截断后提前投递。
     */
    private static long toEpochMilli(Timestamp timestamp) {
        if (timestamp.getSeconds() < -62_135_596_800L
                || timestamp.getSeconds() > 253_402_300_799L
                || timestamp.getNanos() < 0
                || timestamp.getNanos() > 999_999_999
                || timestamp.getNanos() % 1_000_000 != 0) {
            throw new IllegalArgumentException("投递时间必须是合法且精确到毫秒的 Timestamp");
        }
        return timestamp.getSeconds() * 1000 + timestamp.getNanos() / 1_000_000;
    }
}
