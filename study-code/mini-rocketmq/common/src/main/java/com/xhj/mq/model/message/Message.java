package com.xhj.mq.model.message;

import lombok.Data;

import java.time.Instant;
import java.util.Objects;

/**
 * Message
 *
 * @author XJks
 * @description 两端与存储共用的不可变消息内容：目标 Topic、字节正文及可选分组和首次时间。
 * <p>字段固定且复制字节数组，发送后调用方不能改掉 Broker 保存的内容。
 *
 * TODO:先区分四个发送字段：topic 决定目标主题，body 是应用解释的字节内容，messageGroup 是 FIFO 顺序键，deliveryTimestamp 是首次可领取时间。
 *   Message 不包含消费者组、消息编号、队列位置或领取凭据。Broker 保存后给出 SendReceipt，消费者领取后得到包含本 Message 内容的 MessageView；它们不是另一种需要重复填写消息组的发送对象。
 */
@Data
public final class Message {
    /**
     * 消息所属主题。
     */
    private final String topic;

    /**
     * 消息正文；MQ 按字节保存和传输，由应用解释其内容。
     */
    private final byte[] body;

    /**
     * FIFO 路由键，由应用提供；普通和定时消息为 null。
     *
     * TODO:
     *  <ol>
     *  <li>生产者创建顺序消息时调用 {@link #Message(String, byte[], String)}，显式传入顺序键；它不从 body 自动提取，也不是消费者组名或消息唯一编号。
     *  </li>
     *  <li>发送转换：{@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toProtocolMessage(Message)} 读取本字段 → 生成类型 {@link com.xhj.mq.protocol.Message.Builder#setMessageGroup(String)}，对应 service.proto 的 optional string message_group。
     *  </li>
     *  <li>接收还原：{@link com.xhj.mq.protocol.converter.ProtocolValueConverter#toMessage(com.xhj.mq.protocol.Message)} 先检查 hasMessageGroup，再调用完整构造器保存字段；未设置时还原为 null。
     *  </li>
     *  <li>同一消费者组能接收多个不同消息组；消费进度属于消费者组，消息组只描述同一 Topic 内哪些消息需要保持顺序。消费者组不在本 Message 中，领取/确认请求另外携带 consumer_group。
     *  </li>
     *  </ol>
     *  本字段创建后不变，重试、确认和续期不会改它。FIFO Topic 必须有消息组、非 FIFO Topic 不接受它，这项约束由发送业务层按 Topic 类型检查，不由 optional 关键字保证。
     */
    private final String messageGroup;

    /**
     * 首次可投递的 Unix 毫秒时间戳；null 表示不定时，与消费后的不可见期限无关。
     */
    private final Long deliveryTimestamp;

    /**
     * 创建不可变的发送内容；长度上限由 Broker 检查。
     */
    public Message(String topic, byte[] body) {
        this(topic, body, null);
    }

    /**
     * 创建分组消息；同组在固定队列配置下进入同一队列。
     */
    public Message(String topic, byte[] body, String messageGroup) {
        this(topic, body, messageGroup, null);
    }

    /**
     * 创建定时消息；例如 {@code Message.scheduled(topic, body, Instant.now().plusSeconds(10))}。
     * 时间已过去时由 Broker 立即放行，不承诺监听器恰好在指定毫秒执行。
     */
    public static Message scheduled(String topic, byte[] body, Instant deliveryTime) {
        return new Message(
                topic,
                body,
                null,
                Objects.requireNonNull(deliveryTime, "deliveryTime").toEpochMilli());
    }

    /**
     * 保存协议中的完整发送内容；网络解码也经过这里，拒绝顺序分组与定时混用。
     *
     * @param deliveryTimestamp 首次可投递的 Unix 毫秒时间戳，非定时消息为 null
     */
    public Message(String topic, byte[] body, String messageGroup, Long deliveryTimestamp) {
        if (deliveryTimestamp != null && (deliveryTimestamp <= 0 || messageGroup != null)) {
            throw new IllegalArgumentException("定时时间必须为正数，且不能同时指定 messageGroup");
        }
        this.deliveryTimestamp = deliveryTimestamp;
        if (messageGroup != null && messageGroup.isBlank()) {
            throw new IllegalArgumentException("messageGroup 不能是空白字符串");
        }
        this.messageGroup = messageGroup;
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic 不能为空");
        }
        this.topic = topic;
        this.body = Objects.requireNonNull(body, "body").clone();
    }

    /**
     * 返回正文副本，不能通过返回的数组修改消息。
     */
    public byte[] getBody() {
        return body.clone();
    }

    /**
     * 返回正文的字节数，不为容量检查创建副本。
     */
    public int getBodySize() {
        return body.length;
    }
}
