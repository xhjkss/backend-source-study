package com.xhj.mq.model.message;

import lombok.Data;

/**
 * MessageQueue
 *
 * @author XJks
 * @description 用 Broker 名称、Topic 名称和队列编号共同标识一条队列，不保存消息正文。
 * <p>本对象既在 Broker 内使用，也随回执、领取凭据传到客户端。客户端同时访问多个 Broker 时，
 * 不能靠服务端对象的包含关系判断所属节点，必须携带完整队列身份。
 * <p>例如 broker-a 与 broker-b 都有 events 的队列 0，只有 brokerName 不同才能区分这两条队列。
 * {@code com.xhj.mq.client.java.impl.ClientManager#receive}
 * 据此选择连接；消息正文由 {@code com.xhj.mq.store.MessageStore} 保存。
 */
@Data
public final class MessageQueue {
    /**
     * 所属 Broker 的逻辑名称，用于客户端选择连接；不是 Broker 对象引用，也不是 IP 或端口。
     */
    private final String brokerName;

    /**
     * 队列所属主题。
     */
    private final String topic;

    /**
     * 本 Broker 主题内从零开始的队列编号。
     */
    private final int queueId;
}
