package com.xhj.mq.model.message;

/**
 * MessageType
 *
 * @author XJks
 * @description 消息类型；本例同一主题只接受 NORMAL、FIFO、DELAY 中的一种。
 */
public enum MessageType {
    /**
     * 各条消息独立执行，不承诺完成顺序。
     */
    NORMAL,
    /**
     * 使用 messageGroup 路由，并按队列批次和组内完成链保持顺序。
     */
    FIFO,
    /**
     * 发送时指定首次投递时间；到期后与普通消息一样并发消费、确认和重试。
     */
    DELAY
}
