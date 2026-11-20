package com.xhj.mq.model.store;

import com.xhj.mq.model.message.Message;

import lombok.Data;

/**
 * StoredMessage
 *
 * @author XJks
 * @description Broker 接收成功后保存的消息编号与不可变内容；队列和 offset 由所在队列及列表位置确定。
 * <p>保存和读取都使用这一种记录，不再创建 MessageState 或另一种读取包装。
 */
@Data
public final class StoredMessage {
    /**
     * Broker 分配的消息编号，重启后保持不变。
     */
    private final String messageId;

    /**
     * 唯一的消息内容模型；不在存储记录中重新定义正文、分组和首次时间。
     */
    private final Message message;
}
