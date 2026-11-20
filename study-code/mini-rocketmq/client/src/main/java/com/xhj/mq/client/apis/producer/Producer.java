package com.xhj.mq.client.apis.producer;

import com.xhj.mq.client.apis.ClientException;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.SendReceipt;

/**
 * 对应官方 Producer 的发送契约；不复制当前没有使用的事务、异步 API 或 SPI 构建器。
 */
public interface Producer {
    /**
     * 请求 Broker 保存一条消息；返回不表示消费者已处理。
     */
    SendReceipt send(Message message) throws ClientException;
}
