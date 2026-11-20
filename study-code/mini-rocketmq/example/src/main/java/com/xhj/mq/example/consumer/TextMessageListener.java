package com.xhj.mq.example.consumer;

import com.xhj.mq.client.apis.consumer.MessageListener;
import com.xhj.mq.model.consumer.ConsumeResult;
import com.xhj.mq.model.message.MessageView;

import lombok.extern.slf4j.Slf4j;

import java.nio.charset.StandardCharsets;

/**
 * TextMessageListener
 *
 * @author XJks
 * @description 应用提供的文本消息业务处理器；SDK 消费线程调用它，它不负责拉取、续期、确认或创建线程。
 * <p>本例业务是输出通知。监听器无可变共享字段，可由普通消息的多个消费线程共同调用。
 * @see MessageListener#consume(MessageView)
 */
@Slf4j
public final class TextMessageListener implements MessageListener {
    /**
     * TODO:只有本次业务操作完成后才返回 SUCCESS；Ack 由 SDK 在返回后发送，不在业务处理器里手动确认。
     *
     * @param messageView SDK 交给应用的本次消息
     * @return 文本输出成功后返回 SUCCESS；抛出异常则由 SDK 进入业务失败处理
     */
    @Override
    public ConsumeResult consume(MessageView messageView) {
        // 1. 应用解释正文；消息编号与领取凭据仍由 SDK 管理。
        String text = new String(messageView.getMessage().getBody(), StandardCharsets.UTF_8);

        // 2. 输出本次处理结果，线程名由 Logback 的控制台格式打印。
        log.info("TEXT_CONSUMED messageId={} body={}", messageView.getMessageId(), text);

        // 3. 把业务结果交回 SDK，不直接调用 client.acknowledge。
        return ConsumeResult.SUCCESS;
    }
}
