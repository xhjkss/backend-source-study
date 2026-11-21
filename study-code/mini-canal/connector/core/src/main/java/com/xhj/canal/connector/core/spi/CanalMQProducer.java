package com.xhj.canal.connector.core.spi;

import com.alibaba.otter.canal.protocol.Message;
import com.xhj.canal.connector.core.util.Callback;

/**
 * CanalMQProducer
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.connector.core.spi.CanalMQProducer} 的发送边界。
 * <p>省略 MQDestination 和 SPI 初始化，Topic 在实现构造时绑定；本例 send 同步完成回调后才返回，不能直接塞入未等待的异步实现。
 */
public interface CanalMQProducer {
    /**
     * 发送源批次，全部成功执行 commit，任一步失败执行 rollback 并向调用方抛异常。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.connector.core.spi.CanalMQProducer#send(com.alibaba.otter.canal.connector.core.producer.MQDestination, com.alibaba.otter.canal.protocol.Message, com.alibaba.otter.canal.connector.core.util.Callback)}。本例Topic由构造时固定，省略MQDestination参数；成功/失败仍通过Callback反馈。
     */
    void send(Message message, Callback callback);
}
