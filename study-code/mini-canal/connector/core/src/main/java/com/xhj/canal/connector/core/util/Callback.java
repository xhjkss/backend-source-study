package com.xhj.canal.connector.core.util;

/**
 * Callback
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.connector.core.util.Callback} 的源批次发送结果回调，不是消费者 Ack。
 */
public interface Callback {
    /**
     * 整批发送取得 MQ 保存回执后推进源确认。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.connector.core.util.Callback#commit()}。
     */
    void commit();

    /**
     * 发送或源确认失败时释放领取，源记录仍可重读。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.connector.core.util.Callback#rollback()}。
     */
    void rollback();
}
