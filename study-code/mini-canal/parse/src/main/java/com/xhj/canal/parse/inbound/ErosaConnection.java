package com.xhj.canal.parse.inbound;

import java.io.IOException;

/**
 * ErosaConnection
 *
 * @param <E> 输入记录类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.parse.inbound.ErosaConnection} 的连接/dump职责，省略 MySQL seek/GTID/fork 重载。
 */
public interface ErosaConnection<E> {
    /**
     * 在 Parser 线程建立源连接。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.ErosaConnection#connect()}。
     */
    void connect() throws IOException;

    /**
     * 持续读取已提交记录并交给回调；停止由中断协作完成。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.ErosaConnection#dump(java.lang.String, java.lang.Long, com.alibaba.otter.canal.parse.inbound.SinkFunction)}。本例输入是已提交H2日志，不接受binlog文件/位置参数；保留dump逐条回调职责。
     */
    void dump(SinkFunction<E> sinkFunction) throws IOException, InterruptedException;

    /**
     * 在 Parser 退出/重连时关闭其拥有的连接。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.ErosaConnection#disconnect()}。
     */
    void disconnect() throws IOException;
}
