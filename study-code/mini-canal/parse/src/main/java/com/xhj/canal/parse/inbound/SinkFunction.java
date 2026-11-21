package com.xhj.canal.parse.inbound;

/**
 * SinkFunction
 *
 * @param <E> 源记录类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.parse.inbound.SinkFunction}，源连接dump逐条记录时回调。
 */
@FunctionalInterface
public interface SinkFunction<E> {
    /**
     * 接收一条源记录，只有成功返回 true 后输入连接才标记本条已解析。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.SinkFunction#sink(java.lang.Object)}。
     */
    boolean sink(E event) throws InterruptedException;
}
