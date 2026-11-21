package com.xhj.canal.sink;

import com.xhj.canal.common.CanalLifeCycle;

/**
 * CanalEventSink
 *
 * @param <T> 本次提交内容
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.sink.CanalEventSink}，接收 Parser 的解析结果；省略地址路由和过滤扩展。
 */
public interface CanalEventSink<T> extends CanalLifeCycle {
    /**
     * 当前采集实例提交一批解析结果，失败不应推进输入已处理集合。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.sink.CanalEventSink#sink(java.lang.Object, java.net.InetSocketAddress, java.lang.String)}。本例省略远端地址参数，不保留地址路由扩展。
     */
    boolean sink(T entryList, String destination) throws InterruptedException;
}
