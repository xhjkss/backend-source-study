package com.xhj.canal.client.adapter;

import com.xhj.canal.client.adapter.support.Dml;

import java.util.List;

/**
 * OuterAdapter
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.client.adapter.OuterAdapter} 的真实同步入口 {@code sync(List<Dml>)}。
 * <p>删除未使用的 SPI、配置热加载、count 和生命周期钩子；不在此接口混入 MQ 凭据或线程管理。
 * 上游对应源文件位于 client-adapter/common，模块教材提供直接对照入口。
 */
@FunctionalInterface
public interface OuterAdapter {
    /**
     * 本批目标同步成功后才返回；失败直接抛异常，不能吞掉后报告成功。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.client.adapter.OuterAdapter#sync(java.util.List)}。
     */
    void sync(List<Dml> dmlList);
}
