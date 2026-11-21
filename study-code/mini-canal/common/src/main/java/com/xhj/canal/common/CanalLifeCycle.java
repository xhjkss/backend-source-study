package com.xhj.canal.common;

/**
 * CanalLifeCycle
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.common.CanalLifeCycle} 的组件生命周期。
 */
public interface CanalLifeCycle {
    /**
     * 启动当前组件。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.CanalLifeCycle#start()}。
     */
    void start();

    /**
     * 停止当前组件并释放其拥有的资源。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.CanalLifeCycle#stop()}。
     */
    void stop();

    /**
     * 返回运行标记；线程退出还由组件 stop 的 join 保证。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.CanalLifeCycle#isStart()}。
     */
    boolean isStart();
}
