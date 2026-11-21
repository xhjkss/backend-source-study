package com.xhj.canal.common;

/**
 * AbstractCanalLifeCycle
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.common.AbstractCanalLifeCycle}，只保留共享运行状态和启动检查。
 */
public abstract class AbstractCanalLifeCycle implements CanalLifeCycle {
    /**
     * start 置 true，stop 置 false；跨线程发布运行状态，不替代具体资源锁。
     */
    protected volatile boolean running;

    /**
     * 拒绝重复启动，具体组件在调用后创建自己的资源。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.AbstractCanalLifeCycle#start()}。
     */
    @Override
    public synchronized void start() {
        if (running) throw new IllegalStateException(getClass().getSimpleName() + " 已启动");
        running = true;
    }

    /**
     * 发出停止状态，具体组件继续完成中断与回收。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.AbstractCanalLifeCycle#stop()}。
     */
    @Override
    public synchronized void stop() {
        running = false;
    }

    /**
     * 返回当前运行标记。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.common.AbstractCanalLifeCycle#isStart()}。
     */
    @Override
    public boolean isStart() {
        return running;
    }
}
