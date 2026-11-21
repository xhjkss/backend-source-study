package com.xhj.canal.store.memory;

import com.alibaba.otter.canal.protocol.position.EntryPosition;
import com.alibaba.otter.canal.protocol.position.LogPosition;
import com.alibaba.otter.canal.protocol.position.Position;
import com.alibaba.otter.canal.protocol.position.PositionRange;
import com.xhj.canal.common.AbstractCanalLifeCycle;
import com.xhj.canal.store.CanalEventStore;
import com.xhj.canal.store.model.Event;
import com.xhj.canal.store.model.Events;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * MemoryEventStoreWithBuffer
 *
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer} 的有界缓冲与 put/get/ack 三个序号。
 * TODO:Controller.start → Instance.start 启动；Parser → Sink → put 推进写入；Server.getWithoutAck 推进读取；
 *   MQ 回调 → Server.ack 推进确认；失败 → Server.rollback 只把读取退回确认，不让 Parser 重新采集数据库日志。
 *   所有序号和缓冲槽由同一 lock 保护，notFull 的等待方是写入的 Parser 线程，ack/stop 负责唤醒。
 */
@Slf4j
public final class MemoryEventStoreWithBuffer extends AbstractCanalLifeCycle
        implements CanalEventStore<Event> {
    /**
     * 环形槽位；只有 ack 后对应位置才允许被覆盖。
     */
    private final Event[] eventArray;

    /**
     * 序号和槽位共用锁，不与 Server 的实例锁混用。
     */
    private final ReentrantLock lock = new ReentrantLock();

    /**
     * Parser 因容量不足在此等待，ack 与 stop 唤醒。
     */
    private final Condition notFull = lock.newCondition();

    /**
     * {@link #put(List)} 写入后推进，初值 -1 表示尚无事件。
     */
    private long putSequence = -1;

    /**
     * Server → {@link #tryGet(Position, int)} 领取后推进；{@link #rollback()} 重置到 ackSequence。
     */
    private long getSequence = -1;

    /**
     * Server → {@link #ack(Position, Long)} 确认后推进，是可覆盖容量的边界。
     */
    private long ackSequence = -1;

    /**
     * 固定当前实例的事件容量。
     *
     * <p>容量配置对应：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#setBufferSize(int)}。本例构造时固定容量，未复制运行配置和字节内存模式。
     */
    public MemoryEventStoreWithBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("capacity 必须为正数");
        eventArray = new Event[capacity];
    }

    // ==================== 写入与背压 ====================

    /**
     * 一个 Sink 批次整体入队，先写槽位再发布 putSequence。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#put(java.util.List)}。
     */
    @Override
    public void put(List<Event> eventList) throws InterruptedException {
        if (eventList.size() > eventArray.length) throw new IllegalArgumentException("批次超过缓冲容量");
        lock.lockInterruptibly();
        try {
            while (running && putSequence - ackSequence + eventList.size() > eventArray.length)
                notFull.await();
            ensureOpen();
            long nextSequence = putSequence;
            for (Event event : eventList) eventArray[index(++nextSequence)] = event;
            putSequence = nextSequence;
        } finally {
            lock.unlock();
        }
    }

    // ==================== 领取、确认与回退 ====================

    /**
     * start 的 included 标志沿用原版含义；当前位置由 getSequence 控制，而非按源日志号比较大小。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#tryGet(com.alibaba.otter.canal.protocol.position.Position, int)}。当前按已提交行计数，不复制字节批次模式；范围ack取本批末行。
     */
    @Override
    public Events<Event> tryGet(Position start, int batchSize) {
        if (batchSize <= 0) throw new IllegalArgumentException("batchSize 必须为正数");
        lock.lock();
        try {
            ensureOpen();
            long firstSequence = getSequence + 1;
            if (start instanceof LogPosition p && p.getPostion().isIncluded() && getSequence >= 0)
                firstSequence = getSequence;
            long endSequence = Math.min(putSequence, firstSequence + batchSize - 1);
            if (firstSequence > endSequence) return new Events<>(List.of(), null);
            List<Event> eventList = new ArrayList<>();
            for (long sequence = firstSequence; sequence <= endSequence; sequence++)
                eventList.add(eventArray[index(sequence)]);
            PositionRange<LogPosition> positionRange = new PositionRange<>();
            positionRange.setStart(createPosition(eventList.get(0)));
            positionRange.setEnd(createPosition(eventList.get(eventList.size() - 1)));
            // 当前输入每条记录都是已经提交的一次行操作；没有伪造源事务的 BEGIN/END 边界。
            positionRange.setAck(positionRange.getEnd());
            positionRange.setEndSeq(endSequence);
            getSequence = endSequence;
            return new Events<>(eventList, positionRange);
        } finally {
            lock.unlock();
        }
    }

    /**
     * 返回当前首条未确认记录的位置，不改变三个序号。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#getFirstPosition()}。
     */
    @Override
    public LogPosition getFirstPosition() {
        lock.lock();
        try {
            ensureOpen();
            return ackSequence < putSequence
                    ? createPosition(eventArray[index(ackSequence + 1)])
                    : null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 验证范围终点与精确序号，确认后唤醒等待容量的 Parser。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#ack(com.alibaba.otter.canal.protocol.position.Position, java.lang.Long)}。
     */
    @Override
    public void ack(Position position, Long seqId) {
        lock.lock();
        try {
            ensureOpen();
            if (seqId == null
                    || seqId <= ackSequence
                    || seqId > getSequence
                    || !createPosition(eventArray[index(seqId)]).equals(position))
                throw new IllegalArgumentException("无效确认位置");
            ackSequence = seqId;
            notFull.signalAll();
            log.info(
                    "CANAL_STORE_ACK ackSequence={} getSequence={} putSequence={}",
                    ackSequence,
                    getSequence,
                    putSequence);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Server 回退清 Meta 批次后调用，源日志和 putSequence 均保持不变。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#rollback()}。
     */
    @Override
    public void rollback() {
        lock.lock();
        try {
            ensureOpen();
            getSequence = ackSequence;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 先发布停止，再唤醒因容量不足等待的 Parser。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#stop()}。
     */
    @Override
    public void stop() {
        lock.lock();
        try {
            super.stop();
            notFull.signalAll();
        } finally {
            lock.unlock();
        }
    }

    // ==================== 位置与只读观测 ====================

    /**
     * 返回已写入末尾，供运行观测与教学断言使用。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#getPutSequence()}。上游返回AtomicLong，本例在锁内读取并返回long，不暴露可变计数器。
     */
    public long getPutSequence() {
        lock.lock();
        try {
            return putSequence;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 返回已确认末尾。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.store.memory.MemoryEventStoreWithBuffer#getAckSequence()}。上游返回AtomicLong，本例在锁内读取并返回long。
     */
    public long getAckSequence() {
        lock.lock();
        try {
            return ackSequence;
        } finally {
            lock.unlock();
        }
    }

    /**
     * 源位置包含日志号，但与缓冲队列序号属于不同编号域。
     *
     * <p>位置提取对应：{@link com.alibaba.otter.canal.store.helper.CanalEventUtils#createPosition(com.alibaba.otter.canal.store.model.Event)}。本例提取日志表名/编号，省略复制身份、时间等未用位置属性。
     */
    private LogPosition createPosition(Event event) {
        LogPosition position = new LogPosition();
        position.setPostion(
                new EntryPosition(
                        event.getEntry().getHeader().getLogfileName(),
                        event.getEntry().getHeader().getLogfileOffset()));
        return position;
    }

    /**
     * 将递增序号映射到环形槽。
     */
    private int index(long sequence) {
        return (int) (sequence % eventArray.length);
    }

    /**
     * 禁止在实例未启动或已停止后读写。
     */
    private void ensureOpen() {
        if (!running) throw new IllegalStateException("事件存储未运行");
    }
}
