package com.xhj.mq.store;

import com.xhj.mq.config.BrokerConfig;
import com.xhj.mq.model.message.Message;
import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.message.SendReceipt;
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.model.store.MessageQueueState;
import com.xhj.mq.model.store.StoredMessage;

import java.util.List;

/**
 * MessageStore
 * <p>
 * TODO:
 *  先从 {@link DefaultMessageStore} 的类注释查看目录与文件内容，再沿 putMessage/getMessage/save/load/start 进入具体链路。
 *  本契约不将每个操作都当作独立事务：追加先写正文及索引，Broker 补齐进度后 save，成功才向客户端报告。
 *  load 先校验并重建，Broker 核对配置后才 start；shutdown 只释放资源，不能替代成功响应前的提交。
 *
 * @author XJks
 * @description 接口角色对照 {@link org.apache.rocketmq.store.MessageStore}，方法签名为本例精简契约，由 DefaultMessageStore 实现。
 * <p>当前实现同步刷盘、JSON 记录编码；不提供独立的纯内存运行策略。
 */
public interface MessageStore extends AutoCloseable {
    /**
     * 提交当前修改，具体顺序见 {@link DefaultMessageStore#saveState}。
     * <p>
     * TODO:
     *  调用方持有 Broker 锁；只有成功返回后才报告操作成功，失败后拒绝继续使用未确认工作集。
     */
    void save();

    /**
     * 取得当前工作状态，不是重新从磁盘读取正式检查点。
     * <p>
     * TODO:
     *  状态引用由 Broker 在共享锁内修改；磁盘确认与内存字段变化不是同一时刻。
     */
    BrokerState getState();

    /**
     * 检查已有存储失败及可观察的正式文件改写。
     * <p>
     * TODO:
     *  失败应阻止后续业务，不自动用当前内存数据修复或覆盖磁盘。
     */
    void checkHealthy();

    /**
     * 判断当前实例是否记录了存储失败。
     * <p>
     * 该状态供 Broker 停止到期任务和释放资源使用，不是一个已经回滚成功的标志。
     */
    boolean hasFailure();

    /**
     * 追加正文及队列索引，返回内部保存位置。
     * <p>
     * TODO:
     *  还需要 Broker 补齐各组进度并 save；不能把这个返回等同于已向生产者承诺成功。
     */
    SendReceipt putMessage(MessageQueue messageQueue, Message message);

    /**
     * 登记首次允许领取的时间或候选位置，不移动正文。
     * <p>
     * TODO:
     *  readyOffsets 是检查候选的逻辑编号，不是 CommitLog 的物理地址。
     */
    void makeAvailableAt(SendReceipt receipt, Long timestamp, long now);

    /**
     * 将已到首次时间的原位置加入候选清单。
     * <p>
     * TODO:
     *  只改变候选元数据，不给同一原消息重复追加正文。
     */
    int releaseDueMessages(long now);

    /**
     * 取得 Broker 按先后检查的队列逻辑位置。
     * <p>
     * TODO:
     *  领取或确认不删除该清单元素，各组是否仍可领取还要检查各自进度。
     */
    List<Integer> readyOffsets(MessageQueue messageQueue);

    /**
     * 判断是否仍有尚未首次放行的消息。
     * <p>
     * 供 Broker 管理到期任务，不等于存在一个单独的延迟消息正文目录。
     */
    boolean hasScheduledMessages();

    /**
     * 读取队列保留的消息记录数。
     * <p>
     * 已确认消息仍占原逻辑位置，不把返回值当成未消费条数。
     */
    int size(MessageQueue messageQueue);

    /**
     * 按队列逻辑 offset 经索引读取日志正文。
     * <p>
     * TODO:
     *  详见 {@link DefaultMessageStore#getMessage}；不要把逻辑 offset 当作日志字节地址。
     */
    StoredMessage getMessage(MessageQueue messageQueue, long offset);

    /**
     * 统计所有队列仍保留的原消息记录。
     * <p>
     * 不同消费组共享正文，确认不立即回收原记录或磁盘空间。
     */
    int getStoredMessageCount();

    /**
     * 校验恢复后的队列结构、记录身份与当前容量/类型约束。
     * <p>
     * TODO:
     *  这是恢复校验，不是直接打开日志后清空不认识的数据。
     */
    void validateQueues(List<MessageQueueState> queueStateList);

    /**
     * 取得目录锁，读取正式检查点并核对日志、重建索引。
     * <p>
     * TODO:
     *  返回工作状态给 Broker 继续校验，不能在尚未核对布局前截断正文。
     */
    BrokerState load(BrokerConfig brokerConfig);

    /**
     * 在 Broker 校验恢复布局后处理未提交尾部并启用追加。
     * <p>
     * TODO:
     *  具体阶段见 {@link DefaultMessageStore#start()}，不是开启一套未实现的异步刷盘线程。
     */
    void start();

    /**
     * 释放通道、目录锁与工作集，不删除已提交文件。
     * <p>
     * TODO:
     *  这里不执行 save；不能依赖 close 把未提交变化自动变成成功提交。
     */
    void shutdown();

    @Override
    default void close() {
        shutdown();
    }
}
