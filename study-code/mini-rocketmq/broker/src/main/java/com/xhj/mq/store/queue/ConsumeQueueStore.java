package com.xhj.mq.store.queue;

import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.store.ConsumeQueue;
import com.xhj.mq.store.DispatchRequest;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 对应 {@link org.apache.rocketmq.store.queue.ConsumeQueueStore}，管理各 Topic/queueId 的派生索引，不保存消费组确认状态。
 * TODO:
 *  本类管理 consumequeue/ 目录下的多个 {@link com.xhj.mq.store.ConsumeQueue}；一个 Topic/queueId 对应一个 index.jsonl。
 *  Topic 先以 UTF-8 做 URL-safe Base64 并去掉末尾等号，防止把 Topic 文本当成任意文件路径；events 编码为 ZXZlbnRz。
 *  queueId 再形成下一层目录，例如 consumequeue/ZXZlbnRz/0/index.jsonl；不同 Broker 的隔离来自各自独立的存储根目录。
 *  运行 Map 保存队列身份到打开索引的映射，不是又一份正文或消费组进度。索引由日志 {@link com.xhj.mq.store.DispatchRequest} 重建。
 */
public final class ConsumeQueueStore implements AutoCloseable {
    /**
     * 编码 Topic 路径以避免任意 Topic 名称变成文件系统路径。
     */
    private final Path directory;

    private final Map<MessageQueue, ConsumeQueue> messageQueue2ConsumeQueue = new LinkedHashMap<>();

    public ConsumeQueueStore(Path directory) {
        this.directory = directory;
    }

    /**
     * 依据已核验的日志记录重建每个队列的派生索引。
     * <p>
     * TODO:
     *  调用方已经核对正式检查点与 CommitLog 的身份和数量，再把队列清单及 DispatchRequest 列表交到这里。
     *  构造 {@link com.xhj.mq.store.ConsumeQueue} 会截断旧 index.jsonl，然后逐条写回已提交前缀的地址映射并 force。
     *  这里可以覆盖的是可重建的索引，不是权威正文或正式检查点；索引文件缺失本身不等于原消息丢失。
     */
    public void recover(List<MessageQueue> queueList, List<DispatchRequest> dispatchRequestList) {
        // 1. 按已核对的固定队列建立空索引；旧索引中的未提交尾部不沿用。
        queueList.forEach(this::findOrCreateConsumeQueue);
        // 2. 把日志给出的逻辑位置和物理地址逐条分发回对应队列。
        dispatchRequestList.forEach(this::putMessagePositionInfoWrapper);
        // 3. 刷出重建结果；正文的提交边界仍由正式检查点决定。
        flush();
    }

    /**
     * 按队列分发一条日志地址，不复制 DispatchRequest 中不存在的消息正文。
     * <p>
     * TODO:
     *  {@link com.xhj.mq.store.CommitLog#putMessage} 给出逻辑 queueOffset、全局 pos 和 size，本方法选择对应 ConsumeQueue 后追加一个 CqUnit。
     */
    public void putMessagePositionInfoWrapper(DispatchRequest request) {
        MessageQueue messageQueue = request.getMessageQueue();
        findOrCreateConsumeQueue(messageQueue).putMessagePositionInfoWrapper(request);
    }

    /**
     * 按安全的 Topic 目录和 queueId 查找或打开队列索引。
     * <p>
     * TODO:
     *  Topic 编码只改变文件路径，不改变业务 Topic 名；MessageQueue 仍包含 brokerName/topic/queueId 的完整身份。
     *  创建索引会 TRUNCATE_EXISTING，因此此方法只沿受控初始化/追加主线使用，不能拿来随意重新打开一个活跃队列。
     */
    private ConsumeQueue findOrCreateConsumeQueue(MessageQueue messageQueue) {
        return messageQueue2ConsumeQueue.computeIfAbsent(
                messageQueue,
                queue -> {
                    String topic =
                            Base64.getUrlEncoder()
                                    .withoutPadding()
                                    .encodeToString(
                                            queue.getTopic().getBytes(StandardCharsets.UTF_8));
                    return new ConsumeQueue(
                            directory
                                    .resolve(topic)
                                    .resolve(Integer.toString(queue.getQueueId()))
                                    .resolve("index.jsonl"));
                });
    }

    /**
     * 取得指定队列的一条 CqUnit，交给上层定位 CommitLog 正文。
     * <p>
     * TODO:
     *  offset 是这个队列的第几条记录，不是 index.jsonl 的字节地址；{@link com.xhj.mq.store.ConsumeQueue#get(long)} 在本例按行解析索引。
     */
    public CqUnit get(MessageQueue messageQueue, long offset) {
        ConsumeQueue consumeQueue = messageQueue2ConsumeQueue.get(messageQueue);
        if (consumeQueue == null) {
            throw new IllegalArgumentException("消息位置不存在: " + offset);
        }
        return consumeQueue.get(offset);
    }

    /**
     * 刷出当前管理的所有队列索引，不保存消费者组的确认状态。
     * <p>
     * TODO:
     *  每个 ConsumeQueue.flush 执行 force 后，存储主线才发布检查点；各组进度属于 BrokerState，不在这些 index.jsonl 中。
     */
    public void flush() {
        messageQueue2ConsumeQueue.values().forEach(ConsumeQueue::flush);
    }

    @Override
    public void close() {
        messageQueue2ConsumeQueue.values().forEach(ConsumeQueue::close);
        messageQueue2ConsumeQueue.clear();
    }
}
