package com.xhj.mq.store;

import com.xhj.mq.store.codec.JsonMessageCodec;
import com.xhj.mq.store.queue.CqUnit;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

/**
 * ConsumeQueue
 * <p>
 * 源码对照：{@link org.apache.rocketmq.store.ConsumeQueue}；返回位置单元 {@link CqUnit}。
 * <p>
 * TODO:
 *  本类只负责一个 Topic/queueId 的 index.jsonl，每行是 {@link com.xhj.mq.store.queue.CqUnit}，不存 Message、ReceiptHandle 或 Ack 状态。
 *  queueOffset 表示本队列第几条消息，pos 表示 CommitLog 的全局字节地址，size 表示那条完整 JSONL 的字节数。
 *  沿统一案例，events/Q1 的第二条 M6：queueOffset=1、pos=1242、size=211；第二条不是日志第 2 行，也不是文件字节 1。
 *  这是 JSONL 可重建索引，按行读取而非官方定长二进制 CQ；构造时截断旧索引，只允许在已经核验正文的恢复/创建主线中进行。
 * <p>
 * TODO:
 *  先看 {@link DefaultMessageStore} 的完整操作表。本类索引文件归属一条队列，不按每条消息新建文件，也不与某个日志段绑定。
 *  M6 追加前后，events/Q1 的 index.jsonl 完整内容分别是；其他两个队列的索引不因 M6 改变：
 *  <pre>
 *  追加 M6 前：
 *  {"queueOffset":0,"pos":512,"size":215}
 *  追加 M6 后：
 *  {"queueOffset":0,"pos":512,"size":215}
 *  {"queueOffset":1,"pos":1242,"size":211}
 *  </pre>
 *  完成六条发送后，三个索引文件共六行，完整内容如下。每行的 queueOffset 独立于另外两个文件：
 *  <pre>
 *  consumequeue/bG9ncw/0/index.jsonl：
 *  {"queueOffset":0,"pos":215,"size":218}
 *  {"queueOffset":1,"pos":1024,"size":218}
 *  consumequeue/ZXZlbnRz/0/index.jsonl：
 *  {"queueOffset":0,"pos":0,"size":215}
 *  {"queueOffset":1,"pos":727,"size":230}
 *  consumequeue/ZXZlbnRz/1/index.jsonl：
 *  {"queueOffset":0,"pos":512,"size":215}
 *  {"queueOffset":1,"pos":1242,"size":211}
 *  </pre>
 *  三个队列的 queueOffset=1 分别指向 M4(pos=727)、M6(pos=1242)、M5(pos=1024)；只有下标，无法确定正文在哪个文件的哪段字节。
 *  pos=1242：用 512 的段跨度算出文件基址 1024、段内 218；size=211：告诉 {@link CommitLog#getMessage} 读取多少字节。
 *  JSON 是字段编解码格式，不替我们建立“哪条队列消息保存在哪里”的映射；保留 pos/size 是这个存储组织的选择，并不是 JSON 强制要求。
 *  这里的索引读取仍是按行解析，不声称已实现官方定长 CQ 的常数时间定位；它的作用是让正文读不必扫描全部 CommitLog。
 *  领取或 Ack M1 后，上述六行逐字节不变；改变的是 {@link StoreCheckpoint} 中的消费组进度。
 *
 * @author XJks
 * @description 一个 Topic/queueId 的逻辑队列索引，记录 offset → CommitLog 字节位置和长度。
 * <p>索引可从正文日志重建；JSONL 替换官方定长二进制索引，不改变逻辑/物理位置的区别。
 */
public final class ConsumeQueue implements AutoCloseable {
    private final Path file;
    private FileChannel channel;
    private long nextQueueOffset;

    /**
     * 由 {@link com.xhj.mq.store.queue.ConsumeQueueStore} 依据已核验日志创建派生索引。
     * TODO:TRUNCATE_EXISTING 会清空旧索引，只因为它能由日志重建；绝不能把这个打开方式照搬到 CommitLog 或正式检查点。
     */
    public ConsumeQueue(Path file) {
        this.file = file;
        try {
            Files.createDirectories(file.getParent());
            channel =
                    FileChannel.open(
                            file,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE);
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }

    /**
     * 将一条日志地址追加为本队列下一条索引。
     * <p>
     * TODO:
     *  必须按本队列连续 queueOffset 追加，其他队列交错写入日志只影响 pos，不影响本队列 0、1、2 的逻辑编号。
     *  CqUnit 记录的是已写正文的位置，不等于正文和消费进度已经共同提交；{@link DefaultMessageStore#saveState} 还要完成最终发布。
     */
    public void putMessagePositionInfoWrapper(DispatchRequest request) {
        // 1. 队列逻辑编号必须连续；不能用全局日志字节位置代替它。
        if (request.getConsumeQueueOffset() != nextQueueOffset) {
            throw new IllegalStateException("逻辑队列位置不连续");
        }
        // 2. 仅将逻辑位置、正文全局字节地址与长度写成一条索引，不复制正文。
        byte[] bytes =
                JsonMessageCodec.encode(
                        new CqUnit(
                                nextQueueOffset,
                                request.getCommitLogOffset(),
                                request.getMsgSize()));
        try {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            nextQueueOffset++;
        } catch (IOException exception) {
            throw new UncheckedIOException("ConsumeQueue 索引追加失败", exception);
        }
    }

    /**
     * 按队列逻辑位置取索引，返回定位正文所需的地址与长度。
     * <p>
     * TODO:
     *  JSON 索引变长，本例线性读取文件的第 queueOffset 行；不能按 queueOffset 乘固定字节数定位。
     *  核对 CqUnit 的逻辑编号、pos 和 size 后交回上层；正文读取和队列身份核对继续在 {@link CommitLog#getMessage} 执行。
     */
    public CqUnit get(long queueOffset) {
        if (queueOffset < 0 || queueOffset >= nextQueueOffset) {
            throw new IllegalArgumentException("消息位置不存在: " + queueOffset);
        }
        try {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            if (queueOffset >= lines.size()) {
                throw new IllegalStateException("ConsumeQueue 索引缺失");
            }
            CqUnit unit =
                    JsonMessageCodec.decode(
                            lines.get((int) queueOffset).getBytes(StandardCharsets.UTF_8),
                            CqUnit.class);
            if (unit == null
                    || unit.getQueueOffset() != queueOffset
                    || unit.getSize() <= 0
                    || unit.getPos() < 0) {
                throw new IllegalStateException("ConsumeQueue 索引非法");
            }
            return unit;
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }

    /**
     * 对本队列索引文件执行 force，不改变消息的确认状态。
     * <p>
     * TODO:
     *  由 {@link com.xhj.mq.store.queue.ConsumeQueueStore#flush()} 统一调用；只是提交顺序的一步，不会发布 checkpoint.json。
     */
    public void flush() {
        try {
            channel.force(true);
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }

    @Override
    public void close() {
        try {
            if (channel != null) {
                channel.close();
                channel = null;
            }
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }
}
