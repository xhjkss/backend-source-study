package com.xhj.mq.store;

import com.xhj.mq.model.message.MessageQueue;
import com.xhj.mq.model.store.StoredMessage;
import com.xhj.mq.store.codec.CommitLogRecord;
import com.xhj.mq.store.codec.JsonMessageCodec;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * CommitLog
 * <p>
 * 源码对照：{@link org.apache.rocketmq.store.CommitLog}；下一步索引分发见 {@link DispatchRequest}。
 * <p>
 * TODO:
 *  CommitLog 是消息记录的正文日志，不是运行日志，也不是消费确认日志；不同 Topic/队列共用它。
 *  每行 {@link com.xhj.mq.store.codec.CommitLogRecord} 保存队列身份、队列逻辑 offset、messageId 和 Message 正文。
 *  文件名是日志段的全局字节基址，补足 20 位；它不是消息编号、Topic 名或 queueId。
 *  单条记录不跨段；当前段放不下时从下一段起写，因此全局地址可能有未使用的间隔，不能直接累加文件大小推算位置。
 *  沿 DefaultMessageStore 的六条消息案例，段跨度是 512；M6 的 pos=1242、size=211 对应基址 1024 的文件，从文件内 218 开始读 211 字节。
 *  write 完成与 maxOffset 前进只表示已追加；{@link DefaultMessageStore#saveState} 刷盘并发布检查点后，才按新边界提交。
 *  {@link #recover(long)} 校验已提交前缀，不截断；{@link #truncateDirtyFiles(long)} 等 Broker 校验通过后才处理未提交尾部。
 * <p>
 * TODO:
 *  下面仍是 {@link DefaultMessageStore} 的 M1—M6，不是另一套随意数值。一个 JSONL 文件有多条 JSON 行，不是一个 JSON 对象或数组。
 *  追加 M3 前：只有段 0，完整记录清单 [M1,M2]，实际长度 433。追加 M3 需 215 字节，433+215 超过段跨度 512。
 *  追加 M3 后：段 0 仍是 [M1,M2]/433 字节，新段 512 是 [M3]/215 字节，追加末尾为 727；不搬走旧消息，不补 79 个零字节。
 *  每次成功提交的段清单见入口表；下面给出完成六条发送后的三个文件的完整内容，UUID 末尾 1—6 分别代表 M1—M6：
 *  <pre>
 *  00000000000000000000.jsonl：
 *  {"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":0},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000001","message":{"topic":"events","body":[104,101,108,108,111]}}}
 *  {"messageQueue":{"brokerName":"broker-a","topic":"logs","queueId":0},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000002","message":{"topic":"logs","body":[108,111,103,45,111,110,101]}}}
 *  00000000000000000512.jsonl：
 *  {"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":1},"queueOffset":0,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000003","message":{"topic":"events","body":[119,111,114,108,100]}}}
 *  {"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":0},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000004","message":{"topic":"events","body":[101,118,101,110,116,45,116,119,111]}}}
 *  00000000000000001024.jsonl：
 *  {"messageQueue":{"brokerName":"broker-a","topic":"logs","queueId":0},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000005","message":{"topic":"logs","body":[108,111,103,45,116,119,111]}}}
 *  {"messageQueue":{"brokerName":"broker-a","topic":"events","queueId":1},"queueOffset":1,"storedMessage":{"messageId":"00000000-0000-0000-0000-000000000006","message":{"topic":"events","body":[100,111,110,101]}}}
 *  </pre>
 *  M1 的 body 数组只代表 hello 的 5 个字节，但整行含队列、编号、字段名及换行，共 215 字节。size 计整行，不是只计 body。
 *  恢复时 {@link #recover(long)} 按换行分出每个完整记录；正常读消息时 {@link #getMessage} 则用索引地址与长度精确读取一条。
 *  既然 JSONL 有换行，也可以选择扫描所有段再筛选 Topic/queueId/queueOffset；本例保留 RocketMQ 的正文加位置索引骨架，而不是在每次读时扫描所有正文。
 *
 * @author XJks
 * @description 对应源码正文追加日志职责；分段存储 JSONL，物理位置跨 Topic/队列共享。
 * <p>本例使用 FileChannel，不复制 mmap、HA 或异步刷盘。恢复只保留检查点覆盖的记录，未提交尾部不作为成功事实。
 */
public final class CommitLog implements AutoCloseable {
    /**
     * 只管理这个目录下名称严格匹配的日志段，不清理其他文件。
     */
    private final Path directory;

    /**
     * 每个日志段的逻辑跨度。
     */
    private final int segmentSize;

    /**
     * 下一个可追加的全局字节位置，可能已包含尚未提交的记录；运行期由持有 Broker 锁的存储主线访问。
     */
    private long maxOffset;

    /**
     * 当前可写日志段，flush 负责 force。
     */
    private FileChannel channel;

    /**
     * 当前通道所属的段基址。
     */
    private long channelBase = -1;

    public CommitLog(Path directory, int segmentSize) {
        if (segmentSize <= 0) {
            throw new IllegalArgumentException("CommitLog 段大小必须为正数");
        }
        this.directory = directory.toAbsolutePath().normalize();
        this.segmentSize = segmentSize;
    }

    // ==================== 恢复与索引分发 ====================

    /**
     * 只校验检查点覆盖的完整日志前缀，生成队列索引的重建输入。
     * <p>
     * TODO:
     *  durableOffset 来自磁盘正式检查点，不来自日志当前文件长度，也不来自尚未提交的 maxOffset。
     *  按日志段基址和换行读取该边界内的记录，解码后生成 {@link DispatchRequest}；缺失或半条已提交记录都拒绝恢复。
     *  边界之外可能是上次进程未提交的完整记录或半条记录，本方法不将它们纳入成功事实，也不在这里删除。
     *  这里仅把 maxOffset 恢复到正式边界；真正截断要由 {@link DefaultMessageStore#start()} 在后续 Broker 校验通过后调用。
     */
    public List<DispatchRequest> recover(long durableOffset) {
        if (durableOffset < 0) {
            throw new IllegalStateException("检查点 CommitLog 位置非法");
        }
        try {
            // 1. 只枚举本组件管理的 20 位数字日志段，按基址顺序检查；无关文件不参与恢复。
            Files.createDirectories(directory);
            List<Path> files;
            try (var stream = Files.list(directory)) {
                files =
                        stream.filter(p -> p.getFileName().toString().matches("[0-9]{20}\\.jsonl"))
                                .sorted()
                                .toList();
            }
            List<DispatchRequest> dispatchRequestList = new ArrayList<>();
            long observedEnd = 0;
            for (Path file : files) {
                long base = base(file);
                if (base >= durableOffset) {
                    continue;
                }
                // 2. 只解析正式提交边界以内的字节；尾部内容即使完整，也不自动算作已提交。
                long required = Math.min(Files.size(file), durableOffset - base);
                byte[] bytes = Files.readAllBytes(file);
                if (required > Integer.MAX_VALUE) {
                    throw new IllegalStateException("日志段过大");
                }
                int begin = 0;
                for (int i = 0; i < required; i++) {
                    if (bytes[i] == '\n') {
                        byte[] recordBytes = Arrays.copyOfRange(bytes, begin, i + 1);
                        CommitLogRecord record =
                                JsonMessageCodec.decode(recordBytes, CommitLogRecord.class);
                        validate(record);
                        dispatchRequestList.add(
                                new DispatchRequest(
                                        record.getMessageQueue(),
                                        record.getQueueOffset(),
                                        base + begin,
                                        recordBytes.length));
                        begin = i + 1;
                    }
                }
                if (begin != required) {
                    throw new IllegalStateException("已提交 CommitLog 含不完整记录");
                }
                observedEnd = base + required;
            }
            // 3. 正式边界必须确实落在已验证的日志末尾，不能接受检查点引用不存在的正文。
            if (observedEnd != durableOffset) {
                throw new IllegalStateException("检查点引用的 CommitLog 数据缺失");
            }
            maxOffset = durableOffset;
            return dispatchRequestList;
        } catch (IOException exception) {
            throw new UncheckedIOException("无法恢复 CommitLog", exception);
        }
    }

    /**
     * 按正式检查点舍弃未提交尾部，不用于修复损坏的已提交记录。
     * <p>
     * TODO:
     *  前置条件：{@link #recover(long)} 已验证日志，Broker 已核对恢复布局和消费状态。
     *  基址已越过边界的整个日志段可删除；覆盖边界的段仅保留边界以内的字节，并 force 截断结果。
     *  不能因为日志解析或 Broker 配置不匹配，就先执行删除再报错；否则原本可诊断或恢复的正文会被破坏。
     */
    public void truncateDirtyFiles(long durableOffset) {
        try (var stream = Files.list(directory)) {
            for (Path file :
                    stream.filter(p -> p.getFileName().toString().matches("[0-9]{20}\\.jsonl"))
                            .sorted()
                            .toList()) {
                long base = base(file);
                if (base >= durableOffset) {
                    Files.delete(file);
                } else if (base + Files.size(file) > durableOffset) {
                    try (FileChannel output = FileChannel.open(file, StandardOpenOption.WRITE)) {
                        output.truncate(durableOffset - base);
                        output.force(true);
                    }
                }
            }
        } catch (IOException exception) {
            throw new UncheckedIOException("无法截断未提交日志尾部", exception);
        }
    }

    // ==================== 追加、读取与刷盘 ====================

    /**
     * 把一条正文记录追加到一个日志段，返回后续建立队列索引所需的位置。
     * <p>
     * TODO:
     *  先编码为 UTF-8 JSON 加换行，size 是真实字节数；单条记录超过 segmentSize 时拒绝，不能跨段拆开写。
     *  全局 offset = 段基址 + 文件内位置。{@link DispatchRequest} 将这个地址与本队列 queueOffset 关联。
     *  切段前 force 旧段；本次新记录的最终 force 与检查点发布由 {@link DefaultMessageStore#saveState} 组织。
     *  即使本方法已返回位置，后续索引或检查点仍可能失败；不能据此向生产者宣布消息已经提交。
     */
    public DispatchRequest putMessage(
            MessageQueue messageQueue, long queueOffset, StoredMessage storedMessage) {
        // 1. 一行完整 JSON 作为不可拆分记录；编码后才知道实际字节长度。
        byte[] bytes =
                JsonMessageCodec.encode(
                        new CommitLogRecord(messageQueue, queueOffset, storedMessage));
        if (bytes.length > segmentSize) {
            throw new IllegalArgumentException("JSON 消息记录超过 CommitLog 段大小");
        }
        // 2. 从全局末尾计算段基址和段内位置；剩余空间不足时跳到下一段基址。
        long base = maxOffset / segmentSize * segmentSize;
        long position = maxOffset - base;
        if (position + bytes.length > segmentSize) {
            base += segmentSize;
            position = 0;
        }
        try {
            // 3. 必要时先刷出旧段再换通道；本次记录写完仍要等待上层提交。
            if (channel == null || channelBase != base) {
                if (channel != null) {
                    channel.force(true);
                    channel.close();
                }
                channel =
                        FileChannel.open(
                                path(base),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.READ,
                                StandardOpenOption.WRITE);
                channelBase = base;
            }
            channel.position(position);
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            long offset = base + position;
            maxOffset = offset + bytes.length;
            // 4. 把逻辑位置和物理地址交给 ConsumeQueue；这里不生成 checkpoint.json。
            return new DispatchRequest(messageQueue, queueOffset, offset, bytes.length);
        } catch (IOException exception) {
            throw new UncheckedIOException("CommitLog 追加失败", exception);
        }
    }

    /**
     * 按全局字节地址与长度读取正文，并检查索引是否指向正确的队列记录。
     * <p>
     * TODO:
     *  offset 是索引中的 pos，不是队列 queueOffset；先算段基址，再用 offset - base 得到文件内位置。
     *  按 size 精确读取一条 JSONL 后核对 messageQueue/queueOffset；不能只读到合法 JSON 就认为索引一定正确。
     *  上层 {@link DefaultMessageStore#getMessage} 还会核对 messageId，避免读到另一条正文却返回错误消息。
     */
    public StoredMessage getMessage(
            MessageQueue messageQueue, long queueOffset, long offset, int size) {
        if (offset < 0 || size <= 0 || offset + size > maxOffset) {
            throw new IllegalStateException("ConsumeQueue 引用了非法日志位置");
        }
        // TODO:M6 用 pos=1242、段跨度 512 算得 base=1024；queueOffset=1 不参与字节地址计算。
        long base = offset / segmentSize * segmentSize;
        try (FileChannel input = FileChannel.open(path(base), StandardOpenOption.READ)) {
            // TODO:M6 只读 size=211 字节，从段内 offset-base=218 开始；包含 JSONL 行尾换行。
            ByteBuffer buffer = ByteBuffer.allocate(size);
            long position = offset - base;
            while (buffer.hasRemaining()) {
                int count = input.read(buffer, position);
                if (count <= 0) {
                    throw new IllegalStateException("CommitLog 正文不完整");
                }
                position += count;
            }
            CommitLogRecord record = JsonMessageCodec.decode(buffer.array(), CommitLogRecord.class);
            validate(record);
            if (!messageQueue.equals(record.getMessageQueue())
                    || record.getQueueOffset() != queueOffset) {
                throw new IllegalStateException("ConsumeQueue 与 CommitLog 的队列位置不一致");
            }
            return record.getStoredMessage();
        } catch (IOException exception) {
            throw new UncheckedIOException("CommitLog 读取失败", exception);
        }
    }

    /**
     * 对当前可写日志段执行同步 force；旧段已在切换通道前 force。
     * <p>
     * TODO:
     *  {@link java.nio.channels.FileChannel#force(boolean)} 在这里接收 true；写通道返回和执行 force 不是同一个步骤。
     *  force 不发布 Broker 的消费进度，也不更新正式检查点；必须继续由 {@link DefaultMessageStore#saveState} 完成索引与检查点步骤。
     *  本例依赖本地文件系统的 force 和原子替换能力，不据此承诺任意存储设备故障或整机断电下绝对不丢数据。
     */
    public void flush() {
        try {
            if (channel != null) {
                channel.force(true);
            }
        } catch (IOException exception) {
            throw new UncheckedIOException("CommitLog 刷盘失败", exception);
        }
    }

    /**
     * 返回工作中的日志追加末尾，不是独立的磁盘提交证明。
     * <p>
     * TODO:
     *  追加记录后该值立即前进，可能领先于 checkpoint.json 的 commitLogOffset；只有正式检查点记录的边界用于重启判定。
     */
    public long getMaxOffset() {
        return maxOffset;
    }

    /**
     * 判断无检查点时是否存在不可自动覆盖的数据。
     */
    public boolean hasData() {
        try {
            if (Files.notExists(directory)) {
                return false;
            }
            try (var files = Files.list(directory)) {
                return files.anyMatch(p -> p.getFileName().toString().matches("[0-9]{20}\\.jsonl"));
            }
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

    /**
     * 把日志段基址编码为固定 20 位文件名。
     * <p>
     * TODO:
     *  例如基址 0 对应 00000000000000000000.jsonl；位数补零是文件排序约定，不是预分配文件或消息 ID。
     */
    private Path path(long base) {
        return directory.resolve(String.format(Locale.ROOT, "%020d.jsonl", base));
    }

    private long base(Path file) {
        if (Files.isSymbolicLink(file)) {
            throw new IllegalStateException("日志段不能是符号链接");
        }
        long base = Long.parseLong(file.getFileName().toString().substring(0, 20));
        if (base % segmentSize != 0) {
            throw new IllegalStateException("CommitLog 段基址与配置不匹配");
        }
        return base;
    }

    private void validate(CommitLogRecord record) {
        if (record == null
                || record.getMessageQueue() == null
                || record.getQueueOffset() < 0
                || record.getStoredMessage() == null
                || record.getStoredMessage().getMessageId() == null
                || record.getStoredMessage().getMessage() == null) {
            throw new IllegalStateException("CommitLog 记录缺少必要字段");
        }
    }
}
