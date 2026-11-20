package com.xhj.mq.store;

import com.google.gson.ExclusionStrategy;
import com.google.gson.FieldAttributes;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;
import com.xhj.mq.model.store.BrokerState;
import com.xhj.mq.model.store.StoredMessage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;

/**
 * StoreCheckpoint
 * <p>
 * 源码对照：{@link org.apache.rocketmq.store.StoreCheckpoint}，只对照提交边界职责，不照搬文件内容。
 * <p>
 * TODO:
 *  checkpoint.json 是正式元数据：Broker/Topic/订阅定义、记录编号、候选顺序、各组进度、死信引用及 commitLogOffset。
 *  正文已经在 CommitLog；本类 Gson 排除 StoredMessage.message，避免每次 Ack 重写全部正文。恢复由 {@link DefaultMessageStore#load} 补回正文。
 *  checkpoint.json.tmp 是当前候选版本；写完并 force 之后才原子替换正式文件。恢复只认 checkpoint.json，不因临时文件更新就采用它。
 *  broker.lock 只是文件锁的承载文件：{@link #load()} 取得操作系统锁，{@link #close()} 关闭通道释放锁；文件存在不等于仍有人持锁。
 *  这不是同时原子修改三个文件。正文和索引先写出，正式检查点最后发布；旧检查点仍有效时，新追加尾部按未提交处理。
 *  原子替换之后若读取文件属性又失败，调用方仍会收到异常，但正式文件可能已经更新；不能把任何异常都解释成肯定未提交。
 *  当前实现不单独 force 父目录元数据，也不提供复制容灾；这里解释的是本例的提交/进程恢复协议，不是任意断电场景的完整保证。
 * <p>
 * TODO:
 *  仍以 {@link DefaultMessageStore} 的六条消息为例。以下观察范围始终是 group2Deliveries.search 中指向 events/Q0/offset=0 的完整进度对象，不是整个 checkpoint 文件：
 *  <pre>
 *  六条发送完成、search 尚未领取 M1：
 *  {"topic":"events","queueId":0,"offset":0,"deliveryAttempt":0,"acknowledged":false}
 *  search 领取 M1、尚未确认：
 *  {"topic":"events","queueId":0,"offset":0,"deliveryAttempt":1,"acknowledged":false}
 *  search 确认 M1 后：
 *  {"topic":"events","queueId":0,"offset":0,"deliveryAttempt":1,"acknowledged":true,"acknowledgedDeliveryId":"00000000-0000-0000-0000-000000000100"}
 *  与此同时 audit 对 M1 的完整进度仍是：
 *  {"topic":"events","queueId":0,"offset":0,"deliveryAttempt":0,"acknowledged":false}
 *  </pre>
 *  以上三个阶段日志仍是三段六条、索引仍是三文件六行、commitLogOffset 始终 1453；确认没有新增正文或移动 pos。
 *  search 确认不替 audit 确认；工作状态可用同一正文关联两个消费组，检查点分别保留各自进度。
 *  全部六条消息的编号分布和 10 条组进度计数见 {@link com.xhj.mq.model.store.BrokerState}；当前有效 handle/期限不随这份文件持久化。
 *  进程重开时从正式检查点与日志恢复；本例重新打开后，日志/索引内容和已确认进度保持不变，而不是把已确认正文删除。
 *
 * @author XJks
 * @description 记录已提交的日志边界及 Broker 元数据；正文只存在 CommitLog，不能从检查点读正文。
 * <p>本例将进度元数据与日志边界原子提交，简化官方多个配置/检查点文件；不是官方磁盘格式。
 */
public final class StoreCheckpoint implements AutoCloseable {
    /**
     * 同一个 Broker 的存储根目录；正式/临时检查点与目录锁都位于这里。
     */
    private final Path directory;

    /**
     * 只编码检查点元数据的 Gson；正文日志使用 JsonMessageCodec 的另一套记录编码。
     */
    private final Gson gson =
            new GsonBuilder()
                    .setPrettyPrinting()
                    .setStrictness(Strictness.STRICT)
                    .addSerializationExclusionStrategy(
                            new ExclusionStrategy() {
                                @Override
                                public boolean shouldSkipField(FieldAttributes field) {
                                    // TODO:只从检查点排除正文；CommitLog 的记录仍必须包含完整 Message。
                                    return field.getDeclaringClass() == StoredMessage.class
                                            && field.getName().equals("message");
                                }

                                @Override
                                public boolean shouldSkipClass(Class<?> type) {
                                    return false;
                                }
                            })
                    .create();

    /**
     * broker.lock 的打开通道，关闭它才释放本实例持有的操作系统文件锁。
     */
    private FileChannel lockChannel;

    /**
     * 目录独占权；不是消息锁，也不表示某个消费组占有队列。
     */
    private FileLock lock;

    /**
     * 正式检查点最近一次成功采样的属性基线，不是另一份 BrokerState 或提交记录。
     */
    private BasicFileAttributes committedAttributes;

    public StoreCheckpoint(Path directory) {
        this.directory = directory.toAbsolutePath().normalize();
    }

    /**
     * 取得目录独占锁，读取正式检查点，不用临时文件覆盖或补救坏的正式文件。
     * <p>
     * TODO:
     *  1. 先打开 broker.lock 并 tryLock；真正排斥另一个 Broker 的是操作系统文件锁，不是检查文件名是否存在。
     *  2. 只读 checkpoint.json。无正式文件时返回 null，由上层再确认是否存在不能按空库覆盖的 CommitLog。
     *  3. 解析元数据并核对格式版本；更深入的记录身份、配置与组进度校验由存储和 Broker 分别完成。
     *  4. 保存正式文件属性，供 {@link #checkHealthy()} 检查运行中可观察的外部改写；这不是 CRC 或防篡改机制。
     */
    public BrokerState load() {
        if (lockChannel != null) {
            throw new IllegalStateException("存储已被一个 Broker 使用");
        }
        try {
            // 1. 锁覆盖整个打开期间，防止两个进程同时追加日志并覆盖同一检查点。
            Files.createDirectories(directory);
            lockChannel =
                    FileChannel.open(
                            directory.resolve("broker.lock"),
                            StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE);
            try {
                lock = lockChannel.tryLock();
            } catch (OverlappingFileLockException exception) {
                throw new IllegalStateException("存储目录已被其他 Broker 使用：" + directory, exception);
            }
            if (lock == null) {
                throw new IllegalStateException("存储目录已被其他 Broker 使用：" + directory);
            }
            // 2. 只读取正式版本；即使旁边有 checkpoint.json.tmp，也不能认定它已经提交。
            Path file = directory.resolve("checkpoint.json");
            if (Files.notExists(file)) {
                if (Files.exists(directory.resolve("broker-state.json"))) {
                    throw new IllegalStateException("检测到旧版全量 JSON 快照，请显式迁移数据目录");
                }
                return null;
            }
            // 3. 先核对元数据的解析和版本，正文关联及业务布局还要由上层继续校验。
            BrokerState state =
                    gson.fromJson(
                            Files.readString(file, StandardCharsets.UTF_8), BrokerState.class);
            if (state == null || state.getFormatVersion() != BrokerState.FORMAT_VERSION) {
                throw new IllegalStateException(
                        "不支持的存储格式标识：文件="
                                + file.toAbsolutePath()
                                + "，实际="
                                + (state == null ? "缺失" : state.getFormatVersion())
                                + "，期望="
                                + BrokerState.FORMAT_VERSION
                                + "。原数据未覆盖；请显式处理旧数据，或备份后使用新目录。");
            }
            committedAttributes = Files.readAttributes(file, BasicFileAttributes.class);
            return state;
        } catch (JsonParseException | NumberFormatException exception) {
            throw new IllegalStateException("检查点 JSON 数据非法", exception);
        } catch (IOException exception) {
            throw new UncheckedIOException("无法恢复检查点", exception);
        }
    }

    /**
     * 写出候选元数据，再原子替换正式检查点以发布本次提交。
     * <p>
     * TODO:
     *  调用前提：{@link DefaultMessageStore#saveState} 已先 force CommitLog 与 ConsumeQueue，本方法不代替它们刷盘。
     *  1. 编码不含正文的 BrokerState；工作状态中的 commitLogOffset 是本次候选日志末尾。
     *  2. 写 checkpoint.json.tmp，循环写完全部字节，再 force 临时文件并关闭写通道。
     *  3. {@link java.nio.file.Files#move} 使用 ATOMIC_MOVE/REPLACE_EXISTING 发布正式文件；所用文件系统必须支持该操作。
     *  4. 更新外部改写检测的属性基线。任何阶段失败都向上传播，不能忽略后继续接单；不保证失败一定发生在发布之前。
     */
    public void flush(BrokerState state) {
        if (lock == null || !lock.isValid()) {
            throw new IllegalStateException("存储尚未打开");
        }
        // 1. 同一份元数据中同时保存日志边界与各组进度，正文由序列化排除规则跳过。
        byte[] bytes = gson.toJson(state).getBytes(StandardCharsets.UTF_8);
        Path temporary = directory.resolve("checkpoint.json.tmp");
        try {
            // 2. 先写候选文件并 force；直接覆盖正式文件会让进程中断时留下半份检查点。
            try (FileChannel output =
                    FileChannel.open(
                            temporary,
                            StandardOpenOption.CREATE,
                            StandardOpenOption.TRUNCATE_EXISTING,
                            StandardOpenOption.WRITE)) {
                ByteBuffer buffer = ByteBuffer.wrap(bytes);
                while (buffer.hasRemaining()) {
                    output.write(buffer);
                }
                output.force(true);
            }
            // 3. 正式检查点在这里切换；它是本例恢复时选择旧/新提交状态的依据。
            Files.move(
                    temporary,
                    directory.resolve("checkpoint.json"),
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            // 4. 发布后的属性采样也可能失败；异常不等于正式检查点肯定没有更新。
            committedAttributes =
                    Files.readAttributes(
                            directory.resolve("checkpoint.json"), BasicFileAttributes.class);
        } catch (IOException exception) {
            throw new UncheckedIOException("无法保存检查点", exception);
        }
    }

    /**
     * 检查正式文件的可观察外部变化，避免以工作集静默覆盖被改坏的元数据。
     * <p>
     * TODO:
     *  size/mtime/fileKey 只是运行期误操作检测；没有逐字节校验，也没有保证识别一切内容修改。
     *  发现正式文件删除、不可读取或属性变化时向上报错，由 {@link DefaultMessageStore#checkHealthy()} 停止后续业务。
     */
    public void checkHealthy() {
        if (committedAttributes == null) {
            return;
        }
        try {
            BasicFileAttributes current =
                    Files.readAttributes(
                            directory.resolve("checkpoint.json"), BasicFileAttributes.class);
            if (current.size() != committedAttributes.size()
                    || !current.lastModifiedTime().equals(committedAttributes.lastModifiedTime())
                    || !Objects.equals(current.fileKey(), committedAttributes.fileKey())) {
                throw new IllegalStateException("Broker 检查点在运行期间被外部修改：" + directory);
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Broker 检查点在运行期间不可读取：" + directory, exception);
        }
    }

    /**
     * 关闭文件锁通道，释放目录独占权，不删除正式检查点。
     * <p>
     * TODO:
     *  文件锁随通道关闭释放；broker.lock 作为文件仍可留在目录内，不能据此判断 Broker 还活着。
     *  关闭不补做一次检查点提交，也不把 checkpoint.json.tmp 提升为正式数据。
     */
    @Override
    public void close() {
        try {
            if (lockChannel != null) {
                lockChannel.close();
            }
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        } finally {
            lockChannel = null;
            lock = null;
            committedAttributes = null;
        }
    }
}
