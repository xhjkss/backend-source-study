package com.xhj.mq.store.config;

import lombok.Builder;
import lombok.Data;

import java.nio.file.Path;

/**
 * MessageStoreConfig
 * <p>
 * TODO:
 *  这是启动配置对象，没有单独的同名数据文件。storePathRootDir 是一个 Broker 独占的根目录，子目录由 DefaultMessageStore 组装。
 *  mappedFileSizeCommitLog 沿用官方配置名，在本例只表示日志段逻辑跨度；实际使用 FileChannel，不实现 mmap，也不预分配整段空间。
 *  重开已有目录应保持原段跨度，它参与日志地址计算；调整数值不是在线扩容或磁盘格式迁移操作。
 * <p>
 * TODO:
 *  多 Topic 六消息案例显式把 mappedFileSizeCommitLog 设为 512，仅用于直观看到切段；没有改变本类默认的 16 MiB。
 *  段按字节容量切换，不按“每段固定两条消息”或“每个 Topic 一个文件”切换。文件名基址 0、512、1024 来自这项配置。
 *
 * @author XJks
 * @description 配置角色对照 {@link org.apache.rocketmq.store.config.MessageStoreConfig}；只保留目录和 CommitLog 分段大小。
 * <p>默认目录由运行用户的 home 推导，不嵌入作者机器路径；多个 Broker 必须配置不同目录。
 */
@Data
@Builder
public final class MessageStoreConfig {
    /**
     * Broker 独占的持久目录。
     */
    @Builder.Default
    private final Path storePathRootDir =
            Path.of(System.getProperty("user.home"), ".mini-rocketmq", "store");

    /**
     * JSONL 段的逻辑跨度；不预分配这一大小的磁盘空间，不冒充 mmap。
     */
    @Builder.Default
    private final int mappedFileSizeCommitLog = 16 * 1024 * 1024;
}
