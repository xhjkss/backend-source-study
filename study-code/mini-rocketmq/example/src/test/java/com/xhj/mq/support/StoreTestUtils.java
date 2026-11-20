package com.xhj.mq.support;

import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;

/**
 * 只负责 JUnit 磁盘目录分配；不包装 BrokerConfig、不返回 Builder，也不在生产代码加入测试模式。
 */
public final class StoreTestUtils {
    private StoreTestUtils() {
    }

    /**
     * 目录生命周期交给当前测试的 TemporaryFolder，多个 Broker 各用一个子目录。
     */
    public static Path createDirectory(TemporaryFolder temporaryFolder) {
        try {
            return temporaryFolder.newFolder().toPath();
        } catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
    }
}
