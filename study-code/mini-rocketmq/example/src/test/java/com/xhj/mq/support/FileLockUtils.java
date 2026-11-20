package com.xhj.mq.support;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * FileLockUtils
 *
 * @author XJks
 * @description 测试侧的文件锁可用性等待，只探测指定文件，不创建文件或持有存储所有权。
 * <p>成功只表示本次探测取得并释放了独占锁，不保证返回后其他进程不会再次取得该锁。
 */
public final class FileLockUtils {
    /**
     * 静态工具类不需要实例。
     */
    private FileLockUtils() {
    }

    /**
     * 在期限内等待整个文件的独占锁可用，每次取得后立即释放。
     *
     * @param lockFile     已存在的锁文件，名称和所属业务由调用方决定
     * @param timeout      正数等待上限，使用单调时间度量
     * @param pollInterval 正数探测间隔，每次睡眠不超过剩余等待时间
     * @throws IOException          打开文件、尝试加锁或释放锁失败，不把真实 I/O 故障当作锁仍被占用
     * @throws InterruptedException 等待线程被中断
     * @throws TimeoutException     期限内没有取得锁，异常中包含锁文件路径
     */
    public static void awaitLockAvailable(Path lockFile, Duration timeout, Duration pollInterval)
            throws IOException, InterruptedException, TimeoutException {
        Objects.requireNonNull(lockFile, "lockFile");
        long timeoutNanos = Objects.requireNonNull(timeout, "timeout").toNanos();
        long intervalNanos = Objects.requireNonNull(pollInterval, "pollInterval").toNanos();
        if (timeoutNanos <= 0 || intervalNanos <= 0) {
            throw new IllegalArgumentException("等待上限与探测间隔必须为正数");
        }

        // 1. 只打开已有文件，避免一次等待操作悄悄创建或修复被测文件。
        long started = System.nanoTime();
        try (FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.WRITE)) {
            while (System.nanoTime() - started < timeoutNanos) {
                if (Thread.interrupted()) {
                    throw new InterruptedException("等待文件锁可用时被中断");
                }

                // 2. 其他进程占用时返回 null；本 JVM 的重叠锁会抛异常，两者都表示本次尚不可用。
                try (FileLock lock = channel.tryLock()) {
                    if (lock != null) {
                        return;
                    }
                } catch (OverlappingFileLockException occupiedOverlappingFileLockException) {
                    // 继续等待占用者释放；其他 I/O 异常保持原样向上传播。
                }

                // 3. 轮询实际锁状态，不用一次固定睡眠推测锁已经释放。
                long remaining = timeoutNanos - (System.nanoTime() - started);
                if (remaining > 0) {
                    TimeUnit.NANOSECONDS.sleep(Math.min(intervalNanos, remaining));
                }
            }
        }
        throw new TimeoutException("等待文件锁可用超时：" + lockFile);
    }
}
