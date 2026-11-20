package com.xhj.mq.support;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * TestFileLockUtils
 *
 * @author XJks
 * @description 验证真实文件锁的占用、释放与超时；不依赖 Broker 的文件名或存储格式。
 */
public class TestFileLockUtils {
    /**
     * 每个用例独立的文件目录。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 等待锁与工作线程的上限。
     */
    private static final Duration WAIT = Duration.ofSeconds(5);

    /**
     * 轮询实际文件锁状态的间隔。
     */
    private static final Duration POLL_INTERVAL = Duration.ofMillis(5);

    /**
     * 占用者释放后等待方可以完成，工具返回时没有遗留探测锁。
     */
    @Test(timeout = 15_000)
    public void testReleasedLockBecomesAvailableWithoutRetainingProbeLock() throws Exception {
        Path file = temporary.newFile("resource lock.data").toPath();
        ExecutorService waitExecutor = Executors.newSingleThreadExecutor();
        try (FileChannel owner = FileChannel.open(file, StandardOpenOption.WRITE);
             FileLock held = owner.lock()) {
            // 1. 占用者先持锁，再允许工作线程开始等待，避免靠 sleep 猜测启动顺序。
            CountDownLatch enteredLatch = new CountDownLatch(1);
            Future<?> lockAvailableFuture =
                    waitExecutor.submit(
                            () -> {
                                enteredLatch.countDown();
                                FileLockUtils.awaitLockAvailable(file, WAIT, POLL_INTERVAL);
                                return null;
                            });
            assertTrue("等待线程尚未启动", enteredLatch.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
            assertFalse(lockAvailableFuture.isDone());

            // 2. 明确释放原锁，再等待探测完成。
            held.release();
            lockAvailableFuture.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);

            // 3. 本线程能够再次取得锁，说明工具没有把探测锁留在内部。
            try (FileLock probe = owner.tryLock()) {
                assertNotNull(probe);
            }
        } finally {
            waitExecutor.shutdownNow();
            assertTrue(waitExecutor.awaitTermination(WAIT.toMillis(), TimeUnit.MILLISECONDS));
        }
    }

    /**
     * 本 JVM 的重叠锁也属于占用；超时和中断不能释放原占用者的锁。
     */
    @Test(timeout = 10_000)
    public void testOccupiedLockReportsTimeoutAndInterruption() throws Exception {
        Path file = temporary.newFile("occupied.data").toPath();
        try (FileChannel owner = FileChannel.open(file, StandardOpenOption.WRITE);
             FileLock held = owner.lock()) {
            // 1. 同 JVM 占用会产生重叠锁异常，工具应继续等待并报告有路径的超时。
            TimeoutException timeoutException =
                    assertThrows(
                            TimeoutException.class,
                            () ->
                                    FileLockUtils.awaitLockAvailable(
                                            file, Duration.ofMillis(20), POLL_INTERVAL));
            assertTrue(timeoutException.getMessage().contains(file.toString()));
            assertTrue(held.isValid());

            // 2. 中断直接传播，仍不改变原锁的所有权。
            try {
                Thread.currentThread().interrupt();
                assertThrows(
                        InterruptedException.class,
                        () -> FileLockUtils.awaitLockAvailable(file, WAIT, POLL_INTERVAL));
            } finally {
                Thread.interrupted();
            }
            assertTrue(held.isValid());
        }
    }

    /**
     * 文件不存在时不创建文件；非法期限不会进入探测。
     */
    @Test(timeout = 5_000)
    public void testMissingFileAndInvalidWaitArgumentsAreRejected() throws Exception {
        Path missing = temporary.getRoot().toPath().resolve("missing.data");
        assertThrows(
                NoSuchFileException.class,
                () -> FileLockUtils.awaitLockAvailable(missing, WAIT, POLL_INTERVAL));
        assertFalse(Files.exists(missing));
        assertThrows(
                IllegalArgumentException.class,
                () -> FileLockUtils.awaitLockAvailable(missing, Duration.ZERO, POLL_INTERVAL));
        assertThrows(
                IllegalArgumentException.class,
                () -> FileLockUtils.awaitLockAvailable(missing, WAIT, Duration.ZERO));
        assertFalse(Files.exists(missing));
    }
}
