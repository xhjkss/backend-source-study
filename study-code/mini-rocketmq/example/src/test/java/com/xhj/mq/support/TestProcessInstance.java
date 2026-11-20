package com.xhj.mq.support;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * TestProcessInstance
 *
 * @author XJks
 * @description 用普通命令与可控 Process 替身验证进程资源对象，不依赖 Broker 或 JUnit 子进程入口。
 * <p>本类由 JUnit 执行；正常流程运行 java -version，故障流程通过替身稳定触发初始化与关闭失败。
 * Broker 的保存标记和异常退出恢复由
 * {@link com.xhj.mq.broker.TestBrokerStorage} 验证。
 */
public class TestProcessInstance {
    /**
     * 每个用例独占的临时目录，不在 JDK 安装目录或项目源码目录内创建测试文件。
     */
    @Rule
    public final TemporaryFolder temporary = new TemporaryFolder();

    /**
     * 每个用例的整体超时，防止进程启动或资源回收意外挂住测试。
     */
    private static final long CASE_TIMEOUT_MILLIS = 30_000;

    /**
     * 等待版本查询结束或输出关闭的阶段上限。
     */
    private static final Duration WAIT = Duration.ofSeconds(10);

    /**
     * 版本查询不会输出的标记，用于观察输出已结束却未匹配成功时的诊断。
     */
    private static final String MISSING_SIGNAL = "PROCESS_INSTANCE_EXPECTED_LINE";

    /**
     * 受控进程输出的一整行，随后结束输出，但不自动改变进程存活状态。
     */
    private static final String OUTPUT_SIGNAL = "PROCESS_OUTPUT_READY";

    /**
     * 启动普通命令并等待正常退出，再检查输出诊断、幂等终止和重复关闭。
     * <p>整个流程观察同一个进程；子进程只运行 java -version，不加载 Broker 或 JUnit 入口。
     */
    @Test(timeout = CASE_TIMEOUT_MILLIS)
    public void testProcessLifecycleAfterNormalExit() throws Exception {
        // 1. 启动当前 Java 的版本查询；退出码 0 表示该命令正常结束。
        List<String> commandList =
                List.of(JavaProcessUtils.findJavaExecutable().toString(), "-version");
        try (ProcessInstance versionProcess = ProcessInstance.start(commandList)) {
            assertEquals(0, versionProcess.awaitExit(WAIT));
            assertFalse(versionProcess.isAlive());
            assertThrows(IOException.class, () -> versionProcess.sendInput("STOP"));

            // 2. 进程已经退出且不含约定标记，等待输出应报告结束，而不是一直等待到超时。
            IOException ioException =
                    assertThrows(
                            IOException.class,
                            () -> versionProcess.awaitOutput(MISSING_SIGNAL, WAIT));
            assertTrue(ioException.getMessage().contains(MISSING_SIGNAL));
            assertTrue(ioException.getMessage().contains("已读取输出"));

            // 3. 已退出进程的终止操作是幂等的，重复调用不报错，也不能改写原退出码。
            versionProcess.terminateForcibly(WAIT);
            versionProcess.terminateForcibly(WAIT);
            assertEquals(0, versionProcess.awaitExit(WAIT));

            // 4. 显式关闭资源后，退出 try 块还会再关闭一次，原退出码保持不变。
            versionProcess.close();
            assertEquals(0, versionProcess.awaitExit(WAIT));
        }
    }

    /**
     * 空命令、空白程序名和不存在的程序都拒绝启动，不返回没有子进程的管理对象。
     */
    @Test(timeout = CASE_TIMEOUT_MILLIS)
    public void testInvalidCommandsAreRejected() throws Exception {
        // 1. 指定不存在的程序，观察操作系统启动失败。
        {
            // 1.1. 在本用例新建的空目录里指定不存在的程序，不依赖 PATH 或 JDK 安装目录的内容。
            Path directory = temporary.newFolder("missing command data").toPath();
            Path missingExecutable = directory.resolve("missing-process-instance-command");
            assertTrue(Files.notExists(missingExecutable));
            List<String> commandList = List.of(missingExecutable.toString());

            // 1.2. 启动失败交给调用方处理，没有子进程需要正常关闭。
            assertThrows(IOException.class, () -> ProcessInstance.start(commandList));
        }

        // 2. 缺少有效的程序名称，组件在创建子进程前拒绝输入。
        {
            // 2.1. 没有任何命令项，无法确定要启动的程序。
            assertThrows(IllegalArgumentException.class, () -> ProcessInstance.start(List.of()));

            // 2.2. 第一项只有空白，也不能作为可执行程序名称。
            assertThrows(IllegalArgumentException.class, () -> ProcessInstance.start(List.of(" ")));
        }
    }

    /**
     * 等待参数必须表达完整的一行和正数时限，调用方写错参数时立即得到明确错误。
     */
    @Test(timeout = CASE_TIMEOUT_MILLIS)
    public void testInvalidWaitArgumentsAreRejected() throws Exception {
        // 1. 启动受控的短命令，所有参数校验都针对同一个管理对象。
        List<String> commandList =
                List.of(JavaProcessUtils.findJavaExecutable().toString(), "-version");
        try (ProcessInstance versionProcess = ProcessInstance.start(commandList)) {
            // 2. 标记与前缀不能跨行，单次输入也不能包含多条命令；等待时限必须大于零。
            assertThrows(
                    IllegalArgumentException.class,
                    () -> versionProcess.awaitOutputPrefix(" ", WAIT));
            assertThrows(
                    IllegalArgumentException.class, () -> versionProcess.sendInput("ACK\nSTOP"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> versionProcess.awaitOutput("first\nsecond", WAIT));
            assertThrows(
                    IllegalArgumentException.class, () -> versionProcess.awaitOutput(" ", WAIT));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> versionProcess.awaitOutput(MISSING_SIGNAL, Duration.ZERO));
            assertThrows(
                    IllegalArgumentException.class, () -> versionProcess.awaitExit(Duration.ZERO));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> versionProcess.terminateForcibly(Duration.ZERO));
        }
    }

    /**
     * 初始化失败会回收已经创建的资源，关闭失败则允许再次尝试；用可控 Process 避免依赖系统偶发故障。
     * <p>替身只改变指定故障点，实际仍由 {@link ProcessInstance#attach(Process)} 完成接管与清理。
     */
    @Test(timeout = CASE_TIMEOUT_MILLIS)
    public void testInitializationRollbackAndCloseRetry() throws Exception {
        // 1. 读取进程标识时故意失败，构造尚未完成也必须终止进程并关闭管道。
        {
            ControlledProcess process = new ControlledProcess();
            IllegalStateException expectedIllegalStateException =
                    new IllegalStateException("模拟读取进程标识失败");
            process.initializationIllegalStateException = expectedIllegalStateException;
            IllegalStateException illegalStateException =
                    assertThrows(
                            IllegalStateException.class, () -> ProcessInstance.attach(process));
            assertSame(expectedIllegalStateException, illegalStateException);
            assertFalse(process.isAlive());
            assertEquals(1, process.terminationRequests);
            assertEquals(1, process.inputCloseAttempts);
            assertEquals(0, illegalStateException.getSuppressed().length);
        }

        // 2. 输出先结束而进程仍存活，证明输出完成不等于进程退出。
        {
            ControlledProcess process = new ControlledProcess();
            try (ProcessInstance instance = ProcessInstance.attach(process)) {
                instance.awaitOutput(OUTPUT_SIGNAL, WAIT);
                assertEquals(OUTPUT_SIGNAL, instance.awaitOutputPrefix("PROCESS_OUTPUT_", WAIT));
                instance.sendInput("ACK");
                assertEquals("ACK\n", process.processInput.toString(StandardCharsets.UTF_8));
                assertThrows(IOException.class, () -> instance.awaitOutput(MISSING_SIGNAL, WAIT));
                assertTrue(instance.isAlive());

                // 3. 第一次关闭在管道处失败，不能提前标为关闭完成，进程仍应已被终止。
                process.inputCloseAllowed = false;
                IOException ioException = assertThrows(IOException.class, instance::close);
                assertFalse(instance.isAlive());
                assertEquals(1, process.terminationRequests);
                assertEquals(1, process.inputCloseAttempts);
                assertEquals(1, ioException.getSuppressed().length);
                assertEquals("模拟管道关闭失败", ioException.getSuppressed()[0].getMessage());

                // 4. 故障解除后重试清理；只有本次成功后，后续 close 才不再接触资源。
                process.inputCloseAllowed = true;
                instance.close();
                assertEquals(2, process.inputCloseAttempts);
                instance.close();
                assertEquals(2, process.inputCloseAttempts);
                assertEquals(1, process.terminationRequests);
            }
        }
    }

    /**
     * ControlledProcess
     *
     * @author XJks
     * @description 不创建操作系统进程的测试替身，稳定注入初始化或管道关闭故障。
     * <p>输出固定为一行后 EOF；存活状态只有收到终止请求才变化，便于独立观察这两类状态。
     */
    private static final class ControlledProcess extends Process {
        /**
         * 仅用于读取线程的名称，不表示真实操作系统进程，也不会用于向操作系统发送信号。
         */
        private static final long SIMULATED_PID = 1;

        /**
         * 测试指定的初始化异常；为空时正常提供标识。
         */
        private IllegalStateException initializationIllegalStateException;

        /**
         * 管道是否允许成功关闭，由测试在两次 close 之间解除故障。
         */
        private boolean inputCloseAllowed = true;

        /**
         * 记录管道清理尝试次数，证明失败后的 close 没有被错误跳过。
         */
        private int inputCloseAttempts;

        /**
         * 记录实际收到的终止请求次数，证明清理已退出进程不重复请求终止。
         */
        private int terminationRequests;

        /**
         * 模拟存活状态，通过同步方法访问，不依赖读取线程何时完成。
         */
        private boolean alive = true;

        /**
         * 父程序向进程写入的管道；只在此管道注入关闭错误，输出读取不受干扰。
         */
        private final ByteArrayOutputStream processInput =
                new ByteArrayOutputStream() {
                    @Override
                    public void close() throws IOException {
                        inputCloseAttempts++;
                        if (!inputCloseAllowed) {
                            throw new IOException("模拟管道关闭失败");
                        }
                        super.close();
                    }
                };

        /**
         * 进程输出在标记行后立即 EOF，进程本身可以继续存活。
         */
        private final InputStream processOutput =
                new ByteArrayInputStream((OUTPUT_SIGNAL + "\n").getBytes(StandardCharsets.UTF_8));

        /**
         * 没有额外错误输出，仍保留独立的可关闭管道对象。
         */
        private final InputStream processError = InputStream.nullInputStream();

        /**
         * 返回父程序写入端。
         */
        @Override
        public OutputStream getOutputStream() {
            return processInput;
        }

        /**
         * 返回进程标准输出端。
         */
        @Override
        public InputStream getInputStream() {
            return processOutput;
        }

        /**
         * 返回进程标准错误端。
         */
        @Override
        public InputStream getErrorStream() {
            return processError;
        }

        /**
         * 等待模拟终止完成，终止请求会唤醒等待方。
         */
        @Override
        public synchronized int waitFor() throws InterruptedException {
            while (alive) {
                wait();
            }
            return 0;
        }

        /**
         * 保留 Process 的约定：尚未退出时不能读取退出码。
         */
        @Override
        public synchronized int exitValue() {
            if (alive) {
                throw new IllegalThreadStateException("模拟进程尚未退出");
            }
            return 0;
        }

        /**
         * Process 的默认 destroyForcibly 会调用此方法，替身在这里完成模拟退出。
         */
        @Override
        public synchronized void destroy() {
            terminationRequests++;
            alive = false;
            notifyAll();
        }

        /**
         * 提供与输出是否 EOF 无关的存活状态。
         */
        @Override
        public synchronized boolean isAlive() {
            return alive;
        }

        /**
         * 在初始化阶段提供明确的失败注入点。
         */
        @Override
        public long pid() {
            if (initializationIllegalStateException != null) {
                throw initializationIllegalStateException;
            }
            return SIMULATED_PID;
        }
    }
}
