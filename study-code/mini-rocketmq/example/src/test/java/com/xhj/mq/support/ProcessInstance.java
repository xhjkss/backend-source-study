package com.xhj.mq.support;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * ProcessInstance
 *
 * @author XJks
 * @description 一次独立进程运行的资源对象，持有进程句柄与输出读取线程，负责等待、终止和回收。
 * <p>{@link #start(List)} 先通过 {@link ProcessBuilder#start()} 创建进程，再接管资源并启动输出读取。
 * 构造方法只建立对象与资源的关系，不执行读取循环；本类没有 main，不决定 Java 或 JUnit 的入口。
 * <p>进程是否存活由 {@link #isAlive()} 实时查询；输出是否读取完毕和本对象是否完成回收分别记录。
 * 即使进程在构造前已经退出，也继续读取已有输出，不能把“进程退出”当成“输出已读完”。
 * <p>标准错误并入标准输出后按 UTF-8 读取，一个专用线程持续排空管道，不需要线程池。
 * {@link #awaitOutput(String, Duration)} 匹配完整行，{@link #awaitOutputPrefix(String, Duration)}
 * 识别带附加数据的标记，{@link #sendInput(String)} 写入单行控制数据；其含义由调用方定义。
 * 已读输出保存在内存中，本组件用于输出量有限的受控进程，只接管直接启动的进程，不接管后代进程树。
 * <p>使用 try-with-resources 表达资源所有权；初始化失败会回收已创建资源，
 * {@link #close()} 只在全部清理成功后记录关闭完成，失败时允许调用方重试。
 */
public final class ProcessInstance implements AutoCloseable {
    /**
     * 清理时等待进程与读取线程退出的各阶段上限，不表示整个清理流程共用一个期限。
     */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    /**
     * 本对象接管的进程句柄；运行状态由 Process 提供，不在构造时另存一份快照。
     */
    private final Process process;

    /**
     * 保护输出记录、读取完成状态和读取异常，读取线程与等待方通过它交换状态。
     */
    private final Object outputMonitor = new Object();

    /**
     * 已读取的完整输出行；等待开始前产生的标记同样保留。
     */
    private final List<String> outputLineList = new ArrayList<>();

    /**
     * 输出已到末尾或读取已失败；与进程是否存活是两个独立状态。
     */
    private boolean outputFinished;

    /**
     * 输出读取失败的原因，由读取线程保存并交给等待方报告。
     */
    private IOException outputIOException;

    /**
     * 只执行一次 readOutput 调用，该调用内部循环读取直到 EOF 或读取异常。
     */
    private final Thread outputReaderThread;

    /**
     * 资源是否已全部回收；只由同步的 close 访问，清理失败时仍保持 false。
     */
    private boolean closed;

    /**
     * 建立句柄和读取线程的对应关系；线程尚未启动，不根据瞬时存活状态选择另一套构造方式。
     */
    private ProcessInstance(Process process) {
        this.process = process;
        outputReaderThread = new Thread(this::readOutput, "process-output-" + process.pid());
        outputReaderThread.setDaemon(true);
    }

    /**
     * 按完整命令列表启动进程，并返回接管其句柄与输出线程的对象。
     *
     * @param commandList 第一项是可执行程序，其余各项是独立参数；含空格的参数不需要手工加引号
     * @return 进程资源对象，进程可能很快退出；创建成功不表示其中的应用已经完成初始化
     * @throws IOException 操作系统无法启动指定程序
     */
    public static ProcessInstance start(List<String> commandList) throws IOException {
        // 1. 先固定启动参数，避免调用方随后修改原列表影响本次执行。
        List<String> argumentList = List.copyOf(Objects.requireNonNull(commandList, "command"));
        if (argumentList.isEmpty() || argumentList.get(0).isBlank()) {
            throw new IllegalArgumentException("启动命令必须包含可执行程序");
        }

        // 2. 创建操作系统进程；后续接管失败时，attach 负责回收它。
        Process process = new ProcessBuilder(argumentList).redirectErrorStream(true).start();
        return attach(process);
    }

    /**
     * 接管已经创建的进程，完成输出线程启动；失败时释放所有已经创建的资源，再抛出原始异常。
     * <p>资源所有权从此处转入本组件；接管失败时也由本组件尝试回收，清理失败会附在原异常中。
     */
    static ProcessInstance attach(Process process) {
        Objects.requireNonNull(process, "process");
        ProcessInstance instance = null;
        try {
            // 1. 构造完成后再启动线程，读取任务看到的是已完成初始化的对象。
            instance = new ProcessInstance(process);
            // TODO:这里只启动读取线程；直接调用 readOutput 会阻塞接管流程，调用方无法拿到句柄安排终止。
            instance.outputReaderThread.start();
            return instance;
        } catch (RuntimeException | Error failureThrowable) {
            // 2. 构造或 Thread.start 失败时仍要回收进程；清理异常附在原始异常上，不覆盖原因。
            try {
                releaseResources(process, instance == null ? null : instance.outputReaderThread);
            } catch (IOException | RuntimeException | Error cleanupFailureThrowable) {
                failureThrowable.addSuppressed(cleanupFailureThrowable);
            }
            throw failureThrowable;
        }
    }

    /**
     * 查询调用时刻进程是否仍在运行；返回后进程仍可能立即退出，不能将它当成状态锁。
     *
     * @return Process 提供的当前存活状态
     */
    public boolean isAlive() {
        return process.isAlive();
    }

    /**
     * 等待指定的完整输出行；匹配历史记录，不消费或删除已经读取的行。
     *
     * @param expectedLine 调用方约定的完整一行，不能包含换行符
     * @param timeout      正数等待上限
     * @throws IOException          读取失败或输出已结束却没有匹配行
     * @throws TimeoutException     等待匹配超时
     * @throws InterruptedException 调用线程被中断
     */
    public void awaitOutput(String expectedLine, Duration timeout)
            throws IOException, TimeoutException, InterruptedException {
        awaitMatchingOutput(expectedLine, timeout, false);
    }

    /**
     * 等待第一条以给定前缀开头的输出，例如服务进程报告的 READY 加实际端口。
     * <p>返回整行，允许调用方解析其余数据；重复等待会匹配同一条历史行，不隐式推进读取位置。
     *
     * @param prefix  不能是空白或包含换行符，末尾空格仍是需要匹配的字符
     * @param timeout 正数等待上限
     * @return 已记录的第一条匹配行
     * @throws IOException          读取失败或输出结束但没有匹配
     * @throws TimeoutException     等待匹配超时
     * @throws InterruptedException 调用线程被中断
     */
    public String awaitOutputPrefix(String prefix, Duration timeout)
            throws IOException, TimeoutException, InterruptedException {
        return awaitMatchingOutput(prefix, timeout, true);
    }

    /**
     * 完整行和前缀匹配共用同一份历史输出、期限与条件等待，不增加第二条读取线程。
     */
    private String awaitMatchingOutput(String expectedLine, Duration timeout, boolean prefixMatch)
            throws IOException, TimeoutException, InterruptedException {
        Objects.requireNonNull(expectedLine, "expectedLine");
        if (expectedLine.isBlank() || expectedLine.contains("\n") || expectedLine.contains("\r")) {
            throw new IllegalArgumentException("输出标记必须是非空的完整一行或前缀");
        }
        long remaining = positiveNanos(timeout);
        long deadline = System.nanoTime() + remaining;
        synchronized (outputMonitor) {
            while (true) {
                // 1. 先查历史，避免输出早于等待发生；前缀只用于明确带附加数据的标记。
                for (String line : outputLineList) {
                    boolean matches =
                            prefixMatch ? line.startsWith(expectedLine) : line.equals(expectedLine);
                    if (matches) {
                        return line;
                    }
                }
                if (outputFinished) {
                    throw new IOException(
                            "子进程未输出 "
                                    + expectedLine
                                    + " 就结束读取。已读取输出：\n"
                                    + String.join(System.lineSeparator(), outputLineList),
                            outputIOException);
                }
                if (remaining <= 0) {
                    throw new TimeoutException(
                            "等待子进程输出 "
                                    + expectedLine
                                    + " 超时。已读取输出：\n"
                                    + String.join(System.lineSeparator(), outputLineList));
                }

                // 2. 等待会释放锁；任意新行或读取结束都会唤醒，醒来后必须重新检查目标。
                TimeUnit.NANOSECONDS.timedWait(outputMonitor, remaining);
                remaining = deadline - System.nanoTime();
            }
        }
    }

    /**
     * 向进程标准输入写入一行 UTF-8 控制数据并立即 flush；不承担业务消息的网络传输。
     * <p>与 close 共用对象锁，避免清理管道时还在写入。进程退出后报告 IOException。
     *
     * @param line 不含换行符的单行内容，方法自行补充行结束符
     * @throws IOException 进程已退出、资源已关闭或管道写入失败
     */
    public synchronized void sendInput(String line) throws IOException {
        Objects.requireNonNull(line, "line");
        if (line.contains("\n") || line.contains("\r")) {
            throw new IllegalArgumentException("每次只能写入一行控制数据");
        }
        if (closed || !process.isAlive()) {
            throw new IOException("进程已退出或资源已关闭，不能继续写入输入管道");
        }
        process.getOutputStream().write((line + "\n").getBytes(StandardCharsets.UTF_8));
        process.getOutputStream().flush();
    }

    /**
     * 等待子进程实际退出，返回操作系统提供的退出码；不主动终止进程。
     *
     * @param timeout 等待退出的正数时限
     * @return 子进程退出码，具体含义由所运行的程序约定
     * @throws TimeoutException     子进程未在期限内退出
     * @throws InterruptedException 当前等待线程被中断
     */
    public int awaitExit(Duration timeout) throws TimeoutException, InterruptedException {
        if (!process.waitFor(positiveNanos(timeout), TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("子进程未在期限内退出");
        }
        return process.exitValue();
    }

    /**
     * 强制终止仍在运行的进程并等待退出；已经退出时直接等待确认，不重复报错或改写退出码。
     * <p>本方法幂等，只保证终止操作完成，不证明进程退出由哪次调用造成。
     *
     * @param timeout 等待终止完成的正数时限
     * @throws TimeoutException     进程未在期限内退出
     * @throws InterruptedException 当前等待线程被中断
     */
    public void terminateForcibly(Duration timeout) throws TimeoutException, InterruptedException {
        long nanos = positiveNanos(timeout);
        if (process.isAlive()) {
            process.destroyForcibly();
        }
        if (!process.waitFor(nanos, TimeUnit.NANOSECONDS)) {
            throw new TimeoutException("进程未在期限内结束");
        }
    }

    /**
     * 读取完整输出行并通知等待方；出现 EOF 或读取失败时也唤醒等待方，使其及时报告原因。
     */
    private void readOutput() {
        try (BufferedReader reader =
                     new BufferedReader(
                             new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                synchronized (outputMonitor) {
                    outputLineList.add(line);
                    outputMonitor.notifyAll();
                }
            }
        } catch (IOException ioException) {
            synchronized (outputMonitor) {
                outputIOException = ioException;
            }
        } finally {
            synchronized (outputMonitor) {
                outputFinished = true;
                outputMonitor.notifyAll();
            }
        }
    }

    /**
     * 等待必须有正的上限，避免调用方永久阻塞。
     */
    private static long positiveNanos(Duration timeout) {
        long nanos = Objects.requireNonNull(timeout, "timeout").toNanos();
        if (nanos <= 0) {
            throw new IllegalArgumentException("等待时长必须为正");
        }
        return nanos;
    }

    /**
     * 清理启动回滚和正常关闭共有的资源；管道关闭或等待失败仍继续其余清理，最终保留这些错误。
     *
     * @param process      已启动、需要本组件回收的进程
     * @param readerThread 输出读取线程，构造失败尚未创建线程时为 null
     * @throws IOException 清理过程未全部成功，或等待时被中断
     */
    private static void releaseResources(Process process, Thread readerThread) throws IOException {
        List<Exception> failureList = new ArrayList<>();
        boolean interrupted = false;
        try {
            // 1. 先让仍在运行的进程退出，解除它对输出管道的写入；已退出时保留原退出码。
            if (process.isAlive()) {
                process.destroyForcibly();
            }
            try {
                if (!process.waitFor(CLOSE_TIMEOUT.toNanos(), TimeUnit.NANOSECONDS)) {
                    failureList.add(new IOException("清理时进程仍未结束"));
                }
            } catch (InterruptedException interruptedException) {
                interrupted = true;
                failureList.add(interruptedException);
            }

            // 2. 关闭本对象拥有的三个管道；某个管道关闭失败也继续处理其他资源。
            for (Closeable stream :
                    List.of(
                            process.getOutputStream(),
                            process.getInputStream(),
                            process.getErrorStream())) {
                try {
                    stream.close();
                } catch (IOException ioException) {
                    failureList.add(ioException);
                }
            }

            // 3. 等待读取线程实际结束；interrupt 不能代替关闭阻塞读取的管道。
            if (readerThread != null) {
                try {
                    TimeUnit.NANOSECONDS.timedJoin(readerThread, CLOSE_TIMEOUT.toNanos());
                    if (readerThread.isAlive()) {
                        failureList.add(new IOException("进程输出读取线程尚未退出"));
                    }
                } catch (InterruptedException interruptedException1) {
                    interrupted = true;
                    failureList.add(interruptedException1);
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        if (!failureList.isEmpty()) {
            IOException ioException1 = new IOException("回收进程资源失败");
            for (Exception exception : failureList) {
                ioException1.addSuppressed(exception);
            }
            throw ioException1;
        }
    }

    /**
     * 回收进程、管道与输出线程；完成后重复调用不再清理，失败时保留再次尝试的机会。
     */
    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        releaseResources(process, outputReaderThread);
        closed = true;
    }
}
