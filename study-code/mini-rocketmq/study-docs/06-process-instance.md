# 独立进程的启动、输出与回收：ProcessInstance

本篇是选读专题。完成前五篇即可掌握 MQ 主链；只有需要观察 JVM 被强制结束后的磁盘恢复时，再阅读这里的进程与管道管理。

`ProcessInstance` 表示一次独立运行的进程，以及当前 Java 程序为它持有的句柄、管道和读取线程。它是本项目的通用测试支持组件，不是 JUnit、gRPC 或 MQ 提供的类。

先运行 [TestProcessInstance.testProcessLifecycleAfterNormalExit](../example/src/test/java/com/xhj/mq/support/TestProcessInstance.java)，再对照 [ProcessInstance](../example/src/test/java/com/xhj/mq/support/ProcessInstance.java) 阅读实现。本文从普通命令开始，再解释线程、状态与失败处理；Broker 的持久化恢复实验仍放在[存储章节](05-disk-storage.md#72-再看未正常关闭就结束进程)。

## 1. 先运行一个普通程序

### 1.1 输入是什么，应该得到什么

测试启动当前 Java 安装中的版本查询程序：

```java
List<String> command =
        List.of(JavaProcessUtils.findJavaExecutable().toString(), "-version");
try (ProcessInstance versionProcess = ProcessInstance.start(command)) {
    int exitCode = versionProcess.awaitExit(WAIT);
    assertEquals(0, exitCode);
}
```

这段代码按测试的正常流程展开，`WAIT` 是十秒的等待上限，不表示命令必须执行十秒。[JavaProcessUtils.findJavaExecutable](../example/src/test/java/com/xhj/mq/support/JavaProcessUtils.java) 按当前运行环境的 `java.home/bin` 查找 `java` 或 `java.exe`，不把本机安装目录写死，也不让每个测试类再维护一份查找方法。

| 命令列表中的位置 | 内容                | 用途           |
|----------|-------------------|--------------|
| 第一项      | 当前 Java 启动程序的完整路径 | 告诉操作系统启动哪个程序 |
| 第二项      | `-version`        | 要求该程序输出版本并退出 |

列表中的每一项是一个独立参数。路径含空格时不额外添加引号；当前代码把列表直接交给 `ProcessBuilder`，没有经过 PowerShell、cmd 或其他命令解释器。

这里期望退出码为 `0`，因为 Java 的版本查询应正常完成。工具只返回退出码，不把所有非零结果统一改成异常；结果是否符合预期，由运行这个程序的调用方判断。

### 1.2 沿实际操作观察

1. `start(command)` 创建操作系统进程，建立输出读取线程，然后返回 `ProcessInstance` 对象。
2. 版本程序输出信息；无论它写标准输出还是标准错误，本例都合并到同一条读取管道。
3. `awaitExit(WAIT)` 等待程序退出，返回其退出码；它不主动结束程序。
4. 离开 `try` 块时调用 `close()`，关闭管道并等待读取线程结束；如果程序仍在运行，还会请求强制终止。

版本查询很快，`start` 返回时程序可能仍在运行，也可能已经退出。因此，测试不要求紧接着调用的 `isAlive()` 一定返回 `true`。

**创建进程、程序完成初始化、进程退出、输出读完，是不同的观察时刻。** 后面的实现都围绕这些区别展开。

## 2. 对象、进程与线程分别在哪里

### 2.1 一个对象管理什么

`ProcessBuilder.start()` 创建操作系统进程，并返回 JDK 的 `Process` 对象。`ProcessInstance` 接管这个对象；它自己不是操作系统进程。

```mermaid
flowchart LR
    subgraph Parent["运行测试的 JVM"]
        Caller["调用线程：启动、等待、终止"]
        Owner["ProcessInstance 对象"]
        Handle["JDK Process：进程句柄与管道入口"]
        Reader["一个专用输出读取线程"]
        Lines["outputLineList：已读取的行"]
        Caller -->|调用方法| Owner
        Owner -->|持有一个| Handle
        Owner -->|持有一个| Reader
        Reader -->|保存完整输出行| Lines
        Owner -->|匹配标记| Lines
    end
    Program["独立运行的外部程序"]
    Handle -->|等待或终止| Program
    Program -->|合并后的输出管道| Reader
```

| 对象或资源                | 数量与归属                  | 负责什么               |
|----------------------|------------------------|--------------------|
| `ProcessInstance`    | 每次 `start` 返回一个        | 组织本次运行的等待与清理       |
| `process`            | 每个实例持有一个 JDK `Process` | 访问进程状态、退出码及输入输出管道  |
| `outputReaderThread` | 每个实例一个线程，运行在调用方 JVM    | 持续读取进程输出           |
| `outputLineList`     | 每个实例一份列表               | 保存本次运行中已读取的输出      |
| `outputMonitor`      | 每个实例一个同步对象             | 协调输出读取线程与等待输出的调用线程 |

操作系统上仍存在创建者与被创建进程的关系；`ProcessInstance` 这个名字强调的是一次具体运行，不表达业务上的从属关系。外部程序的内存不属于调用方 JVM，也不是调用方的一条线程。

进程结束不会替调用方自动完成本对象的全部清理。这里使用 `AutoCloseable` 和 try-with-resources，是为了明确由谁关闭管道、等待读取线程，而不是依靠对象何时被垃圾回收。

### 2.2 三种状态不能合成一个标记

| 要观察什么     | 实际依据                             | 能说明什么                      |
|-----------|----------------------------------|----------------------------|
| 进程是否还在运行  | `process.isAlive()`              | 只说明查询时刻是否存活                |
| 输出读取是否结束  | `outputFinished`、`outputIOException` | 已遇到 EOF 或读取失败，及失败原因        |
| 本对象是否清理完成 | `closed`                         | 清理流程成功完成，后续 `close` 不再重复清理 |

例如，一个程序可以主动关闭标准输出后继续运行。若输出管道的所有写入端都已关闭，读取线程就会遇到 EOF，但 `isAlive()` 仍可为 `true`。反过来，进程已经退出时，读取线程也可能还没有处理完管道中的数据。

这些状态没有被压成一个 `RUNNING/STOPPED` 枚举：一个这样的单维枚举无法同时表达上述组合。进程存活状态直接查询 JDK，输出状态由读取线程维护，资源清理状态由 `close` 维护。

## 3. 从 start 到返回对象

### 3.1 启动、构造与开启读取分三步

当前调用顺序是：

```text
ProcessInstance.start(command)
  → 固定并校验命令列表
  → ProcessBuilder.start()：创建进程
  → attach(process)：接管已经创建的进程
      → new ProcessInstance(process)：保存句柄，创建尚未启动的 Thread
      → outputReaderThread.start()：开始异步读取
      → 返回 ProcessInstance
```

构造方法只有以下安排：

```java
this.process = process;
outputReaderThread = new Thread(this::readOutput, "process-output-" + process.pid());
outputReaderThread.setDaemon(true);
```

`this::readOutput` 把当前对象的读取方法作为 `Runnable` 交给 Thread，表示这条线程将执行什么，不是在当前调用线程里立即执行读取方法。`new Thread(...)` 只创建线程对象，后面的 `start()` 才让它开始执行。

线程名称中的编号来自实际的进程 ID，只用于识别日志和线程，不是测试预先假定的固定编号。`setDaemon(true)` 让这条读取线程本身不阻止 JVM 在其他非守护线程都结束后退出；这不等于线程已清理，本对象仍要在关闭时等待它结束。

`attach` 在构造完成之后执行 `Thread.start()`。这里不能直接调用 `readOutput()`：直接调用会占住当前线程，可能一直等到输出结束，调用方就无法拿到对象继续等待标记、检查文件锁或安排强制终止。

`attach(Process)` 是包内的资源接管方法，不是额外公开的一套启动 API。调用方正常使用 `start(List<String>)`；包内测试也通过 `attach` 接入可控的 `Process`，验证初始化失败的回收路径。

### 3.2 为什么不根据构造时的存活状态选择另一种对象

从 `ProcessBuilder.start()` 返回，到构造 `ProcessInstance`，外部程序可能已经执行完毕。这是短命令的正常行为，不能据此认为启动失败。

即使此时进程已退出，仍要接管其管道并启动输出读取。否则可能漏掉程序已经输出的结果或错误信息。`isAlive()` 返回后状态还可能马上改变，多检查一次也不能把后续状态固定下来。

因此，构造时不创建“运行中对象”和“已退出对象”两套类型，也不把某次 `isAlive()` 的结果缓存成长期状态。

### 3.3 初始化失败，谁回收已经启动的程序

操作系统进程先创建，Java 对象和读取线程后创建。后半段若失败，不能因为调用方还没拿到对象就忽略前半段资源。

`attach` 捕获构造或线程启动时的 `RuntimeException`、`Error`，执行两件事：

1. 尝试终止已创建的进程，关闭管道；若线程已经创建，也等待其结束。
2. 重新抛出原始异常。如果清理也失败，通过 `addSuppressed` 把清理错误附在原始异常上。

线程尚未创建时，清理方法的 `readerThread` 参数为 `null`；此时仍清理进程和管道，只跳过线程等待。清理并非保证永远成功，调用方能从原始异常与附加异常中看到两方面的问题。

## 4. 为什么一个读取线程就够了

### 4.1 方法只调用一次，读取不是只做一次

当前实现不使用线程池。`Thread.start()` 只启动一次 `readOutput` 调用，而方法内部持续循环：

```java
while ((line = reader.readLine()) != null) {
    synchronized (outputMonitor) {
        outputLineList.add(line);
        outputMonitor.notifyAll();
    }
}
```

每读到一行，方法保存这一行，然后再次调用 `readLine`。没有新行时，线程阻塞等待；遇到 EOF 或读取异常时才结束。它不是每隔一段时间重新执行一次的方法，也不需要定时调度器。

本例只有这一项持续读取任务，没有多项任务需要排队或复用工作线程。专用线程直接表达了实际职责。

### 4.2 管道不及时读取会怎样

外部程序写标准输出或标准错误，父 JVM 从管道读取。管道缓冲区容量有限；写入的数据没人读取时，外部程序可能阻塞在输出上。JDK 的 [Process 文档](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Process.html)说明了不及时处理进程管道可能造成阻塞的问题。

本例在 `ProcessBuilder` 上设置 `redirectErrorStream(true)`，所以标准错误与标准输出合并，一条读取线程就能处理它们。若改变这一设置，让两个输出管道分离，就必须另外安排错误输出的读取，不能仍只读其中一个。

### 4.3 一行输出怎样变成可等待的信息

| 时刻     | 外部程序的动作             | 读取线程得到什么             | `outputLineList` 的逻辑内容             |
|--------|---------------------|----------------------|------------------------------------|
| 刚启动    | 还没写输出               | 暂时阻塞在 `readLine`     | 空列表                                |
| 输出日志   | 写出 `starting` 并结束该行 | 字符串 `starting`       | `["starting"]`                     |
| 完成约定步骤 | 写出 `READY` 并结束该行    | 字符串 `READY`          | `["starting", "READY"]`            |
| 关闭输出   | 管道结束                | `readLine` 返回 `null` | 保留此前各行，另将 `outputFinished` 设为 true |

这是解释管道读取的示例，不是某个测试要求必须出现的固定日志。实际 Broker 案例使用 `BROKER_STATE_SAVED` 作为标记。

匹配使用整行相等，不是子串搜索。`READY` 不会匹配 `not READY`。`readLine` 不把行结束符放进字符串；程序输出标记时应结束该行并确保数据已写出。仅写出未结束的一部分文本且保持管道打开时，读取方可能仍在等这一行完成。

`readOutput` 不调用 `process.waitFor()`。进程退出、管道 EOF 与读取完成是不同事件，这也是方法没有命名成“读取直到进程退出”的原因。

## 5. awaitOutput 怎样与读取线程配合

### 5.1 检查历史输出，再等待新输出

调用方执行：

```java
processInstance.awaitOutput("READY", timeout);
```

完整行模式先检查 `outputLineList` 中是否已经存在与 `READY` 相等的行；前缀模式则检查首条以给定前缀开头的行。标记早于本次调用被读到，也能立即成功，不会只等待下一次通知。

若尚未匹配，方法在 `outputMonitor` 上有界等待。读取线程追加输出后调用 `notifyAll()`，等待方获得同一把锁后重新检查条件。

```mermaid
sequenceDiagram
    participant Caller as 调用线程
    participant Reader as 输出读取线程
    participant Monitor as outputMonitor
    participant Program as 外部程序
    Caller->>Monitor: 加锁，检查 outputLineList
    Note over Caller,Monitor: 未找到 READY，timedWait 释放锁并等待
    Program-->>Reader: 写出 READY 并结束该行
    Reader->>Monitor: 加锁，追加 READY，notifyAll
    Note over Reader,Monitor: 退出同步块后释放锁
    Monitor-->>Caller: 等待方重新获得锁
    Caller->>Monitor: 再次检查，找到 READY
    Note over Caller: awaitOutput 返回
```

检查与等待必须使用同一把锁，才能避免“刚检查完没有标记，读取线程已经通知，调用方却又开始等待”的遗漏。读取线程的阻塞 I/O 在同步块外执行，不会为了等待下一行一直占着 `outputMonitor`。

### 5.2 为什么是 while，而不是一次 if

一次唤醒不等于目标行已经出现：新行可能是其他日志，也可能有多个等待方在等不同标记。`notifyAll` 不会替调用方判断条件，因此每次醒来都要重新检查。

源码按以下顺序处理：

1. 找到目标行：成功返回。
2. 没找到，但读取已结束：抛出 `IOException`，附上已读取输出；若读取发生异常，也保留该原因。
3. 没找到，输出尚未结束，但等待时限已到：抛出 `TimeoutException`。
4. 其他情况：继续有界等待。

时限由 `System.nanoTime()` 计算剩余时间，不随系统日期调整而重新开始。每次醒来都扣除已等待的时间，不是重新获得一整段等待时长。

参数中的目标行不能为空白或包含换行符，等待时长必须大于零。等待过程中抛出的 `InterruptedException` 原样交给调用方；这次等待本身不会替调用方自动终止外部程序。

### 5.3 前缀标记与单行控制输入

外部服务若由操作系统分配端口，可以约定输出 `READY ` 加实际端口。`awaitOutputPrefix("READY ", timeout)` 返回第一条匹配的完整历史行，调用方再解析端口；它与完整行匹配共用 `awaitMatchingOutput`，没有另一条读取线程，也不会消费或删除这条历史行。重复等待同一前缀仍会返回第一条匹配行，不是队列式取下一行。

`sendInput("ACK")` 和 `sendInput("STOP")` 向进程标准输入写入一行 UTF-8 内容并 flush，方法自行补换行。一次输入不能包含换行符，避免一次调用混入多条控制命令。它与 close 共用对象锁，已退出或已关闭的进程会报告 IOException。 输入写入本身没有额外超时，适合短控制行；如果程序不读取输入而调用方持续写入大量数据，写入也可能阻塞，不能把这个方法当成大数据传输接口。

这两项是通用的进程输出匹配和单行控制输入，具体约定由调用方决定。[TestProcessInstance](../example/src/test/java/com/xhj/mq/support/TestProcessInstance.java) 用可控 Process 验证历史行匹配、UTF-8 写入和清理行为。普通 MQ 通信实验直接使用线程屏障协调角色，消息与 Ack 经 gRPC/TCP，由 CountDownLatch 等同步工具协调，不使用子进程标准输入输出分发角色。

## 6. 几个“等待结束”分别等待什么

| 方法                                  | 调用方在等什么                 | 是否主动结束进程 | 已退出时怎样处理               |
|-------------------------------------|-------------------------|----------|------------------------|
| `awaitOutput` / `awaitOutputPrefix` | 输出记录中出现匹配的完整行，采用精确或前缀规则 | 否        | 仍检查已读输出；读取结束而没有标记时报告错误 |
| `awaitExit`                         | JDK 确认进程退出              | 否        | 返回原退出码                 |
| `terminateForcibly`                 | 必要时请求强制终止，再确认退出         | 存活时请求终止  | 不重复报错，不改写原退出码          |
| `close`                             | 进程退出、管道关闭、读取线程结束        | 存活时请求终止  | 继续清理本对象持有的其他资源         |

`awaitExit` 返回不保证某条输出标记已经被读取。调用方若依赖标记，应在关闭管道前明确调用 `awaitOutput`；不能先关闭资源，再假定所有输出都已收齐。

`terminateForcibly` 采用幂等行为：对已退出的进程重复调用仍可正常完成。它只保证操作结束后的退出状态，不证明进程退出一定由某一次调用造成。

`isAlive()` 是瞬时查询，不是状态锁。要验证“程序尚未完成正常退出时被强制终止”，还需要实验输入使程序保持运行；不能只看到某次 `isAlive()` 为 true 就推导所有后续时刻。

## 7. 怎样关闭，失败后又怎样重试

### 7.1 清理顺序与所有权

`close` 调用 `releaseResources`，启动回滚也复用这段清理逻辑：

1. 进程仍存活时请求强制终止，并等待进程实际退出。
2. 逐个关闭 `getOutputStream()`、`getInputStream()`、`getErrorStream()` 返回的管道；某个关闭抛出 `IOException` 时仍继续处理其他管道。
3. 对已经创建的读取线程执行有界 `join`，检查它是否确实结束。
4. 汇总管道关闭和等待错误；有错误则抛出 `IOException`，各具体原因放入附加异常中。

这里容易被方法名称误导：`process.getOutputStream()` 是**父程序向外部进程写入**的入口；`process.getInputStream()` 才是**父程序读取外部进程标准输出**的入口。Input/Output 是相对于持有 `Process` 的 Java 程序而言的。

关闭前先处理进程，再关闭管道，使本组件拥有的读取工作能够结束。只调用 `interrupt()` 不能代替关闭阻塞读取的管道；把读取线程设成守护线程，也不能证明它已经退出。

### 7.2 closed 必须在成功清理之后设置

```java
public synchronized void close() throws IOException {
    if (closed) {
        return;
    }
    releaseResources(process, outputReaderThread);
    closed = true;
}
```

若清理抛出异常，执行不到最后一行，`closed` 仍为 false。调用方解除故障后可以再次关闭；已经成功清理时，重复调用不再接触资源。

`close` 的同步只避免多个调用线程同时执行同一个对象的清理，不会暂停外部程序。输出读取另用 `outputMonitor` 协调，不能把这两种同步作用混在一起。

清理中的等待若被中断，代码继续尝试其余清理，并在最后恢复调用线程的中断标记。中断原因也保留在报告的错误中，不能清掉标记后假装完整关闭成功。

### 7.3 当前实现的范围

- 清理等待中的进程等待与线程等待，各有五秒上限；五秒来自 `CLOSE_TIMEOUT`，不是整个 `close` 只允许执行五秒，也不是管道关闭等所有操作都有统一的硬时限。
- 已读取输出全部保存在内存中，适合输出量有限的受控程序，不是无限日志收集器。
- 输出按 UTF-8 解释；运行 Java 案例时，调用方在命令中为子 JVM 配置对应编码，工具不替任意外部程序改变编码。
- 对象只管理直接接管的进程，支持单行控制输入，不提供进程树终止、守护重启、业务交互协议或远程进程管理。
- 公共入口仍是命令列表和少量生命周期操作，没有通用任务调度框架，也没有把 JUnit 或 Broker 配置放进来。

## 8. Java 程序入口与测试辅助职责

### 8.1 配置、命令、进程与场景各自负责什么

所有测试便利逻辑都位于 `src/test/java`，不进入生产源码：

| 位置                                                                                    | 负责什么                                | 不负责什么                          |
|---------------------------------------------------------------------------------------|-------------------------------------|--------------------------------|
| [JavaProcessUtils](../example/src/test/java/com/xhj/mq/support/JavaProcessUtils.java) | 定位 Java、汇集当前类路径，组装普通 main 命令与明确参数   | 不创建进程，不读写管道                    |
| [BrokerGrpcUtils](../example/src/test/java/com/xhj/mq/support/BrokerGrpcUtils.java)   | 按地址和 RPC 超时创建独立客户端管理器，创建失败时回收已创建客户端 | 不启动服务端，不缓存客户端，不接管成功返回后的生命周期    |
| [FileLockUtils](../example/src/test/java/com/xhj/mq/support/FileLockUtils.java)       | 在期限内探测指定文件的独占锁是否可用                  | 不创建锁文件，不知道 Broker 文件名，不保留探测锁   |
| ProcessInstance                                                                       | 创建进程、持续读取输出、等待、控制输入和清理              | 不导入 JUnit，不构造 Broker 配置        |
| TestBrokerStorage 的 JUnit 方法                                                          | 安排完整恢复实验，检查目录锁与结果，管理临时目录            | 不在测试方法内实现管道读取和进程回收             |
| TestBrokerStorage.main 与普通静态保存方法                                                      | 子 JVM 校验目录参数、保存并确认消息，然后保持等待         | 不运行 JUnit 测试发现，不创建后续进程，不安排恢复断言 |

每个用例在准备阶段依次构造配置对象，Builder 只组合已经得到的输入。例如，[存储实验](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java) 先准备主题、订阅与存储，再启动 Broker：

```java
TopicConfig topicConfig =
        TopicConfig.builder()
                .topicName(TOPIC)
                .messageType(MessageType.NORMAL)
                .queueCount(1)
                .build();
SubscriptionGroupConfig consumerGroupConfig =
        SubscriptionGroupConfig.builder()
                .groupName(SEARCH_CONSUMER_GROUP)
                .topic(topicConfig.getTopicName())
                .build();
MessageStore messageStore = new DefaultMessageStore(directory);
BrokerConfig brokerConfig =
        BrokerConfig.builder()
                .brokerName(BROKER_NAME)
                .messageStore(messageStore)
                .topic(topicConfig)
                .consumerGroup(consumerGroupConfig)
                .build();
```

单 Topic、多 Topic、空订阅和复杂订阅都通过当前方法中的对象表达。相同的不可变 Topic 或订阅可以复用同一个局部变量；不同的运行中 Broker 各自创建存储实例。需要首次失败即可进入死信时，显式设置 `maxAttempts(1)`；容量、期限同样直接列在本次配置中，不通过路径类型选择隐藏的规则。

未指定的属性沿用 BrokerConfig 自己的默认值；重复订阅、非法主题或非法次数仍交给 Broker 的真实校验。配置默认值、输入复制与校验边界见 [TestBrokerConfig](../example/src/test/java/com/xhj/mq/broker/TestBrokerConfig.java)。发送、领取、确认和重启在各用例中按准备、执行、断言、清理展开，配置输入就在使用它的方法中。

Java 17 的构造器委托有一个语言限制：`this(...)` 必须是首条语句。[PushConsumerImpl](../client/src/main/java/com/xhj/mq/client/java/impl/consumer/PushConsumerImpl.java) 的便捷构造器因此保留一个完整 ConsumerConfig 构造表达式，用来共用另一构造器的校验和初始化。这个位置不能先声明局部配置；调用方若需要逐项观察参数，可以显式构造 ConsumerConfig 后调用对应构造器。

### 8.2 新 JVM 怎样找到要执行的方法

以本项目使用的 Java 17 常规类启动方式为例，命令的结构是：

```text
java -ea -Dfile.encoding=UTF-8 -cp <运行时类路径> com.xhj.mq.broker.TestBrokerStorage <存储目录>
```

`java` 是交给操作系统执行的程序；类名告诉 Java 启动器去哪个类查找 `public static void main(String[] arguments)`；类名之后的参数进入 main 的字符串数组。类名不是任意方法名，Java 启动器也不会扫描这个类中的普通静态方法并猜测要调用哪一个。

父测试调用链与子进程入口如下：

```mermaid
flowchart TD
    subgraph Parent["父 JVM：JUnit 执行恢复测试"]
        Case["testForcedProcessTerminationPreservesMessagesAndAcknowledgements"]
        Command["JavaProcessUtils.createCommand：组装 java、类路径、入口类和目录参数"]
        Start["ProcessInstance.start：ProcessBuilder 创建操作系统进程"]
        Case --> Command --> Start
    end
    subgraph Child["子 JVM：直接执行 Java 程序"]
        Entry["TestBrokerStorage.main：校验一个目录参数"]
        Save["persistMessagesAndAwaitTermination：保存、确认、检查状态"]
        Wait["输出保存标记，然后等待父进程强制终止"]
        Entry --> Save --> Wait
    end
    Start -->|"执行 java 命令"| Entry
```

父测试的实际代码是：

```java
List<String> command =
        JavaProcessUtils.createCommand(
                TestBrokerStorage.class, List.of(directory.toString()));
try (ProcessInstance brokerProcess = ProcessInstance.start(command)) {
    brokerProcess.awaitOutput(SAVED_SIGNAL, PROCESS_WAIT);
    // 检查目录锁与存活状态，再安排强制终止及恢复验证。
}
```

**ProcessInstance 本身不限定 Java，更不要求 Test 注解。** 它只执行命令列表；本例由 JavaProcessUtils 组装 Java 命令，再由 Java 启动器调用 main。main 是新 JVM 内的入口，不是用来创建新进程的方法；在父 JVM 直接调用 main，只会在父 JVM 执行，不会产生进程隔离。

父子进程虽然使用同一个 TestBrokerStorage 类，但静态变量与对象分别属于各自 JVM。子进程只通过 main 调用静态保存方法，不创建测试对象；`TemporaryFolder` 是实例字段，其 Rule 不会在这个启动路径中执行。

### 8.3 Java main 与 JUnit 入口有什么区别

如果不在自己的类中提供 main，也可以借用依赖的程序入口：

```text
ProcessInstance.start
  → 新进程执行 java -cp <类路径> org.junit.runner.JUnitCore <测试类名>
  → JUnitCore.main
  → JUnit 发现并执行符合规则的 @Test 方法
  → 测试方法调用实际操作
```

这里不是“没有 main 也能运行”，而是 **main 由 JUnit 提供**。Test 注解只指导 JUnit 发现测试，不是操作系统创建进程或 JVM 执行普通方法的条件；没有 Test 注解的方法，只要被入口或其他方法调用，同样能在子进程中执行。

使用这条路径时，保存操作通过 JUnit 的测试入口执行，或者由被执行的测试方法调用。这样会引入测试发现、运行器结果与辅助测试的组织问题。存储实验的子进程只负责保存消息并等待，不需要发现一组测试，因此本例直接保留 `TestBrokerStorage.main`，由它调用普通静态保存方法；无需额外执行类，也无需为普通扫描添加 Assume 跳过逻辑。

JUnit 在父 JVM 仍然负责运行真正的恢复测试；子进程中的 `assertEquals` 是检查前置状态的普通静态方法调用，并不因此启动 JUnit 运行器。参数无效、存储初始化失败或前置检查失败会直接使子进程异常退出，父测试从输出与退出码取得诊断，不会继续冒充保存成功。

JavaProcessUtils 只提供通用 Java main 命令组装，接收明确的入口类和参数，不负责选择 JUnit 方法或分发 MQ 角色。常规测试由 IDEA 或 Gradle 正常运行；MQ 多角色实验使用主测试线程编排独立线程。JUnit 的原生命令行仍能按类执行，类找不到会报告加载失败；`Request.method` 与 `JUnitCore.run(request)` 也能在当前 JVM 选择测试方法，但这些 API 本身不是创建进程的机制。

### 8.4 把入口放回恢复实验

普通版本查询只需程序自己退出；恢复实验要求写入 JVM 在保存标记之后仍保持运行。完整阅读入口是 [TestBrokerStorage.testForcedProcessTerminationPreservesMessagesAndAcknowledgements](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java)，输入、文件变化和恢复断言见[存储章节](05-disk-storage.md#72-再看未正常关闭就结束进程)。

子进程的静态方法保存两条消息、确认第一条并检查状态，再输出独占一行的 `BROKER_STATE_SAVED`。保存方法使用 `println` 输出完整标记行，父进程按整行匹配。标记之后保持 Broker 可达并等待，不执行正常关闭。

父测试等标记、检查目录锁和存活、强制终止后确认退出与锁释放，再新建 Broker 和文件存储对象从正式文件验证正文与消费进度。目录由父测试的 TemporaryFolder Rule 管理，子进程只接收路径，不额外创建临时目录。进程工具提供等待与清理，终止前提和持久化含义由这个实验的步骤及断言证明。

### 8.5 测试怎样复用工具，又保持步骤可见

[发送到确认的完整测试](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestMessageConsumption.java) 直接声明网络资源。准备好 Broker 后，创建顺序是服务端、客户端，再创建并启动消费者；消费者结束后，try-with-resources 按逆序关闭客户端和服务端。没有自编的网络 Rule、全局连接表或隐式的按 Broker 缓存。

```java
try (GrpcServer grpcServer = new GrpcServer(broker, 0).start();
        ClientManager clientManager =
                BrokerGrpcUtils.createClientManager(
                        Duration.ofSeconds(5),
                        new InetSocketAddress("127.0.0.1", grpcServer.getPort()))) {
    // 生产者和消费者使用这里明确创建的同一个 client。
    // 发送、领取、确认与断言仍在测试中按步骤展开。
}
```

`BrokerGrpcUtils` 每次调用都创建新对象。需要共享时复用同一个局部变量，需要独立客户端时分别创建；工具不会替调用方决定。显式时钟重载只注入 SDK 的本地单调时钟，不改变 Broker 的时钟。RPC 超时由用例传入，和等待测试信号的上限是两个参数。创建对象不代表远端已经可用，真正的通信结果由后续 RPC 验证。

创建第几个客户端失败，或最终 ClientManager 拒绝重复地址时，工具逆序关闭此前创建成功的客户端；关闭失败作为 suppressed 异常附到最初异常上，并继续清理其余对象。全部创建成功后，资源所有权交给调用方，工具不再保留引用。

并发测试在等待处直接使用 JDK API，让事件、期限与预期结果同时可见：

```java
assertTrue("等待消费者进入处理方法超时", entered.await(WAIT.toNanos(), TimeUnit.NANOSECONDS));
```

正向等待超时使断言失败，中断继续传播；预期信号暂时不应到达的场景则直接使用 `assertFalse(latch.await(...))`。没有额外的等待包装方法，读者可以直接看到正在等哪个信号。

存储恢复测试在子进程退出后，通过 `FileLockUtils.awaitLockAvailable(lockFile, timeout, pollInterval)` 等待真实文件锁可用。它把其他进程占用和本 JVM 的重叠锁都视为本次不可用，但不吞掉文件缺失、权限等 I/O 错误；探测成功立即释放锁，只证明本次观察时刻可用。具体锁文件名和恢复断言仍由存储测试提供。

对应验证分别位于 [TestBrokerGrpcUtils](../example/src/test/java/com/xhj/mq/support/TestBrokerGrpcUtils.java)和 [TestFileLockUtils](../example/src/test/java/com/xhj/mq/support/TestFileLockUtils.java)。决定实验结果的 Topic、订阅和 Broker 配置在用例现场构造。若一组用例使用相同的网络环境，可以像 [TestPushConsumerLifecycle](../example/src/test/java/com/xhj/mq/client/java/impl/consumer/TestPushConsumerLifecycle.java) 一样，用 JUnit 的 `@Before` 为每个用例初始化，再由 `@After` 关闭。阻塞监听器、发送和恢复步骤仍由各用例编排。

## 9. 沿四组测试验证这些约定

[TestProcessInstance](../example/src/test/java/com/xhj/mq/support/TestProcessInstance.java) 的每个方法都独立运行，不依赖 JUnit 的执行顺序。

| 测试方法                                      | 输入与关键操作                                | 证明什么                                 |
|-------------------------------------------|----------------------------------------|--------------------------------------|
| `testProcessLifecycleAfterNormalExit`     | 运行 `java -version`，等待退出，查询缺失标记，重复终止和关闭 | 退出码由调用方判断；输出失败及时报告；已退出进程的终止和成功关闭都可重复 |
| `testInvalidCommandsAreRejected`          | 不存在的程序、空列表、空白程序名分别运行                   | 操作系统启动失败与组件参数拒绝都明确报告，不返回没有对应进程的对象    |
| `testInvalidWaitArgumentsAreRejected`     | 空白或多行标记、空白前缀、跨行控制输入和零等待时长              | 错误参数提前被拒绝；不能把零时长当成无限等待               |
| `testInitializationRollbackAndCloseRetry` | 用可控 Process 注入初始化失败、管道关闭失败             | 已创建资源会尝试回收；EOF 不等于进程退出；清理失败后还能重试     |

### 9.1 初始化失败为什么不靠耗尽真实系统资源来触发

`ControlledProcess` 继承 JDK 的 `Process`，是测试中的进程替身，不创建操作系统进程，不包含嵌套的 JUnit 测试方法。测试让它的 `pid()` 明确抛出指定异常，使构造中断，然后检查进程已收到终止请求、输入管道已经尝试关闭，并且原异常仍是抛出的那个对象。

替身中的进程编号只用于读取线程名称，不对应真实操作系统进程，也不用于向操作系统发送信号。这样可以稳定检查启动回滚，不需要等待真实线程创建失败或耗尽系统资源。

### 9.2 从计数看懂关闭失败与重试

另一子场景先输出一行，然后 EOF，但替身仍报告存活；测试也验证前缀匹配返回原完整行，以及单行输入写成 UTF-8 并补换行。随后测试只让父程序写入管道的 `close()` 失败，其他动作保持正常：

| 操作时刻              | 模拟进程存活 | 输入管道 close 尝试次数 | 收到终止请求次数 | 能否再次执行清理      |
|-------------------|--------|-----------------|----------|---------------|
| 接管完成、输出已读完        | 是      | 0               | 0        | 可以，尚未关闭       |
| 第一次 close 在管道处失败  | 否      | 1               | 1        | 可以，失败没有标记关闭完成 |
| 解除故障，第二次 close 成功 | 否      | 2               | 1        | 无需再次清理        |
| 第三次 close         | 否      | 2               | 1        | 直接返回，计数不再增加   |

计数来自同一个替身的实际调用：第一轮就终止了进程，所以第二轮不再请求终止；管道第一轮失败，需要第二次尝试。若代码在清理开始前就设置 `closed = true`，第二轮的管道尝试次数会停在 1，这个测试便能发现问题。

替身只用于稳定复现这些资源故障，不能证明磁盘持久化或真实 JVM 之间的隔离；那两项仍由存储章节中的真实进程实验验证。

## 10. 与成熟进程执行库对照

Apache Commons Exec 将外部程序执行、管道搬运和超时监控分开：

- `DefaultExecutor` 组织程序启动与执行结束后的清理。
- `PumpStreamHandler` 创建、启动并等待管道搬运线程。
- `StreamPumper.run` 在一次方法调用中循环读取数据，直到输出结束或出现异常。

这说明“一个持续读取任务使用一个线程”是直接的职责安排，不要求建立线程池。当前组件采用同样的分工思路，但只实现合并输出、按行标记、等待与清理；没有复制整个执行框架，也没有引入 Commons Exec 依赖。

库的策略不能不加区分地照搬。例如，StreamPumper 对读取异常的处理用于其执行和停止流程；本组件需要把读取失败告诉等待标记的调用方，因此保存 `outputIOException` 并由 `awaitOutput` 报告。

## 11. 把整个过程串起来

命令列表描述要运行的程序；`ProcessBuilder` 创建进程，`ProcessInstance` 接管句柄。一个读取线程把管道中的输出变成 `outputLineList` 中的字符串，并通知正在等待具体标记的调用方。调用方根据实验需要继续操作，再明确等待退出或请求终止。最后 `close` 回收管道和线程，只有全部成功才记录清理完成。

因此，进程状态不是输出状态，收到标记不是通用的业务成功证明，进程退出也不是资源已经全部清理。把每一种等待和每一份资源放回实际负责它的对象，才能读懂这个类为什么需要这些方法，又为什么进程工具不需要线程池、JUnit 依赖或一套新的状态机。Java 场景的 main 属于被启动的程序，与通用进程工具的职责分开。

## 源码与参考资料

- [ProcessInstance](../example/src/test/java/com/xhj/mq/support/ProcessInstance.java)：本项目的启动、等待、读取与回收实现。
- [TestProcessInstance](../example/src/test/java/com/xhj/mq/support/TestProcessInstance.java)：普通程序与可控故障验证。
- [TestBrokerStorage](../example/src/test/java/com/xhj/mq/broker/TestBrokerStorage.java)：父测试、子 JVM 的 main 入口与静态保存操作。
- [JavaProcessUtils](../example/src/test/java/com/xhj/mq/support/JavaProcessUtils.java)：只在测试目录组装 Java 命令，配置对象由用例现场构造。
- [JUnit 4 JUnitCore](https://junit.org/junit4/javadoc/4.13.2/org/junit/runner/JUnitCore.html) 与 [Request](https://junit.org/junit4/javadoc/4.13.2/org/junit/runner/Request.html)：命令行入口和程序调用的区别。
- [JDK 17 Process](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Process.html) 与 [Thread](https://docs.oracle.com/en/java/javase/17/docs/api/java.base/java/lang/Thread.html)：进程句柄、管道、等待与线程启动的 API 约定。
- Apache Commons Exec 发布标签 `rel/commons-exec-1.6.0`：[DefaultExecutor](https://github.com/apache/commons-exec/blob/rel/commons-exec-1.6.0/src/main/java/org/apache/commons/exec/DefaultExecutor.java)、[PumpStreamHandler](https://github.com/apache/commons-exec/blob/rel/commons-exec-1.6.0/src/main/java/org/apache/commons/exec/PumpStreamHandler.java)、[StreamPumper](https://github.com/apache/commons-exec/blob/rel/commons-exec-1.6.0/src/main/java/org/apache/commons/exec/StreamPumper.java)。
