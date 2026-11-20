package com.xhj.mq.support;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.CodeSource;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * JavaProcessUtils
 *
 * @author XJks
 * @description 测试侧的 Java 命令组装工具，统一查找当前 Java、收集类路径和传入启动参数。
 * <p>本类只返回命令，不创建进程、不读取输出；执行与清理交给 {@link ProcessInstance}。
 * 调用方明确指定普通 main 入口与参数，本类不选择进程角色，也不负责再次启动测试框架。
 */
public final class JavaProcessUtils {
    /**
     * 静态工具类不需要实例。
     */
    private JavaProcessUtils() {
    }

    /**
     * 使用当前测试的 Java 安装，兼顾 Windows 的 .exe 和其他系统的无后缀程序。
     *
     * @return 已存在的 Java 启动程序，不依赖 PATH 中的另一套 JDK
     */
    public static Path findJavaExecutable() {
        Path bin = Path.of(System.getProperty("java.home"), "bin");
        for (String name : List.of("java", "java.exe")) {
            Path executable = bin.resolve(name);
            if (Files.isRegularFile(executable)) {
                return executable;
            }
        }
        throw new IllegalStateException("当前 Java 运行时缺少启动程序：" + bin);
    }

    /**
     * 组装执行指定 Java 入口的命令，保留每个参数的独立边界，不通过命令解释器拼接字符串。
     *
     * @param entryClass   需要 JVM 调用其 main 的入口类，可以是已有依赖提供的类
     * @param argumentList 交给入口的参数，例如存储目录路径
     * @return 已启用断言、使用 UTF-8 的 Java 命令；尚未创建进程
     */
    public static List<String> createCommand(Class<?> entryClass, List<String> argumentList) {
        Objects.requireNonNull(entryClass, "entryClass");
        Objects.requireNonNull(argumentList, "arguments");

        // 1. 沿用当前运行环境，不为其他读者写死本机安装目录。
        List<String> commandList = new ArrayList<>();
        commandList.add(findJavaExecutable().toString());
        commandList.add("-ea");
        commandList.add("-Dfile.encoding=UTF-8");

        // 2. Gradle 与 IDEA 的类路径组织不同，既收集启动类路径，也收集当前类加载器的依赖。
        commandList.add("-cp");
        commandList.add(runtimeClasspath(entryClass));
        commandList.add(entryClass.getName());
        commandList.addAll(List.copyOf(argumentList));
        return List.copyOf(commandList);
    }

    /**
     * 汇集入口、工具所在目录与运行时依赖；包含空格的路径作为一个参数交给 ProcessBuilder。
     */
    private static String runtimeClasspath(Class<?> entryClass) {
        Set<String> pathSet = new LinkedHashSet<>();
        for (String entry : System.getProperty("java.class.path", "").split(File.pathSeparator)) {
            if (!entry.isBlank()) {
                pathSet.add(Path.of(entry).toAbsolutePath().toString());
            }
        }
        try {
            for (Class<?> type : List.of(entryClass, JavaProcessUtils.class)) {
                CodeSource source = type.getProtectionDomain().getCodeSource();
                if (source != null && source.getLocation().getProtocol().equals("file")) {
                    pathSet.add(Path.of(source.getLocation().toURI()).toString());
                }
            }
            ClassLoader loader = JavaProcessUtils.class.getClassLoader();
            while (loader != null) {
                if (loader instanceof URLClassLoader urls) {
                    for (URL url : urls.getURLs()) {
                        if (url.getProtocol().equals("file")) {
                            pathSet.add(Path.of(url.toURI()).toString());
                        }
                    }
                }
                loader = loader.getParent();
            }
        } catch (java.net.URISyntaxException uriSyntaxException) {
            throw new IllegalStateException("无法取得当前测试的类路径", uriSyntaxException);
        }
        return String.join(File.pathSeparator, pathSet);
    }
}
