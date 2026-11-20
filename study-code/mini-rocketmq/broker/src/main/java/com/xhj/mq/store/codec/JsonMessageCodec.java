package com.xhj.mq.store.codec;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;

import java.nio.charset.StandardCharsets;

/**
 * JsonMessageCodec
 * <p>
 * TODO:
 *  本类只负责日志记录与队列索引的 UTF-8 JSONL 编解码，不创建目录、不刷盘、不决定提交成功。
 *  encode 在紧凑 JSON 末尾加一个换行；CommitLog 用换行识别完整记录，size 包含该换行并按字节计算。
 *  正文 byte[] 在 JSON 中是数值数组，不是 gRPC 的 Protobuf 字节编码。变长 JSON 需要位置索引，不能按固定记录大小乘逻辑编号。
 *  CommitLogRecord 编码必须含正文；检查点排除正文用的是 {@link com.xhj.mq.store.StoreCheckpoint} 自己的序列化规则，不能把该规则移到这里。
 *  decode 只负责格式解析；队列身份、逻辑位置、编号、提交边界仍由调用方核对，合法 JSON 不等于合法存储状态。
 * <p>
 * TODO:
 *  JSON 编解码回答“这些字段如何写成字节”，位置索引回答“本队列的这条消息应读哪个字节区间”，不是重复的一层编码。
 *  统一案例 M1：body=hello 的 5 个 UTF-8 字节变成 [104,101,108,108,111]；加上队列、ID、字段名等，整行 JSONL 连换行是 215 字节。
 *  M6：body=done 为 4 字节，整行却是 211；不能把 body.length 或 Java 字符数当成索引 size。
 *  未填写的可选消息组/首次时间在这些 JSON 中省略；为了计算真实 pos/size，案例没有把 UUID 简写为 M1，也没有省去磁盘记录字段。
 *
 * @author XJks
 * @description 只替换磁盘记录编码；UTF-8 紧凑 JSON 加换行界定一条日志，不决定路由或提交边界。
 */
public final class JsonMessageCodec {
    /**
     * 拒绝不规范 JSON；直接使用字段类型读取，避免解析树把非整数截断。
     */
    private static final Gson GSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();

    private JsonMessageCodec() {
    }

    /**
     * 文件位置和 size 必须按编码后的字节计算，不能按字符串长度计算。
     */
    public static byte[] encode(Object record) {
        return (GSON.toJson(record) + "\n").getBytes(StandardCharsets.UTF_8);
    }

    /**
     * 只解析一条完整记录；类型字段校验由所属存储组件执行。
     */
    public static <T> T decode(byte[] bytes, Class<T> type) {
        try {
            return GSON.fromJson(new String(bytes, StandardCharsets.UTF_8), type);
        } catch (JsonParseException | NumberFormatException exception) {
            throw new IllegalStateException("磁盘 JSON 记录非法", exception);
        }
    }
}
