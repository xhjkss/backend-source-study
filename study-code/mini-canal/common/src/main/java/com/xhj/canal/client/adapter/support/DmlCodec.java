package com.xhj.canal.client.adapter.support;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;

/**
 * DmlCodec
 *
 * @author XJks
 * @description 模拟源日志和 MQ 扁平正文的 JSON 编解码；内核 Entry/RowChange 使用真实协议值对象，不在本类处理 gRPC。
 * <p>
 * TODO:Gson负责“Dml对象 ↔ JSON字符串”，H2负责保存日志表行，两者不是替代关系。
 *   <ol>
 *     <li>数据库侧：H2RowChangeTrigger.fire → encode → PreparedStatement.setString，JSON写入body CLOB；
 *         H2Connection.dump读取body → H2LogParser.parse → decode，还原行变化用于构造Entry。</li>
 *     <li>消息侧：CanalRocketMQProducer.send → encode → UTF-8字节正文；
 *         AdapterProcessor.consume → UTF-8字符串 → decode，再调用业务适配器。</li>
 *   </ol>
 *   H2不会自动把Dml/Map/主键列表保存成上述协议。JSON是本例选择的可读载荷格式，并非H2的强制要求；
 *   Store内核中的Entry/RowChange仍用协议类型，不通过Gson做第二套内核序列化。
 *   该 JSON 是本例变更表与 MQ 正文的自定义格式，不是 MySQL binlog 的二进制格式。
 *
 * <p>本例新增JSON编解码工具，没有Canal同名骨架类；编码实际调用 {@link com.google.gson.Gson#toJson(Object)}，
 * 解码后由 {@link Dml} 构造器验证数据。不把协议RowChange的解析方法当成JSON codec的上游实现。
 */
public final class DmlCodec {
    /**
     * 以整数读取整数主键，避免一次 JSON 往返把 10 变为 10.0；SQL NULL 仍写入 JSON。
     */
    private static final Gson GSON =
            new GsonBuilder()
                    .serializeNulls()
                    .setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE)
                    .create();

    /**
     * 仅静态编解码，不创建无状态实例。
     */
    private DmlCodec() {
    }

    /**
     * 将不可变 Dml 编码为 JSON 文本，日志与网络正文使用同一格式。
     */
    public static String encode(Dml dml) {
        return GSON.toJson(dml);
    }

    /**
     * 重新经构造器检查输入并冻结集合，不能让反序列化产生的可变集合流入处理链。
     */
    public static Dml decode(String json) {
        Dml dml = GSON.fromJson(json, Dml.class);
        if (dml == null || dml.getData() == null || dml.getData().size() != 1) {
            throw new IllegalArgumentException("本例每个 Dml 必须恰好有一行 data");
        }
        return new Dml(
                dml.getDatabase(),
                dml.getTable(),
                dml.getType(),
                dml.getPkNames(),
                dml.getData().get(0),
                dml.getOld() == null || dml.getOld().isEmpty() ? null : dml.getOld().get(0));
    }
}
