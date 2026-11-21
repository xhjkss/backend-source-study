package com.xhj.canal.parse.inbound.h2;

/**
 * H2LogEvent：H2 变更表中的一条 JSON 记录，不是 MySQL binlog 事件或 Canal Store 的 Event。
 * TODO:源业务 SQL → H2RowChangeTrigger.fire 同事务写表 → 业务 commit
 *   → H2Connection.dump 读取 id/body → 新建本对象 → H2LogParser.parse 转为 Entry。
 *   本对象不携带已消费标志；领取与确认状态分别由 Store 和 Meta 管理。
 * <p>这是本例新增载体，没有Canal同名类。id在 {@link H2LogParser#parse(H2LogEvent)} 中借用为
 * {@link com.alibaba.otter.canal.protocol.CanalEntry.Header#getLogfileOffset()}，不是字节偏移；
 * 解析后的存储事件则是 {@link com.xhj.canal.store.model.Event}，两种角色不同。
 *
 * @param id   H2 日志主键，允许生成顺序与提交顺序不同
 * @param body 同事务保存的行变化 JSON
 */
public record H2LogEvent(long id, String body) {
}
