package com.xhj.canal.parse.inbound;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.xhj.canal.common.CanalLifeCycle;

/**
 * BinlogParser
 *
 * @param <E> 源记录类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.parse.inbound.BinlogParser}：解释源记录为Entry，省略未使用的seek/reset扩展。
 * TODO:保留 BinlogParser 是为了对照上游骨架，不表示每种输入都采用 MySQL binlog 格式。
 *   上游用它解释 MySQL 日志事件；本例 H2LogParser 实现它，把同事务变更表中的 JSON 记录转换为 Entry。
 *   两者只对齐“源记录转 Canal 事件”的职责和输出协议；本接口不产生源日志，也不负责提交业务事务。
 */
public interface BinlogParser<E> extends CanalLifeCycle {
    /**
     * 转换一条行变化记录。
     *
     * <p>上游方法：{@link com.alibaba.otter.canal.parse.inbound.BinlogParser#parse(java.lang.Object, boolean)}。本例省略isSeek，当前输入不是MySQL字节；返回的Entry协议类型相同。
     */
    CanalEntry.Entry parse(E event);
}
