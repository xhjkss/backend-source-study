package com.xhj.canal.parse;

import com.xhj.canal.common.CanalLifeCycle;

/**
 * CanalEventParser
 *
 * @param <E> 源记录类型
 * @author XJks
 * @description 对照 {@link com.alibaba.otter.canal.parse.CanalEventParser} 的采集生命周期契约。
 */
public interface CanalEventParser<E> extends CanalLifeCycle {
}
