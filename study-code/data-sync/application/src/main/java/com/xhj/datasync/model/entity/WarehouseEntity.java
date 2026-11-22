package com.xhj.datasync.model.entity;

import lombok.Value;

/**
 * WarehouseEntity
 *
 * @author XJks
 * @description 仓库行，只有可配送仓库的库存参与目标可售状态。
 */
@Value
public class WarehouseEntity {
    /**
     * 仓库主键。
     */
    long id;

    /**
     * 仓库名称。
     */
    String name;

    /**
     * 是否可配送。
     */
    boolean serviceable;
}
