package com.xhj.datasync.model.entity;

import lombok.Value;

/**
 * InventoryEntity
 *
 * @author XJks
 * @description 某个 SKU 在一个仓库中的库存行，联合主键为 skuId 与 warehouseId。
 */
@Value
public class InventoryEntity {
    /**
     * 所属 SKU。
     */
    long skuId;

    /**
     * 所属仓库。
     */
    long warehouseId;

    /**
     * 实物库存。
     */
    int onHand;

    /**
     * 已预留数量。
     */
    int reserved;
}
