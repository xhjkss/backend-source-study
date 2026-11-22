package com.xhj.datasync.model.entity;

import lombok.Value;

/**
 * CatalogProductEntity
 *
 * @author XJks
 * @description 商品款式行，与可售 SKU 是一对多关系。
 */
@Value
public class CatalogProductEntity {
    /**
     * 款式主键。
     */
    long id;

    /**
     * 商品名称。
     */
    String name;

    /**
     * 品牌。
     */
    String brand;

    /**
     * 型号。
     */
    String model;

    /**
     * 仅业务侧保存的内部备注，不进入搜索文档。
     */
    String internalNote;
}
