package com.xhj.datasync.model.document;

import lombok.Builder;
import lombok.Value;

/**
 * ProductDocument
 *
 * @author XJks
 * @description 一个已启用商家下的上架 SKU 对应一份搜索文档，由目标侧已接收的五表行数据组装。
 */
@Value
@Builder(toBuilder = true)
public class ProductDocument {
    /**
     * 平台 SKU 主键，作为索引更新标识。
     */
    long skuId;

    /**
     * 所属款式。
     */
    long productId;

    /**
     * 所属商家。
     */
    long merchantId;

    /**
     * 商家展示名。
     */
    String merchantName;

    /**
     * 商家编码。
     */
    String merchantSku;

    /**
     * 品牌、型号、名称组合的搜索标题。
     */
    String title;

    /**
     * 品牌。
     */
    String brand;

    /**
     * 型号。
     */
    String model;

    /**
     * SKU 颜色。
     */
    String color;

    /**
     * 售价，单位为分。
     */
    long priceCent;

    /**
     * 任一可配送仓库的 onHand-reserved 是否大于零。
     */
    boolean inStock;
}
