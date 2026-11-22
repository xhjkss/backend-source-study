package com.xhj.datasync.model.entity;

import lombok.Builder;
import lombok.Value;

/**
 * ProductVariantEntity
 *
 * @author XJks
 * @description SKU 源行；目标搜索文档还取决于上架状态、商家状态及关联数据是否齐全。
 */
@Value
@Builder(toBuilder = true)
public class ProductVariantEntity {
    /**
     * SKU 主键，作为搜索文档业务标识。
     */
    long id;

    /**
     * 所属商品款式。
     */
    long productId;

    /**
     * 所属商家。
     */
    long merchantId;

    /**
     * 商家侧编码，不替代平台 SKU 主键。
     */
    String merchantSku;

    /**
     * 规格颜色。
     */
    String color;

    /**
     * 售价，单位为分，避免浮点金额。
     */
    long priceCent;

    /**
     * 是否上架。
     */
    boolean onSale;
}
