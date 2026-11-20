package com.xhj.mq.client.apis;

/**
 * ClientException
 *
 * @author XJks
 * @description 对应官方 SDK 的客户端异常基类；保留原始原因，不充当 Broker 内核异常。
 * <p>采用与官方相同的受检契约，由公开 SDK 方法声明传播；不把服务器异常对象跨网络传给客户端。
 */
public class ClientException extends Exception {
    /**
     * 本学习协议的业务 Code 值；-1 表示没有响应体状态的本地/传输失败。不是 io.grpc.Status.Code。
     */
    private final int responseCode;

    public int getResponseCode() {
        return responseCode;
    }

    public ClientException(int responseCode, String message, Throwable throwable) {
        super(message, throwable);
        this.responseCode = responseCode;
    }

    public ClientException(Throwable throwable) {
        this(-1, throwable == null ? null : throwable.toString(), throwable);
    }

    public ClientException(String message, Throwable throwable) {
        this(-1, message, throwable);
    }
}
