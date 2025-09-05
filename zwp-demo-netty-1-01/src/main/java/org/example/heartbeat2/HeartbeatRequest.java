package org.example.heartbeat2;

import java.io.Serializable;

public class HeartbeatRequest implements Serializable {
    // 可扩展，添加心跳包相关的字段
    private String msg;

    public HeartbeatRequest() {
    }

    public HeartbeatRequest(String msg) {
        this.msg = msg;
    }

    @Override
    public String toString() {
        return "HeartbeatRequest{" +
                "msg='" + msg + '\'' +
                '}';
    }
}
