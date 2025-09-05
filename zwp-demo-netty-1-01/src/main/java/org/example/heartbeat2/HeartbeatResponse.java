package org.example.heartbeat2;

import java.io.Serializable;

public class HeartbeatResponse implements Serializable {
    // 可扩展，添加心跳包响应相关的字段
    private String msg;

    public HeartbeatResponse() {
    }

    public HeartbeatResponse(String msg) {
        this.msg = msg;
    }

    @Override
    public String toString() {
        return "HeartbeatResponse{" +
                "msg='" + msg + '\'' +
                '}';
    }
}
