package org.example.heartbeat;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class HeartbeatHandler extends ChannelInboundHandlerAdapter {

    // 空闲检测时间（单位：秒）
    private static final long IDLE_TIME_SECONDS = 5;

    // 记录上次活动时间
    private long lastActiveTime = System.nanoTime();

    // 心跳包内容
    private static final String HEARTBEAT_MESSAGE = "PING";

    // 定时任务（周期性检查空闲状态）
    private ScheduledFuture<?> heartbeatFuture;

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        super.channelActive(ctx);
        // 启动定时任务，每秒检查一次连接是否空闲
        startHeartbeatTask(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        super.channelRead(ctx, msg);
        // 每次收到数据时，更新最后活动时间
        lastActiveTime = System.nanoTime();
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        super.userEventTriggered(ctx, evt);

        // 检查是否有空闲事件发生（可以扩展为不同类型的事件处理）
        long currentTime = System.nanoTime();
        long elapsedTime = TimeUnit.NANOSECONDS.toSeconds(currentTime - lastActiveTime);

        // 如果空闲超过设置的阈值，发送心跳包
        if (elapsedTime > IDLE_TIME_SECONDS) {
            System.out.println("连接空闲，发送心跳包");
            ctx.writeAndFlush(HEARTBEAT_MESSAGE);  // 发送心跳包
            lastActiveTime = currentTime;  // 更新最后活动时间
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        super.channelInactive(ctx);
        // 连接关闭时，取消定时任务
        if (heartbeatFuture != null) {
            heartbeatFuture.cancel(false);
        }
    }

    // 启动定时任务，定期检查连接是否空闲
    private void startHeartbeatTask(final ChannelHandlerContext ctx) {
        heartbeatFuture = ctx.executor().scheduleAtFixedRate(() -> {
            long currentTime = System.nanoTime();
            long elapsedTime = TimeUnit.NANOSECONDS.toSeconds(currentTime - lastActiveTime);

            // 如果空闲超过设置的阈值，发送心跳包
            if (elapsedTime > IDLE_TIME_SECONDS) {
                System.out.println("连接空闲，发送心跳包");
                ctx.writeAndFlush(HEARTBEAT_MESSAGE); // 发送心跳包
                lastActiveTime = currentTime; // 更新最后活动时间
            }
        }, 0, 1, TimeUnit.SECONDS); // 每秒检查一次
    }
}
