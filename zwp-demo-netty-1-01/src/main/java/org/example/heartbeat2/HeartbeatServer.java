package org.example.heartbeat2;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.util.concurrent.Ticker;
import org.example.heartbeat2.timeout.IdleState;
import org.example.heartbeat2.timeout.IdleStateEvent;

import java.util.concurrent.TimeUnit;

/**
 * 心跳服务器类，用于启动并处理客户端连接
 * 该服务器会监听一个端口并通过空闲状态检测实现心跳包的发送和接收
 * @author Administrator
 */
public class HeartbeatServer {

    private final int port; // 服务器监听的端口

    // 构造函数，传入端口号
    public HeartbeatServer(int port) {
        this.port = port;
    }

    // 启动服务器
    public void start() throws InterruptedException {
        // 创建两个 EventLoopGroup，bossGroup 负责接受客户端连接，workerGroup 负责处理客户端的 I/O 操作
        EventLoopGroup bossGroup = new MultiThreadIoEventLoopGroup(1, NioIoHandler.newFactory());
        EventLoopGroup workerGroup = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());

        try {
            // 配置服务器启动类
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)  // 使用 NIO 服务器套接字通道
                    // 每 5 秒发送一次心跳包，并处理客户端连接
                    .childHandler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            // 添加空闲状态检测处理器：设定读空闲时间为5秒，写空闲时间为10秒，全部空闲超时为15秒
                            ch.pipeline().addLast(new IdleStateHandler(5, 10, 15, TimeUnit.SECONDS));
                            // 添加自定义的心跳编解码器
                            ch.pipeline().addLast(new HeartbeatCodec());
                            // 添加服务器端处理器，处理心跳相关逻辑
                            ch.pipeline().addLast(new ServerHandler(5000000000L));
                        }
                    });

            // 绑定端口并启动服务器
            Channel ch = b.bind(port).sync().channel();

            System.out.println("服务器启动，监听端口：" + port);
            ch.closeFuture().sync(); // 等待服务器关闭
        } finally {
            // 优雅地关闭 EventLoopGroup
            workerGroup.shutdownGracefully();
            bossGroup.shutdownGracefully();
        }
    }

    // 服务器主函数，启动服务器
    public static void main(String[] args) throws InterruptedException {
        new HeartbeatServer(8080).start();
    }
}

/**
 * 服务器端处理器类，处理客户端发来的心跳包和空闲状态事件
 */
class ServerHandler extends ChannelInboundHandlerAdapter {

    private final long heartbeatInterval;  // 心跳间隔（纳秒）
    private final Ticker ticker;            // 高精度时间计时器
    private long lastHeartbeatTime;         // 上次收到心跳包的时间（纳秒）
    private static final long MAX_HEARTBEAT_TIMEOUT = 10 * 1000000000L;  // 最大心跳超时时间（10秒）

    // 构造函数，设置心跳间隔
    public ServerHandler(long heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
        this.ticker = Ticker.systemTicker();  // 获取系统级高精度计时器
        this.lastHeartbeatTime = ticker.nanoTime();  // 初始化为当前时间
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {

        // 判断接收到的消息是否为心跳响应
        if (msg instanceof HeartbeatResponse) {
            // 如果是心跳响应，则更新上次心跳时间
            lastHeartbeatTime = ticker.nanoTime();
            System.out.println("收到心跳响应:" + msg);
        } else if (msg instanceof HeartbeatRequest) {
            // 如果是心跳请求，则更新上次心跳时间
            lastHeartbeatTime = ticker.nanoTime();
            System.out.println("收到心跳请求:" + msg);
        }
        super.channelRead(ctx, msg);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        // 监听空闲状态事件（如写空闲时间）
        if (evt instanceof IdleStateEvent event) {
            // 如果是写空闲事件
            if (event.state() == IdleState.WRITER_IDLE) {
                // 获取当前时间
                long currentTime = ticker.nanoTime();
                // 计算从上次心跳到当前时间的间隔
                long elapsedTime = currentTime - lastHeartbeatTime;

                // 如果超过最大超时时间未收到心跳响应，则关闭连接
                if (elapsedTime > MAX_HEARTBEAT_TIMEOUT) {
                    System.out.println("超时未收到心跳响应，关闭连接");
                    ctx.close();
                    return;
                }
                System.out.println("计算上次心跳和当前时间的差值: " + elapsedTime);

                // 如果超时超过了心跳间隔，则发送心跳请求
                if (elapsedTime > heartbeatInterval) {
                    System.out.println("发送心跳包给客户端");
                    // 发送心跳请求给客户端
                    ctx.writeAndFlush(new HeartbeatRequest("发送给客户端"));
                    // 更新上次心跳时间
                    lastHeartbeatTime = currentTime;
                }
            }
        }
        super.userEventTriggered(ctx, evt);  // 继续处理其他事件
    }
}
