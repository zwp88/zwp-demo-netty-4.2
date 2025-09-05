package org.example.heartbeat2;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.Ticker;
import org.example.heartbeat2.timeout.IdleState;
import org.example.heartbeat2.timeout.IdleStateEvent;

import java.util.concurrent.TimeUnit;


/**
 * @author Administrator
 */
public class HeartbeatClient {

    private final String host;
    private final int port;

    public HeartbeatClient(String host, int port) {
        this.host = host;
        this.port = port;
    }

    public void start() throws InterruptedException {
        EventLoopGroup group =  new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());

        try {
            Bootstrap b = new Bootstrap();
            b.group(group)
                    .channel(NioSocketChannel.class)
                    // 每 5 秒发送一次心跳
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            // 加入空闲状态检测处理器，设定读空闲时间为5秒，写空闲时间为10秒，全部空闲超时为15秒
                            ch.pipeline().addLast(new IdleStateHandler(6, 6, 15, TimeUnit.SECONDS));
                            //ch.pipeline().addLast(new StringDecoder());
                            //ch.pipeline().addLast(new StringEncoder());
                            ch.pipeline().addLast(new HeartbeatCodec());
                            ch.pipeline().addLast(new ClientHandler(5000000000L));
                        }
                    });

            Channel ch = b.connect(host, port).sync().channel();

            System.out.println("客户端已连接到服务器：" + host + ":" + port);
            ch.closeFuture().sync();
        } finally {
            group.shutdownGracefully();
        }
    }

    public static void main(String[] args) throws InterruptedException {
        new HeartbeatClient("localhost", 8080).start();
    }
}

class ClientHandler extends ChannelInboundHandlerAdapter {
    // 心跳间隔
    private final long heartbeatInterval;
    // 高精度时间
    private final Ticker ticker;
    // 上次心跳时间（纳秒）
    private long lastHeartbeatTime;
    // 最大心跳超时时间（10秒）
    private static final long MAX_HEARTBEAT_TIMEOUT = 10 * 1000000000L;

    public ClientHandler(long heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
        // 获取系统级精确的计时器
        this.ticker = Ticker.systemTicker();
        // 初始化为当前时间
        this.lastHeartbeatTime = ticker.nanoTime();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        System.out.println("触发读："+msg.getClass());
        if (msg instanceof HeartbeatResponse) {
            // 如果收到心跳响应，更新最后一次收到心跳的时间
            lastHeartbeatTime = ticker.nanoTime();
            System.out.println("收到心跳包:"+msg);
        }else if (msg instanceof HeartbeatRequest) {
            // 如果收到心跳响应，更新最后一次收到心跳的时间
            lastHeartbeatTime = ticker.nanoTime();
            System.out.println("收到心跳包:"+msg);
            ctx.writeAndFlush(new HeartbeatResponse("收到心跳包:"+msg));
        }
        super.channelRead(ctx, msg);
    }

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent event) {
            if (event.state() == IdleState.WRITER_IDLE) {
                // 获取当前时间
                long currentTime = ticker.nanoTime();
                // 计算上次心跳和当前时间的差值
                long elapsedTime = currentTime - lastHeartbeatTime;
                System.out.println("计算上次心跳和当前时间的差值:"+elapsedTime);
                // 如果超过最大超时时间没有收到心跳响应，则关闭连接
                if (elapsedTime > MAX_HEARTBEAT_TIMEOUT) {
                    System.out.println("超时未收到心跳响应，关闭连接");
                    ctx.close();
                    return;
                }

                // 如果时间超过了心跳发送间隔，则发送心跳包
                if (elapsedTime > heartbeatInterval) {
                    System.out.println("发送心跳包给服务端");
                    ctx.writeAndFlush(new HeartbeatRequest("发送给服务端"));
                    // 更新上次心跳时间
                    lastHeartbeatTime = currentTime;
                }
            }
        }
        super.userEventTriggered(ctx, evt);
    }
}