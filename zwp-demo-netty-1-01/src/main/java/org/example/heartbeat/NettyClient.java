package org.example.heartbeat;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.string.StringDecoder;
import io.netty.handler.codec.string.StringEncoder;
import io.netty.handler.timeout.IdleState;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;

import java.util.concurrent.TimeUnit;

/**
 * @author Administrator
 */
public class NettyClient {

    public static void main(String[] args) throws InterruptedException {
        EventLoopGroup group = new NioEventLoopGroup();

        try {
            Bootstrap bootstrap = new Bootstrap();
            bootstrap.group(group)
                    .channel(NioSocketChannel.class)
                    .handler(new ChannelInitializer<SocketChannel>() {
                        @Override
                        protected void initChannel(SocketChannel ch) {
                            ChannelPipeline pipeline= ch.pipeline();
                            // 加入空闲状态检测处理器，设定读空闲时间为5秒，写空闲时间为10秒，全部空闲超时为15秒
                            pipeline.addLast(new IdleStateHandler(5, 10, 15, TimeUnit.SECONDS));
                            pipeline.addLast(new StringDecoder());
                            pipeline.addLast(new StringEncoder());
                            pipeline.addLast(new ClientHandler());
                        }
                    });
            // 连接服务器
            ChannelFuture future = bootstrap.connect("localhost", 7000).sync();
            future.channel().closeFuture().sync(); // 等待关闭
        } finally {
            group.shutdownGracefully();
        }
    }
}

class ClientHandler extends ChannelInboundHandlerAdapter {

    @Override
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent) {
            IdleStateEvent event = (IdleStateEvent) evt;
            if (event.state() == IdleState.READER_IDLE) {
                System.out.println("读空闲超时");
            } else if (event.state() == IdleState.WRITER_IDLE) {
                System.out.println("写空闲超时，发送心跳");
                // 发送心跳包
                ctx.writeAndFlush("HEARTBEAT to Server");
            } else if (event.state() == IdleState.ALL_IDLE) {
                System.out.println("全部空闲超时");
            }
        } else {
            //super.userEventTriggered(ctx, evt);
        }
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        System.out.println("Received message: " + msg);
        // 处理收到的消息
    }
}
