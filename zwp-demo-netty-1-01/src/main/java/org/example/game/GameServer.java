package org.example.game;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;

import java.util.HashMap;
import java.util.Map;

public class GameServer {

    // 保存每个客户端连接的用户名和 SocketChannel
    private static final Map<Channel, String> players = new HashMap<>();
    private static final int PORT = 8080;
    private static final int SECRET_NUMBER = (int) (Math.random() * 100);  // 随机生成目标数字

    public static void main(String[] args) {
        EventLoopGroup bossGroup = new NioEventLoopGroup(1); // 负责接收客户端连接
        EventLoopGroup workerGroup = new NioEventLoopGroup(); // 负责处理客户端的数据读写

        try {
            ServerBootstrap b = new ServerBootstrap();
            b.group(bossGroup, workerGroup)
                    .channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInitializer<NioSocketChannel>() {
                        @Override
                        protected void initChannel(NioSocketChannel ch) {
                            ch.pipeline().addLast(new GameServerHandler());
                        }
                    })
                    .option(ChannelOption.SO_BACKLOG, 128)
                    .childOption(ChannelOption.SO_KEEPALIVE, true);

            // 绑定端口，启动服务器
            ChannelFuture f = b.bind(PORT).sync();
            System.out.println("Server started on port " + PORT);
            f.channel().closeFuture().sync();
        } catch (InterruptedException e) {
            e.printStackTrace();
        } finally {
            bossGroup.shutdownGracefully();
            workerGroup.shutdownGracefully();
        }
    }

    // 处理客户端请求的 handler
    public static class GameServerHandler extends SimpleChannelInboundHandler<String> {

        @Override
        public void channelActive(ChannelHandlerContext ctx) throws Exception {
            System.out.println("Player connected: " + ctx.channel().remoteAddress());
            players.put(ctx.channel(), "Player" + players.size() + 1);  // 给玩家分配一个默认的名称
            ctx.writeAndFlush("Welcome to the Guess Number Game! Guess a number between 0 and 99.\n");
        }

        @Override
        public void channelRead0(ChannelHandlerContext ctx, String msg) throws Exception {
            String playerName = players.get(ctx.channel());
            try {
                int guess = Integer.parseInt(msg.trim());
                System.out.println(playerName + " guessed: " + guess);

                if (guess < SECRET_NUMBER) {
                    ctx.writeAndFlush("Too low! Try again.\n");
                } else if (guess > SECRET_NUMBER) {
                    ctx.writeAndFlush("Too high! Try again.\n");
                } else {
                    ctx.writeAndFlush("Congratulations " + playerName + "! You guessed the number correctly: " + SECRET_NUMBER + "\n");
                    // 广播所有玩家游戏结束
                    for (Channel channel : players.keySet()) {
                        if (channel != ctx.channel()) {
                            channel.writeAndFlush(playerName + " has won the game!\n");
                        }
                    }
                    ctx.channel().close();
                }
            } catch (NumberFormatException e) {
                ctx.writeAndFlush("Invalid input! Please guess a number.\n");
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) throws Exception {
            String playerName = players.remove(ctx.channel());
            System.out.println(playerName + " disconnected");
            super.channelInactive(ctx);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            cause.printStackTrace();
            ctx.close();
        }
    }
}

