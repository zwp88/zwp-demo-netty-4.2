package org.example.heartbeat2;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToMessageCodec;

import java.util.List;

/**
 * @author Administrator
 */
public class HeartbeatCodec extends MessageToMessageCodec<ByteBuf, Object> {

    @Override
    protected void encode(ChannelHandlerContext ctx, Object msg, List<Object> out) throws Exception {
        // 将 HeartbeatRequest 对象编码为 ByteBuf
        ByteBuf buf = ctx.alloc().buffer();
        byte[] bytes = ObjectToByteArray.objectToByteArray(msg);
        buf.writeInt(bytes.length);
        buf.writeBytes(bytes);
        out.add(buf);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf msg, List<Object> out) throws Exception {
        // 将 ByteBuf 解码为 HeartbeatRequest 对象
        int length = msg.readInt();
        byte[] bytes = new byte[length];
        msg.readBytes(bytes);
        Object request =ObjectToByteArray.byteArrayToObject(bytes);
        out.add(request);
    }
}
