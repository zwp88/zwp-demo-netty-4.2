package org.example.heartbeat2;

import io.netty.channel.*;
import io.netty.channel.Channel.Unsafe;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.Ticker;
import io.netty.util.internal.ObjectUtil;
import org.example.heartbeat2.timeout.IdleState;
import org.example.heartbeat2.timeout.IdleStateEvent;

import java.util.concurrent.TimeUnit;

/**
 * 处理心跳检测的 IdleStateHandler
 * 本类用于检测读、写、或所有闲置状态，并触发对应的事件。
 *
 * @author Administrator
 */
public class IdleStateHandler extends ChannelDuplexHandler {
    private static final long MIN_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(1); // 最小超时时间（1毫秒）

    // 复用写监听器以减少GC压力
    private final ChannelFutureListener writeListener = new ChannelFutureListener() {
        @Override
        public void operationComplete(ChannelFuture future) throws Exception {
            lastWriteTime = ticker.nanoTime();
            firstWriterIdleEvent = firstAllIdleEvent = true;
        }
    };

    private final boolean observeOutput; // 是否观察输出
    private final long readerIdleTimeNanos; // 读取超时时间（纳秒）
    private final long writerIdleTimeNanos; // 写入超时时间（纳秒）
    private final long allIdleTimeNanos; // 所有闲置超时时间（纳秒）

    private Ticker ticker = Ticker.systemTicker(); // 系统计时器

    private Future<?> readerIdleTimeout; // 读取超时的Future任务
    private long lastReadTime; // 上次读取时间
    private boolean firstReaderIdleEvent = true; // 是否第一次触发读取空闲事件

    private Future<?> writerIdleTimeout; // 写入超时的Future任务
    private long lastWriteTime; // 上次写入时间
    private boolean firstWriterIdleEvent = true; // 是否第一次触发写入空闲事件

    private Future<?> allIdleTimeout; // 所有空闲超时的Future任务
    private boolean firstAllIdleEvent = true; // 是否第一次触发所有空闲事件
    // 当前状态
    private byte state;
    // 已初始化状态
    private static final byte ST_INITIALIZED = 1;
    private static final byte ST_DESTROYED = 2; // 已销毁状态

    private boolean reading; // 当前是否在读取

    private long lastChangeCheckTimeStamp; // 上次检查时间戳
    private int lastMessageHashCode; // 上次消息的哈希值
    private long lastPendingWriteBytes; // 上次待写入字节数
    private long lastFlushProgress; // 上次刷新进度



    /**
     * 构造函数：指定读取、写入和所有空闲超时时间（单位为自定义时间单位）
     */
    public IdleStateHandler(
            long readerIdleTime, long writerIdleTime, long allIdleTime,
            TimeUnit unit) {
        this(false, readerIdleTime, writerIdleTime, allIdleTime, unit);
    }

    /**
     * 构造函数：指定是否观察输出以及读取、写入和所有空闲超时时间（单位为自定义时间单位）
     */
    public IdleStateHandler(boolean observeOutput,
                            long readerIdleTime, long writerIdleTime, long allIdleTime,
                            TimeUnit unit) {
        ObjectUtil.checkNotNull(unit, "unit");

        this.observeOutput = observeOutput;

        // 转换为纳秒并确保最小值为1毫秒
        if (readerIdleTime <= 0) {
            readerIdleTimeNanos = 0;
        } else {
            readerIdleTimeNanos = Math.max(unit.toNanos(readerIdleTime), MIN_TIMEOUT_NANOS);
        }
        if (writerIdleTime <= 0) {
            writerIdleTimeNanos = 0;
        } else {
            writerIdleTimeNanos = Math.max(unit.toNanos(writerIdleTime), MIN_TIMEOUT_NANOS);
        }
        if (allIdleTime <= 0) {
            allIdleTimeNanos = 0;
        } else {
            allIdleTimeNanos = Math.max(unit.toNanos(allIdleTime), MIN_TIMEOUT_NANOS);
        }
    }



    @Override
    public void handlerAdded(ChannelHandlerContext ctx) throws Exception {
        this.ticker = ctx.executor().ticker();
        if (ctx.channel().isActive() && ctx.channel().isRegistered()) {
            // channelActive() 事件已经触发，初始化在此进行
            initialize(ctx);
        }
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
        destroy();
    }

    @Override
    public void channelRegistered(ChannelHandlerContext ctx) throws Exception {
        // 如果通道已激活，提前初始化
        if (ctx.channel().isActive()) {
            initialize(ctx);
        }
        super.channelRegistered(ctx);
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        // 如果 handler 在 channelActive() 事件触发之前已添加，调用初始化方法
        initialize(ctx);
        super.channelActive(ctx);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        destroy();
        super.channelInactive(ctx);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (readerIdleTimeNanos > 0 || allIdleTimeNanos > 0) {
            reading = true;
            firstReaderIdleEvent = firstAllIdleEvent = true;
        }
        ctx.fireChannelRead(msg);
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) throws Exception {
        if ((readerIdleTimeNanos > 0 || allIdleTimeNanos > 0) && reading) {
            lastReadTime = ticker.nanoTime();
            reading = false;
        }
        ctx.fireChannelReadComplete();
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
        // 允许在只配置了读超时事件时写入带有空承诺的消息
        if (writerIdleTimeNanos > 0 || allIdleTimeNanos > 0) {
            ctx.write(msg, promise.unvoid()).addListener(writeListener);
        } else {
            ctx.write(msg, promise);
        }
    }

    private void initialize(ChannelHandlerContext ctx) {
        // 确保在调用 destroy() 之前能够正常调度超时任务
        switch (state) {
            case 1: // 已初始化
            case 2: // 已销毁
                return;
            default:
                break;
        }

        state = ST_INITIALIZED;
        initOutputChanged(ctx);

        lastReadTime = lastWriteTime = ticker.nanoTime();
        if (readerIdleTimeNanos > 0) {
            readerIdleTimeout = schedule(ctx, new ReaderIdleTimeoutTask(ctx),
                    readerIdleTimeNanos);
        }
        if (writerIdleTimeNanos > 0) {
            writerIdleTimeout = schedule(ctx, new WriterIdleTimeoutTask(ctx),
                    writerIdleTimeNanos);
        }
        if (allIdleTimeNanos > 0) {
            allIdleTimeout = schedule(ctx, new AllIdleTimeoutTask(ctx),
                    allIdleTimeNanos);
        }
    }

    /**
     * 任务调度方法
     */
    Future<?> schedule(ChannelHandlerContext ctx, Runnable task, long delay) {
        return ctx.executor().schedule(task, delay, TimeUnit.NANOSECONDS);
    }

    private void destroy() {
        state = ST_DESTROYED;

        if (readerIdleTimeout != null) {
            readerIdleTimeout.cancel(false);
            readerIdleTimeout = null;
        }
        if (writerIdleTimeout != null) {
            writerIdleTimeout.cancel(false);
            writerIdleTimeout = null;
        }
        if (allIdleTimeout != null) {
            allIdleTimeout.cancel(false);
            allIdleTimeout = null;
        }
    }

    /**
     * 当触发 {@link IdleStateEvent} 时调用。
     */
    protected void channelIdle(ChannelHandlerContext ctx, IdleStateEvent evt) throws Exception {
        ctx.fireUserEventTriggered(evt);
    }

    /**
     * 返回一个 {@link IdleStateEvent} 对象。
     */
    protected IdleStateEvent newIdleStateEvent(IdleState state, boolean first) {
        return switch (state) {
            case ALL_IDLE -> first ? IdleStateEvent.FIRST_ALL_IDLE_STATE_EVENT : IdleStateEvent.ALL_IDLE_STATE_EVENT;
            case READER_IDLE ->
                    first ? IdleStateEvent.FIRST_READER_IDLE_STATE_EVENT : IdleStateEvent.READER_IDLE_STATE_EVENT;
            case WRITER_IDLE ->
                    first ? IdleStateEvent.FIRST_WRITER_IDLE_STATE_EVENT : IdleStateEvent.WRITER_IDLE_STATE_EVENT;
            default -> throw new IllegalArgumentException("Unhandled: state=" + state + ", first=" + first);
        };
    }

    /**
     * 初始化输出变更的检测
     */
    private void initOutputChanged(ChannelHandlerContext ctx) {
        if (observeOutput) {
            Channel channel = ctx.channel();
            Unsafe unsafe = channel.unsafe();
            ChannelOutboundBuffer buf = unsafe.outboundBuffer();

            if (buf != null) {
                lastMessageHashCode = System.identityHashCode(buf.current());
                lastPendingWriteBytes = buf.totalPendingWriteBytes();
                lastFlushProgress = buf.currentProgress();
            }
        }
    }

    /**
     * 返回是否有输出变更
     */
    private boolean hasOutputChanged(ChannelHandlerContext ctx, boolean first) {
        if (observeOutput) {
            if (lastChangeCheckTimeStamp != lastWriteTime) {
                lastChangeCheckTimeStamp = lastWriteTime;

                if (!first) {
                    return true;
                }
            }

            Channel channel = ctx.channel();
            Unsafe unsafe = channel.unsafe();
            ChannelOutboundBuffer buf = unsafe.outboundBuffer();

            if (buf != null) {
                int messageHashCode = System.identityHashCode(buf.current());
                long pendingWriteBytes = buf.totalPendingWriteBytes();

                if (messageHashCode != lastMessageHashCode || pendingWriteBytes != lastPendingWriteBytes) {
                    lastMessageHashCode = messageHashCode;
                    lastPendingWriteBytes = pendingWriteBytes;

                    if (!first) {
                        return true;
                    }
                }

                long flushProgress = buf.currentProgress();
                if (flushProgress != lastFlushProgress) {
                    lastFlushProgress = flushProgress;
                    return !first;
                }
            }
        }

        return false;
    }

    // 定义各种空闲状态超时任务
    private abstract static class AbstractIdleTask implements Runnable {

        private final ChannelHandlerContext ctx;

        AbstractIdleTask(ChannelHandlerContext ctx) {
            this.ctx = ctx;
        }

        @Override
        public void run() {
            if (!ctx.channel().isOpen()) {
                return;
            }

            run(ctx);
        }

        protected abstract void run(ChannelHandlerContext ctx);
    }

    // 读取空闲超时任务
    private final class ReaderIdleTimeoutTask extends AbstractIdleTask {

        ReaderIdleTimeoutTask(ChannelHandlerContext ctx) {
            super(ctx);
        }

        @Override
        protected void run(ChannelHandlerContext ctx) {
            long nextDelay = readerIdleTimeNanos;
            if (!reading) {
                nextDelay -= ticker.nanoTime() - lastReadTime;
            }

            if (nextDelay <= 0) {
                // 读取空闲 - 设置新的超时并通知回调
                readerIdleTimeout = schedule(ctx, this, readerIdleTimeNanos);

                boolean first = firstReaderIdleEvent;
                firstReaderIdleEvent = false;

                try {
                    IdleStateEvent event = newIdleStateEvent(IdleState.READER_IDLE, first);
                    channelIdle(ctx, event);
                } catch (Throwable t) {
                    ctx.fireExceptionCaught(t);
                }
            } else {
                // 读取操作发生在超时之前 - 设置较短的超时时间
                readerIdleTimeout = schedule(ctx, this, nextDelay);
            }
        }
    }

    // 写入空闲超时任务
    private final class WriterIdleTimeoutTask extends AbstractIdleTask {

        WriterIdleTimeoutTask(ChannelHandlerContext ctx) {
            super(ctx);
        }

        @Override
        protected void run(ChannelHandlerContext ctx) {

            long lastWriteTime = IdleStateHandler.this.lastWriteTime;
            long nextDelay = writerIdleTimeNanos - (ticker.nanoTime() - lastWriteTime);
            if (nextDelay <= 0) {
                // 写入空闲 - 设置新的超时并通知回调
                writerIdleTimeout = schedule(ctx, this, writerIdleTimeNanos);

                boolean first = firstWriterIdleEvent;
                firstWriterIdleEvent = false;

                try {
                    if (hasOutputChanged(ctx, first)) {
                        return;
                    }

                    IdleStateEvent event = newIdleStateEvent(IdleState.WRITER_IDLE, first);
                    channelIdle(ctx, event);
                } catch (Throwable t) {
                    ctx.fireExceptionCaught(t);
                }
            } else {
                // 写入操作发生在超时之前 - 设置较短的超时时间
                writerIdleTimeout = schedule(ctx, this, nextDelay);
            }
        }
    }

    // 所有空闲超时任务
    private final class AllIdleTimeoutTask extends AbstractIdleTask {

        AllIdleTimeoutTask(ChannelHandlerContext ctx) {
            super(ctx);
        }

        @Override
        protected void run(ChannelHandlerContext ctx) {

            long nextDelay = allIdleTimeNanos;
            if (!reading) {
                nextDelay -= ticker.nanoTime() - Math.max(lastReadTime, lastWriteTime);
            }
            if (nextDelay <= 0) {
                // 读写都空闲 - 设置新的超时并通知回调
                allIdleTimeout = schedule(ctx, this, allIdleTimeNanos);

                boolean first = firstAllIdleEvent;
                firstAllIdleEvent = false;

                try {
                    if (hasOutputChanged(ctx, first)) {
                        return;
                    }

                    IdleStateEvent event = newIdleStateEvent(IdleState.ALL_IDLE, first);
                    channelIdle(ctx, event);
                } catch (Throwable t) {
                    ctx.fireExceptionCaught(t);
                }
            } else {
                // 读写操作发生在超时之前 - 设置较短的超时时间
                allIdleTimeout = schedule(ctx, this, nextDelay);
            }
        }
    }
}
