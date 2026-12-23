package pwt.netopt.fabric.network;

import io.netty.channel.Channel;
import io.netty.channel.ChannelPipeline;
import net.minecraft.network.HandlerNames;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pwt.netopt.core.codec.NetOptBatchZstdEncoder;
import pwt.netopt.core.codec.NetOptCodecConfig;
import pwt.netopt.core.codec.NetOptFrameDecoder;
import pwt.netopt.core.codec.NetOptSingleFrameEncoder;
import pwt.netopt.core.protocol.NetOptConstants;

/**
 * 原子替换 Fabric Netty Pipeline 中的分帧/压缩 Handler。
 * <p>
 * 位置严格位于 {@code encrypt/decrypt} 内侧、({@code via-decoder/encoder} 及) {@code decoder/encoder} 外侧，
 * 严禁在主游戏/渲染线程直接调用 Pipeline 变更方法，所有操作必须在目标 Channel 的 EventLoop 线程原子完成。
 */
public final class NetOptPipelineHelper {
    private static final Logger LOGGER = LoggerFactory.getLogger(NetOptPipelineHelper.class);

    private NetOptPipelineHelper() {
    }

    /**
     * 客户端原子切换：S2C 使用 {@link NetOptFrameDecoder}（解压+拆批），
     * C2S 使用 {@link NetOptSingleFrameEncoder}（单包零合批直通，&lt;256B 免压）。
     */
    public static void switchClientPipeline(Channel channel, NetOptCodecConfig config, boolean debugPipeline) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        Runnable task = () -> {
            if (!channel.isActive()) {
                return;
            }
            ChannelPipeline pipeline = channel.pipeline();
            if (pipeline.get(NetOptConstants.HANDLER_FRAME_DECODER) != null) {
                return;
            }
            installTransportHandlers(
                    pipeline,
                    new NetOptFrameDecoder(config, false),
                    new NetOptSingleFrameEncoder(config, true)
            );
            if (debugPipeline) {
                LOGGER.info("[pwt-netopt Debug] 客户端 Pipeline 已切换: {}", pipeline.names());
            }
        };
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            channel.eventLoop().execute(task);
        }
    }

    /**
     * 服务端（STANDALONE 直连模式）原子切换：C2S 使用 {@link NetOptFrameDecoder}，
     * S2C 使用 {@link NetOptBatchZstdEncoder}（微批合帧 + 流式 Zstd）。
     */
    public static NetOptBatchZstdEncoder switchServerPipeline(Channel channel, NetOptCodecConfig config, boolean debugPipeline) {
        if (channel == null || !channel.isActive()) {
            return null;
        }
        NetOptBatchZstdEncoder encoder = new NetOptBatchZstdEncoder(config);
        Runnable task = () -> {
            if (!channel.isActive()) {
                return;
            }
            ChannelPipeline pipeline = channel.pipeline();
            if (pipeline.get(NetOptConstants.HANDLER_FRAME_DECODER) != null) {
                return;
            }
            installTransportHandlers(
                    pipeline,
                    new NetOptFrameDecoder(config, true),
                    encoder
            );
            if (debugPipeline) {
                LOGGER.info("[pwt-netopt Debug] 服务端(STANDALONE) Pipeline 已切换: {}", pipeline.names());
            }
        };
        if (channel.eventLoop().inEventLoop()) {
            task.run();
        } else {
            channel.eventLoop().execute(task);
        }
        return encoder;
    }

    private static void installTransportHandlers(ChannelPipeline pipeline,
                                                 NetOptFrameDecoder decoder,
                                                 io.netty.channel.ChannelHandler encoder) {
        // 入站解码器：严格置于 decrypt 内侧、via-decoder / decoder 外侧
        if (pipeline.get(HandlerNames.SPLITTER) != null) {
            pipeline.addAfter(HandlerNames.SPLITTER, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
        } else if (pipeline.get(HandlerNames.DECOMPRESS) != null) {
            pipeline.addBefore(HandlerNames.DECOMPRESS, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
        } else if (pipeline.get(HandlerNames.DECRYPT) != null) {
            pipeline.addAfter(HandlerNames.DECRYPT, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
        } else if (pipeline.get(HandlerNames.DECODER) != null) {
            pipeline.addBefore(HandlerNames.DECODER, NetOptConstants.HANDLER_FRAME_DECODER, decoder);
        } else {
            pipeline.addFirst(NetOptConstants.HANDLER_FRAME_DECODER, decoder);
        }

        // 出站编码器：严格置于 encrypt 内侧（明文侧）、via-encoder / encoder 外侧，绝不能放在 encrypt 外侧
        if (pipeline.get(HandlerNames.PREPENDER) != null) {
            pipeline.addAfter(HandlerNames.PREPENDER, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
        } else if (pipeline.get(HandlerNames.COMPRESS) != null) {
            pipeline.addBefore(HandlerNames.COMPRESS, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
        } else if (pipeline.get(HandlerNames.ENCRYPT) != null) {
            pipeline.addAfter(HandlerNames.ENCRYPT, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
        } else if (pipeline.get(HandlerNames.ENCODER) != null) {
            pipeline.addBefore(HandlerNames.ENCODER, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
        } else {
            pipeline.addAfter(NetOptConstants.HANDLER_FRAME_DECODER, NetOptConstants.HANDLER_FRAME_ENCODER, encoder);
        }

        removeIfPresent(pipeline, HandlerNames.SPLITTER);
        removeIfPresent(pipeline, HandlerNames.DECOMPRESS);
        removeIfPresent(pipeline, HandlerNames.COMPRESS);
        removeIfPresent(pipeline, HandlerNames.PREPENDER);
    }

    private static void removeIfPresent(ChannelPipeline pipeline, String name) {
        if (pipeline.get(name) != null) {
            pipeline.remove(name);
        }
    }
}
