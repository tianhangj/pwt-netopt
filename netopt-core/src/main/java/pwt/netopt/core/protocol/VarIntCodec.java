package pwt.netopt.core.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.handler.codec.CorruptedFrameException;

/**
 * 零分配、边界安全的 VarInt 编解码工具。
 */
public final class VarIntCodec {
    private VarIntCodec() {
    }

    public static int encodedSize(int value) {
        if ((value & ~0x7F) == 0) return 1;
        if ((value & ~0x3FFF) == 0) return 2;
        if ((value & ~0x1FFFFF) == 0) return 3;
        if ((value & ~0x0FFFFFFF) == 0) return 4;
        return 5;
    }

    public static void write(ByteBuf buf, int value) {
        while ((value & ~0x7F) != 0) {
            buf.writeByte((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        buf.writeByte(value);
    }

    public static int read(ByteBuf buf) {
        int numRead = 0;
        int result = 0;
        byte read;
        do {
            if (!buf.isReadable()) {
                throw new CorruptedFrameException("Truncated VarInt");
            }
            read = buf.readByte();
            int value = read & 0x7F;
            result |= value << (7 * numRead);
            numRead++;
            if (numRead > NetOptConstants.MAX_VARINT_BYTES) {
                throw new CorruptedFrameException("VarInt too big (> 5 bytes)");
            }
        } while ((read & 0x80) != 0);
        return result;
    }

    /**
     * 尝试从 ByteBuf 当前 readerIndex 读取 VarInt。
     * 若数据不足以构成完整 VarInt，会恢复 readerIndex 并返回 {@code -1}（调用方继续等待更多字节）。
     * 仅适用于非负长度字段。
     */
    public static int tryReadLength(ByteBuf buf) {
        int readerIndex = buf.readerIndex();
        int numRead = 0;
        int result = 0;
        while (buf.isReadable()) {
            byte read = buf.readByte();
            int value = read & 0x7F;
            if (numRead == 4 && (value & ~0x0F) != 0) {
                throw new CorruptedFrameException("VarInt overflow");
            }
            result |= value << (7 * numRead);
            numRead++;
            if ((read & 0x80) == 0) {
                if (result < 0) {
                    throw new CorruptedFrameException("Negative frame length: " + result);
                }
                return result;
            }
            if (numRead >= NetOptConstants.MAX_VARINT_BYTES) {
                throw new CorruptedFrameException("VarInt too big (> 5 bytes)");
            }
        }
        buf.readerIndex(readerIndex);
        return -1;
    }
}
