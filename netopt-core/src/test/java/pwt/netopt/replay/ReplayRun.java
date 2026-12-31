package pwt.netopt.replay;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.channel.embedded.EmbeddedChannel;
import pwt.netopt.core.codec.*;
import pwt.netopt.core.protocol.NetOptSignal;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static pwt.netopt.replay.TrafficTrace.*;

/** One direction, one fresh session. Advancing virtual time never sleeps on wall time. */
final class ReplayRun implements TrafficObserver {
    final List<Event> events;
    final boolean inbound;
    final NetOptCodecConfig config;
    final List<byte[]> frames = new ArrayList<>();
    final int[] delays;
    int now, observed, frameCount, peakCache, entries;
    long raw, wire, candidates, candidateBytes, hits, hitBytes, stores, largeWire;

    ReplayRun(List<Event> events, boolean inbound, NetOptCodecConfig config, boolean verify) {
        this.events = events;
        this.inbound = inbound;
        this.config = config;
        delays = verify ? new int[events.size()] : null;
    }

    @Override
    public void onS2cFrame(long rawBytes, long wireBytes, int packetCount, int count) {
        raw += rawBytes;
        if (delays != null) {
            for (int j = observed; j < observed + packetCount; j++) {
                var e = events.get(j);
                delays[j] = now - e.ms();
                if (delays[j] < 0 || e.kind() == RESET || (e.kind() == PRIORITY && delays[j] != 0)) {
                    throw new IllegalStateException("Invalid flush at event " + j);
                }
            }
        }
        observed += packetCount;
    }

    @Override
    public void onC2sFrame(long rawBytes, long wireBytes, int packetCount) {
        raw += rawBytes;
        if (packetCount != 1) throw new IllegalStateException("C2S batching");
        observed++;
    }

    @Override
    public void onS2cCacheEvent(long bytes, boolean hit, boolean store, int extraEvictions, boolean candidate) {
        if (candidate) {
            candidates++;
            candidateBytes += bytes;
        }
        if (hit) {
            hits++;
            hitBytes += bytes;
        }
        if (store) stores++;
    }

    @Override
    public void onS2cLargePacket(long rawBytes, long wireBytes, int chunks, int hits, int stores, int evictions) {
        largeWire += wireBytes;
    }

    long encode() {
        var batch = inbound ? null : new NetOptBatchZstdEncoder(config, this, () -> now * 1_000_000L);
        var channel = new EmbeddedChannel(inbound ? new NetOptSingleFrameEncoder(config, true, this) : batch);
        channel.freezeTime();
        try {
            long start = System.nanoTime();
            for (var e : events) {
                if (!inbound && e.ms() != now) {
                    advance(channel, batch, e.ms());
                    drain(channel);
                }
                if (e.kind() == RESET) {
                    channel.writeOutbound(NetOptSignal.RESET_WINDOW);
                    if (events.get(observed).kind() != RESET) throw new IllegalStateException("Pending packets at reset");
                    observed++;
                } else {
                    var promise = channel.writeOneOutbound(input(channel, e.packet()));
                    if (inbound) {
                        channel.flushOutbound();
                        if (!promise.isSuccess()) throw new IllegalStateException("C2S not sent immediately", promise.cause());
                    } else if (e.kind() == PRIORITY) {
                        channel.writeOutbound(NetOptSignal.FLUSH_PRIORITY);
                        if (!promise.isSuccess()) throw new IllegalStateException("Priority packet delayed", promise.cause());
                    }
                    if (!inbound && e.packet().length >= config.largePacket().thresholdBytes()) {
                        peakCache = Math.max(peakCache, batch.sessionCacheUsedBytes());
                    }
                }
                if (inbound) drain(channel);
            }
            if (!inbound) {
                advance(channel, batch, now + config.adaptiveFlush().maxIntervalMs() + config.flushIntervalMs() + 1);
                if (batch.bufferedPackets() != 0) throw new IllegalStateException("Timer did not drain");
                entries = batch.sessionCacheEntryCount();
                drain(channel);
            }
            long elapsed = System.nanoTime() - start;
            channel.checkException();
            if (observed != events.size() || !channel.isActive() || inbound && frameCount != observed) {
                throw new IllegalStateException("Frame count or write failure: " + observed + "/" + events.size());
            }
            return elapsed;
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private void advance(EmbeddedChannel channel, NetOptBatchZstdEncoder batch, int target) {
        while (now < target) {
            int delta = batch.bufferedPackets() > 0 ? 1 : target - now;
            now += delta;
            channel.advanceTimeBy(delta, TimeUnit.MILLISECONDS);
            channel.runScheduledPendingTasks();
        }
    }

    private static ByteBuf input(EmbeddedChannel channel, byte[] packet) {
        return channel.alloc().directBuffer(packet.length, packet.length).writeBytes(packet);
    }

    private void drain(EmbeddedChannel channel) {
        ByteBuf frame;
        while ((frame = channel.readOutbound()) != null) {
            try {
                frameCount++;
                wire += frame.readableBytes();
                if (delays != null) frames.add(ByteBufUtil.getBytes(frame));
            } finally {
                frame.release();
            }
        }
    }

    long decode(boolean verify) {
        var channel = new EmbeddedChannel(new NetOptFrameDecoder(config, inbound));
        int index = 0;
        try {
            long start = System.nanoTime();
            for (byte[] frame : frames) {
                channel.writeInbound(input(channel, frame));
                ByteBuf packet;
                while ((packet = channel.readInbound()) != null) {
                    try {
                        while (index < events.size() && events.get(index).kind() == RESET) index++;
                        if (index >= events.size()) throw new IllegalStateException("Extra decoded packet");
                        byte[] expected = events.get(index).packet();
                        if (packet.readableBytes() != expected.length || verify && !Arrays.equals(expected, ByteBufUtil.getBytes(packet))) {
                            throw new IllegalStateException("Round-trip mismatch at " + index + ": " + events.get(index).type());
                        }
                        index++;
                    } finally {
                        packet.release();
                    }
                }
            }
            long elapsed = System.nanoTime() - start;
            while (index < events.size() && events.get(index).kind() == RESET) index++;
            if (index != events.size()) throw new IllegalStateException("Decoded " + index + "/" + events.size());
            return elapsed;
        } finally {
            channel.finishAndReleaseAll();
        }
    }
}
