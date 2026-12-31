package pwt.netopt.replay;

import com.mojang.serialization.Lifecycle;
import io.netty.buffer.Unpooled;
import net.minecraft.core.MappedRegistry;
import net.minecraft.core.RegistrationInfo;
import net.minecraft.core.RegistryAccess;
import net.minecraft.core.registries.BuiltInRegistries;
import net.minecraft.core.registries.Registries;
import net.minecraft.data.registries.VanillaRegistries;
import net.minecraft.nbt.NbtAccounter;
import net.minecraft.nbt.NbtIo;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.protocol.game.ClientboundLevelChunkWithLightPacket;
import net.minecraft.network.protocol.game.ClientboundLightUpdatePacket;
import net.minecraft.network.protocol.game.GameProtocols;
import net.minecraft.world.level.LevelHeightAccessor;
import net.minecraft.world.level.biome.Biome;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.chunk.DataLayer;
import net.minecraft.world.level.chunk.LevelChunkSection;
import net.minecraft.world.level.chunk.PalettedContainerFactory;
import net.minecraft.world.level.chunk.status.ChunkStatus;
import net.minecraft.world.level.chunk.storage.SerializableChunkData;
import net.minecraft.world.level.levelgen.Heightmap;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.zip.InflaterInputStream;

/** Read-only Anvil input. No server, data fixer, region writes or player/block entity exports. */
final class Terrain {
    record Sample(byte[] packet, byte[] changed, byte[] light, int wire, boolean layered) {}

    private static final LevelHeightAccessor OVERWORLD = LevelHeightAccessor.create(-64, 384);
    static RegistryAccess registries() {
        var biomes = new MappedRegistry<Biome>(Registries.BIOME, Lifecycle.stable());
        VanillaRegistries.createLookup().lookupOrThrow(Registries.BIOME).listElements()
                .sorted(Comparator.comparing(b -> b.key().identifier().toString()))
                .forEach(b -> biomes.register(b.key(), b.value(), RegistrationInfo.BUILT_IN));
        var registries = new ArrayList<net.minecraft.core.Registry<?>>();
        BuiltInRegistries.REGISTRY.forEach(registries::add);
        registries.add(biomes.freeze());
        return new RegistryAccess.ImmutableRegistryAccess(registries);
    }

    static List<Sample> load(Path region, RegistryAccess access) throws IOException {
        var factory = PalettedContainerFactory.create(access);
        var codec = GameProtocols.CLIENTBOUND_TEMPLATE.bind(RegistryFriendlyByteBuf.decorator(access)).codec();
        var samples = new ArrayList<Sample>();
        var buf = new RegistryFriendlyByteBuf(Unpooled.buffer(), access);
        var sections = new RegistryFriendlyByteBuf(Unpooled.buffer(), access);
        try (var files = Files.list(region); var reference = new VanillaWire()) {
            for (Path path : files.filter(p -> p.getFileName().toString().endsWith(".mca")).sorted().toList()) {
                try (var file = new RandomAccessFile(path.toFile(), "r")) {
                    int[] slots = new int[1024];
                    for (int i = 0; i < slots.length; i++) slots[i] = file.readInt();
                    for (int slot : slots) {
                        if (slot == 0) continue;
                        file.seek((slot >>> 8) * 4096L);
                        int length = file.readInt();
                        if (file.readUnsignedByte() != 2) continue; // standard zlib, internal sectors only
                        if (length < 2 || length > (slot & 255) * 4096 - 4) {
                            throw new IOException("Invalid region entry in " + path);
                        }
                        byte[] compressed = new byte[length - 1];
                        file.readFully(compressed);
                        SerializableChunkData chunk;
                        try (var input = new DataInputStream(new InflaterInputStream(new ByteArrayInputStream(compressed)))) {
                            var tag = NbtIo.read(input, NbtAccounter.create(16L << 20));
                            if (SerializableChunkData.getChunkStatusFromTag(tag) != ChunkStatus.FULL) continue;
                            chunk = SerializableChunkData.parse(OVERWORLD, factory, tag);
                        }
                        if (chunk == null || !chunk.lightCorrect()) continue;
                        var layers = new LevelChunkSection[OVERWORLD.getSectionsCount()];
                        var sky = new Light();
                        var block = new Light();
                        for (var section : chunk.sectionData()) {
                            int i = OVERWORLD.getSectionIndexFromSectionY(section.y());
                            if (i >= 0 && i < layers.length) layers[i] = section.chunkSection();
                            sky.add(i + 1, section.skyLight());
                            block.add(i + 1, section.blockLight());
                        }
                        for (int i = 0; i < layers.length; i++) {
                            if (layers[i] == null) layers[i] = new LevelChunkSection(factory);
                        }
                        // Reserve every fifth sample for a low-entropy stratum. Keep the surface,
                        // heightmaps and lighting; use regular stone strata below Y=32.
                        boolean layered = samples.size() % 5 == 4;
                        if (layered) {
                            var base = new LevelChunkSection(factory);
                            int stripe = samples.size() % 11 + 2;
                            for (int i = 0; i < 4096; i++) {
                                var blockType = i / 256 == stripe ? Blocks.TUFF : Blocks.STONE;
                                base.setBlockState(i & 15, i >> 8, i >> 4 & 15, blockType.defaultBlockState(), false);
                            }
                            for (int i = 0; i < OVERWORLD.getSectionIndex(32); i++) layers[i] = base;
                        }
                        // Remap coordinates. Use the game's own codecs for section and packet serialization.
                        int x = samples.size() % 64, z = samples.size() / 64;
                        byte[][] variants = new byte[2][];
                        for (int v = 0; v < variants.length; v++) {
                            if (v == 1) {
                                var layer = layers[OVERWORLD.getSectionIndex(32)];
                                for (int i = 0; i < 8; i++) layer.setBlockState(i, 2, 3, Blocks.COPPER_BLOCK.defaultBlockState());
                            }
                            buf.clear();
                            buf.writeInt(x).writeInt(z);
                            var heights = chunk.heightmaps().keySet().stream().filter(Heightmap.Types::sendToClient).sorted().toList();
                            buf.writeVarInt(heights.size());
                            for (var type : heights) {
                                Heightmap.Types.STREAM_CODEC.encode(buf, type);
                                buf.writeLongArray(chunk.heightmaps().get(type));
                            }
                            sections.clear();
                            for (var layer : layers) layer.write(sections);
                            buf.writeVarInt(sections.readableBytes());
                            buf.writeBytes(sections);
                            buf.writeVarInt(0); // no block entities
                            writeLight(buf, sky, block);
                            var packet = ClientboundLevelChunkWithLightPacket.STREAM_CODEC.decode(buf);
                            if (buf.isReadable()) throw new IOException("Trailing terrain bytes");
                            buf.clear();
                            codec.encode(buf, packet);
                            variants[v] = copy(buf);
                        }
                        buf.clear();
                        buf.writeVarInt(x).writeVarInt(z);
                        int limit = 1 + samples.size() % 6;
                        // Partial light updates transmit only a subset of the sections.
                        writeLight(buf, sky.subset(limit), block.subset(Math.max(0, limit - sky.data.size())));
                        var light = ClientboundLightUpdatePacket.STREAM_CODEC.decode(buf);
                        buf.clear();
                        codec.encode(buf, light);
                        samples.add(new Sample(variants[0], variants[1], copy(buf), reference.bytes(variants[0]), layered));
                    }
                }
            }
        } finally {
            buf.release();
            sections.release();
        }
        if (samples.isEmpty()) throw new IOException("No full, lit 26.1.2 Overworld chunks in " + region);
        System.out.printf("Terrain: %d full chunks, mean payload %.1f B, zlib wire %.1f B%n", samples.size(),
                samples.stream().mapToInt(s -> s.packet.length - 1).average().orElseThrow(),
                samples.stream().mapToInt(Sample::wire).average().orElseThrow());
        return samples;
    }

    static byte[] copy(RegistryFriendlyByteBuf buf) {
        var packet = new byte[buf.readableBytes()];
        buf.readBytes(packet);
        return packet;
    }

    private static final class Light {
        final BitSet mask = new BitSet();
        final BitSet empty = new BitSet();
        final List<byte[]> data = new ArrayList<>();

        Light subset(int count) {
            Light result = new Light();
            for (int bit = mask.nextSetBit(0); bit >= 0 && result.data.size() < count; bit = mask.nextSetBit(bit + 1)) {
                result.mask.set(bit);
                result.data.add(data.get(result.data.size()));
            }
            return result;
        }

        void add(int index, DataLayer layer) {
            if (layer == null) return;
            if (layer.isEmpty()) {
                empty.set(index);
            } else {
                mask.set(index);
                data.add(mask.get(0, index).cardinality(), layer.getData());
            }
        }
    }

    private static void writeLight(RegistryFriendlyByteBuf buf, Light sky, Light block) {
        buf.writeBitSet(sky.mask);
        buf.writeBitSet(block.mask);
        buf.writeBitSet(sky.empty);
        buf.writeBitSet(block.empty);
        for (Light light : List.of(sky, block)) {
            buf.writeVarInt(light.data.size());
            for (byte[] layer : light.data) buf.writeByteArray(layer);
        }
    }
}
