package pwt.netopt.replay;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import net.minecraft.core.BlockPos;
import net.minecraft.core.Direction;
import net.minecraft.core.RegistryAccess;
import net.minecraft.nbt.CompoundTag;
import net.minecraft.network.RegistryFriendlyByteBuf;
import net.minecraft.network.codec.StreamCodec;
import net.minecraft.network.chat.Component;
import net.minecraft.network.protocol.Packet;
import net.minecraft.network.protocol.PacketType;
import net.minecraft.network.protocol.common.ClientboundKeepAlivePacket;
import net.minecraft.network.protocol.common.CommonPacketTypes;
import net.minecraft.network.protocol.common.ServerboundKeepAlivePacket;
import net.minecraft.network.protocol.game.*;
import net.minecraft.network.syncher.EntityDataSerializers;
import net.minecraft.network.syncher.SynchedEntityData;
import net.minecraft.world.InteractionHand;
import net.minecraft.world.entity.EntityType;
import net.minecraft.world.entity.PositionMoveRotation;
import net.minecraft.world.entity.player.Input;
import net.minecraft.world.level.ChunkPos;
import net.minecraft.world.level.block.Block;
import net.minecraft.world.level.block.Blocks;
import net.minecraft.world.level.saveddata.maps.MapId;
import net.minecraft.world.level.saveddata.maps.MapItemSavedData;
import net.minecraft.world.phys.BlockHitResult;
import net.minecraft.world.phys.Vec3;
import net.minecraft.world.scores.PlayerTeam;
import net.minecraft.world.scores.Scoreboard;

import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;

/** Version-specific fixture construction only. No MC knowledge is used during replay. */
final class MinecraftPackets implements AutoCloseable {
    private final RegistryFriendlyByteBuf buf;
    private final StreamCodec<ByteBuf, Packet<? super ClientGamePacketListener>> down;
    private final StreamCodec<ByteBuf, Packet<? super ServerGamePacketListener>> up;
    private final Map<PacketType<?>, Integer> ids = new HashMap<>();
    private final Random random;
    private final UUID[] players = new UUID[43];
    private final PlayerTeam[] teams = new PlayerTeam[43];
    private final int[] states = {Block.getId(Blocks.STONE.defaultBlockState()), Block.getId(Blocks.AIR.defaultBlockState()),
            Block.getId(Blocks.PISTON.defaultBlockState()), Block.getId(Blocks.REDSTONE_WIRE.defaultBlockState())};
    private final int population;
    private String source;

    MinecraftPackets(RegistryAccess access, long seed, int population) {
        this.population = population;
        buf = new RegistryFriendlyByteBuf(Unpooled.buffer(), access);
        var decorator = RegistryFriendlyByteBuf.decorator(access);
        down = GameProtocols.CLIENTBOUND_TEMPLATE.bind(decorator).codec();
        up = GameProtocols.SERVERBOUND_TEMPLATE.bind(decorator, () -> false).codec();
        GameProtocols.CLIENTBOUND_TEMPLATE.details().listPackets(ids::put);
        GameProtocols.SERVERBOUND_TEMPLATE.details().listPackets(ids::put);
        random = new Random(seed);
        var scoreboard = new Scoreboard();
        for (int i = 0; i < players.length; i++) {
            players[i] = new UUID(random.nextLong(), random.nextLong());
            var team = new PlayerTeam(scoreboard, "team_" + (1000 + i));
            team.setPlayerPrefix(Component.literal("[survival] "));
            team.setPlayerSuffix(Component.literal(" | PWT member | " + (100 + i)));
            teams[i] = team;
        }
    }

    String source() {
        return source;
    }

    byte[] make(boolean inbound, String type, int tick, int index, double mean) {
        buf.clear();
        source = "minecraft";
        if (type.startsWith("CUSTOM:")) {
            custom(inbound, type.substring(7), index, mean);
        } else if (inbound) {
            client(type, index, mean);
        } else {
            server(type, tick, index, mean);
        }
        return Terrain.copy(buf);
    }

    private void server(String type, int tick, int i, double mean) {
        int actor = i % population;
        int entity = entityId(actor, mean - switch (type) {
            case "PLAY:ENTITY_VELOCITY" -> 6;
            case "PLAY:ENTITY_HEAD_LOOK" -> 1;
            case "PLAY:ENTITY_ROTATION" -> 3;
            case "PLAY:ENTITY_RELATIVE_MOVE_AND_ROTATION" -> 9;
            default -> 7;
        });
        int player = i % players.length;
        switch (type) {
            case "PLAY:ENTITY_VELOCITY" -> {
                double x = (actor % 11 - 5) * 0.018;
                double z = random.nextInt(4) == 0 ? random.nextGaussian() * 0.13 : 0;
                down.encode(buf, new ClientboundSetEntityMotionPacket(entity, new Vec3(x, -0.0784, z)));
            }
            case "PLAY:ENTITY_RELATIVE_MOVE", "PLAY:ENTITY_RELATIVE_MOVE_AND_ROTATION" -> {
                short dx = (short) ((actor % 11 - 5) * 74 + random.nextInt(7));
                short dy = (short) (random.nextInt(4) == 0 ? -random.nextInt(650) : 0);
                short dz = (short) (random.nextBoolean() ? 0 : random.nextInt(600) - 300);
                if (type.endsWith("ROTATION")) {
                    down.encode(buf, new ClientboundMoveEntityPacket.PosRot(entity, dx, dy, dz, (byte) (actor + tick), (byte) 0, dy == 0));
                } else {
                    down.encode(buf, new ClientboundMoveEntityPacket.Pos(entity, dx, dy, dz, dy == 0));
                }
            }
            case "PLAY:ENTITY_ROTATION" -> down.encode(buf, new ClientboundMoveEntityPacket.Rot(entity, (byte) tick, (byte) actor, true));
            case "PLAY:ENTITY_HEAD_LOOK" -> {
                buf.writeVarInt(ids.get(GamePacketTypes.CLIENTBOUND_ROTATE_HEAD)).writeVarInt(entity).writeByte(actor + tick);
                roundTrip();
            }
            case "PLAY:ENTITY_POSITION_SYNC" -> down.encode(buf, new ClientboundEntityPositionSyncPacket(
                    18000 + actor, new PositionMoveRotation(new Vec3(actor + tick * .02, 66, actor * .75),
                    new Vec3(.02, -.0784, 0), actor, tick % 90), true));
            case "PLAY:SPAWN_ENTITY" -> down.encode(buf, new ClientboundAddEntityPacket(20000 + i,
                    new UUID(random.nextLong(), random.nextLong()), actor, 64, tick * .4, 1, 20, EntityType.ITEM,
                    0, new Vec3(0, -.1, .1), 0));
            case "PLAY:DESTROY_ENTITIES" -> down.encode(buf, new ClientboundRemoveEntitiesPacket(20000 + i));
            case "PLAY:ENTITY_METADATA" -> {
                var flags = new SynchedEntityData.DataValue<>(0, EntityDataSerializers.BYTE, (byte) (i & 1));
                var health = new SynchedEntityData.DataValue<>(9, EntityDataSerializers.FLOAT, random.nextFloat() * 20);
                var silent = new SynchedEntityData.DataValue<>(4, EntityDataSerializers.BOOLEAN, false);
                down.encode(buf, new ClientboundSetEntityDataPacket(20000 + actor,
                        mean > 14 ? List.of(flags, health, silent) : List.of(flags, health)));
            }
            case "PLAY:PLAYER_INFO_UPDATE" -> {
                var action = ClientboundPlayerInfoUpdatePacket.Action.UPDATE_LATENCY;
                buf.writeVarInt(ids.get(GamePacketTypes.CLIENTBOUND_PLAYER_INFO_UPDATE));
                buf.writeEnumSet(EnumSet.of(action), ClientboundPlayerInfoUpdatePacket.Action.class);
                buf.writeVarInt(1).writeUUID(players[player]);
                buf.writeVarInt(random.nextDouble() < mean - 19 ? 130 + random.nextInt(80) : 8 + random.nextInt(65));
                roundTrip();
            }
            case "PLAY:UPDATE_SCORE" -> down.encode(buf, new ClientboundSetScorePacket("Player_" + (1000 + player),
                    "pwt_survival", 1000 + i, Optional.of(Component.literal("Player_" + (1000 + player)
                    + " | survival | # " + (1000 + i))), Optional.empty()));
            case "PLAY:TEAMS" -> down.encode(buf, ClientboundSetPlayerTeamPacket.createAddOrModifyPacket(teams[player], false));
            case "PLAY:MULTI_BLOCK_CHANGE" -> {
                int count = Math.max(1, rounded((mean - 9) / 3.0 * (.25 + random.nextDouble() * 1.5)));
                buf.writeVarInt(ids.get(GamePacketTypes.CLIENTBOUND_SECTION_BLOCKS_UPDATE));
                buf.writeLong((long) (i % 32) << 42 | (long) (tick % 9) << 20 | 4);
                buf.writeVarInt(count);
                int start = random.nextInt(4096);
                for (int j = 0; j < count; j++) {
                    buf.writeVarLong((long) states[random.nextInt(states.length)] << 12 | ((start + j * 17) & 4095));
                }
                roundTrip();
            }
            case "PLAY:BLOCK_ACTION" -> down.encode(buf, new ClientboundBlockEventPacket(block(i), Blocks.PISTON, i & 1, 2));
            case "PLAY:BLOCK_CHANGE" -> down.encode(buf, new ClientboundBlockUpdatePacket(block(i), Blocks.PISTON.defaultBlockState()));
            case "PLAY:EFFECT" -> down.encode(buf, new ClientboundLevelEventPacket(2001, block(i), states[0], false));
            case "PLAY:UNLOAD_CHUNK" -> down.encode(buf, new ClientboundForgetLevelChunkPacket(new ChunkPos(i % 64, i / 64)));
            case "PLAY:CHUNK_BATCH_END" -> down.encode(buf, new ClientboundChunkBatchFinishedPacket(12));
            case "PLAY:KEEP_ALIVE" -> down.encode(buf, new ClientboundKeepAlivePacket(tick * 50L));
            case "PLAY:TIME_UPDATE" -> down.encode(buf, new ClientboundSetTimePacket(tick, Map.of()));
            case "PLAY:ACKNOWLEDGE_BLOCK_CHANGES" -> down.encode(buf, new ClientboundBlockChangedAckPacket(1024 + i));
            case "PLAY:MAP_DATA" -> map(i, mean);
            case "PLAY:PLAYER_LIST_HEADER_AND_FOOTER" -> {
                StringBuilder list = new StringBuilder();
                while (list.length() < mean - 42) {
                    list.append("Player_").append(1000 + list.length() / 32).append(" | survival | ")
                            .append(random.nextInt(mean > 1060 ? 1000 : 200)).append(" ms | online\n");
                }
                down.encode(buf, new ClientboundTabListPacket(Component.literal("PWT Server " + tick), Component.literal(list.toString())));
            }
            default -> opaque(type, mean);
        }
    }

    private void map(int i, double mean) {
        // Frequent tiny map updates and occasional larger rectangular patches.
        var patch = Optional.<MapItemSavedData.MapPatch>empty();
        // For a sparse map stream a Bernoulli draw can drop half the rectangular updates
        // in a short slice. Distribute the expected count over that slice instead.
        double frequency = (mean - 6) / 1029;
        boolean update = mean < 32 ? Math.round((i + 1) * frequency) > Math.round(i * frequency)
                : random.nextDouble() < (mean - 7) / 1029;
        if (update) {
            byte[] colors = new byte[1024];
            for (int n = 0; n < colors.length; n++) {
                colors[n] = (byte) (n / 128 + (random.nextInt(mean < 32 ? 6 : 9) == 0 ? random.nextInt(8) : 0));
            }
            patch = Optional.of(new MapItemSavedData.MapPatch(0, 0, 32, 32, colors));
        }
        down.encode(buf, new ClientboundMapItemDataPacket(new MapId(200 + i % 64), (byte) 1, true, Optional.empty(), patch));
    }

    private void client(String type, int i, double mean) {
        switch (type) {
            case "PLAY:PLAYER_POSITION" -> up.encode(buf, new ServerboundMovePlayerPacket.Pos(i * .175, 65, 12, true, false));
            case "PLAY:PLAYER_POSITION_AND_ROTATION" -> up.encode(buf, new ServerboundMovePlayerPacket.PosRot(
                    i * .175, 65, 12, i * 1.2f, 5, true, false));
            case "PLAY:PLAYER_ROTATION" -> up.encode(buf, new ServerboundMovePlayerPacket.Rot(i * 1.2f, 5, true, false));
            case "PLAY:ANIMATION" -> up.encode(buf, new ServerboundSwingPacket(InteractionHand.MAIN_HAND));
            case "PLAY:PLAYER_INPUT" -> up.encode(buf, new ServerboundPlayerInputPacket(
                    new Input(true, false, false, false, i % 8 == 0, false, true)));
            case "PLAY:PLAYER_BLOCK_PLACEMENT" -> up.encode(buf, new ServerboundUseItemOnPacket(InteractionHand.MAIN_HAND,
                    new BlockHitResult(Vec3.atCenterOf(block(i)), Direction.UP, block(i), false), i));
            case "PLAY:CHUNK_BATCH_ACK" -> up.encode(buf, new ServerboundChunkBatchReceivedPacket(12.5f));
            case "PLAY:KEEP_ALIVE" -> up.encode(buf, new ServerboundKeepAlivePacket(i * 15000L));
            case "PLAY:HELD_ITEM_CHANGE" -> up.encode(buf, new ServerboundSetCarriedItemPacket(i % 9));
            default -> opaque(type, mean);
        }
    }

    private void custom(boolean inbound, String channel, int i, double mean) {
        buf.writeVarInt(ids.get(inbound ? CommonPacketTypes.SERVERBOUND_CUSTOM_PAYLOAD : CommonPacketTypes.CLIENTBOUND_CUSTOM_PAYLOAD));
        buf.writeUtf(channel);
        if (channel.equals("tiscm:network/v1")) {
            source = "tis-model";
            String[] kinds = {"full_tick", "tick_server_method", "scheduled_tasks", "idle"};
            long ns = random.nextInt(50_000_000);
            var tag = new CompoundTag();
            tag.putInt("version", 2);
            tag.putLong("millisecond", ns / 1_000_000);
            tag.putLong("nanosecond", ns);
            tag.putString("type", kinds[i % kinds.length]);
            buf.writeUtf("mspt_metrics_sample").writeNbt(tag);
        } else if (channel.startsWith("pwt_litematica_printer:verified_place_")
                || channel.startsWith("pwt_litematica_printer:swap_and_place_")) {
            source = "printer-model";
            boolean swap = channel.contains("swap_and_place");
            String item = switch (i / 32 % 4) {
                case 0 -> "minecraft:stone";
                case 1 -> "minecraft:deepslate";
                case 2 -> "minecraft:iron_block";
                default -> "minecraft:glass";
            };
            buf.writeVarInt(10000 + i);
            if (inbound) {
                if (swap) {
                    buf.writeByte(0);
                    buf.writeVarInt(i % 27);
                }
                buf.writeByte(i % 9);
                buf.writeVarInt(-256 + i % 128).writeVarInt(65).writeVarInt(200 + i / 128);
                buf.writeUtf(item);
                if (!swap) buf.writeUtf(item);
                buf.writeUtf(item).writeVarInt(0).writeByte(1);
            } else {
                if (swap) buf.writeByte(0);
                buf.writeByte(0);
                buf.writeByte(0);
                buf.writeUtf(item).writeVarInt(64 - i % 64);
                if (swap) {
                    buf.writeByte(0);
                    buf.writeUtf("minecraft:cobblestone").writeVarInt(32);
                }
            }
        } else {
            source = "channel-model";
            int size = rounded(mean);
            if (channel.contains("multi_place")) size = rounded(mean * (.5 + random.nextDouble()));
            if (size >= buf.writerIndex() + 12) {
                buf.writeInt(i);
                buf.writeBlockPos(block(i));
            }
            fill(size);
        }
    }

    private void opaque(String type, double mean) {
        source = "opaque";
        buf.writeByte(type.hashCode() & 127); // synthetic discriminator, never submitted to a game decoder
        fill(rounded(mean));
    }

    private void fill(int size) {
        while (buf.writerIndex() <= size) {
            buf.writeByte(random.nextInt(4) == 0 ? random.nextInt(256) : buf.writerIndex() % 13);
        }
    }

    private int entityId(int actor, double bytes) {
        int width = Math.max(2, Math.min(4, rounded(bytes)));
        return (1 << (7 * (width - 1))) + actor;
    }

    private int rounded(double n) {
        return (int) (n + random.nextDouble());
    }

    private static BlockPos block(int i) {
        return new BlockPos(i % 96, 65 + i % 4, i / 96);
    }

    private void roundTrip() {
        var packet = down.decode(buf);
        if (buf.isReadable()) throw new IllegalStateException("Trailing bytes after " + packet.type());
        buf.clear();
        down.encode(buf, packet);
    }

    @Override
    public void close() {
        buf.release();
    }
}
