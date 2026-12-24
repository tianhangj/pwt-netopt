package pwt.netopt.fabric.mixin;

import net.minecraft.server.dedicated.DedicatedServer;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;
import pwt.netopt.fabric.NetOptFabricMod;
import pwt.netopt.fabric.config.NetOptFabricConfig;

/**
 * 服务端专用 Mixin（仅在 server 环境加载，不影响客户端）：
 * 在 {@code BEHIND_VELOCITY} 且 {@code disable-backend-compression = true} 时直接返回 {@code -1}，
 * 让原版登录流程从源头跳过发送压缩通告与本地压缩安装，保持两端协议严格一致。
 */
@Mixin(DedicatedServer.class)
public abstract class DedicatedServerMixin {
    @Inject(method = "getCompressionThreshold", at = @At("HEAD"), cancellable = true)
    private void netopt$disableThresholdBehindVelocity(CallbackInfoReturnable<Integer> cir) {
        NetOptFabricConfig cfg = NetOptFabricMod.getConfig();
        if (cfg != null && cfg.isBehindVelocity() && cfg.disableBackendCompression()) {
            cir.setReturnValue(-1);
        }
    }
}
