package com.msadley.voxylmdbfix.mixin;

import com.msadley.voxylmdbfix.FixedLMDBStorageBackend;
import me.cortex.voxy.common.config.ConfigBuildCtx;
import me.cortex.voxy.common.config.storage.StorageBackend;
import me.cortex.voxy.common.config.storage.lmdb.LMDBStorageBackend;
import org.spongepowered.asm.mixin.Mixin;
import org.spongepowered.asm.mixin.injection.At;
import org.spongepowered.asm.mixin.injection.Inject;
import org.spongepowered.asm.mixin.injection.callback.CallbackInfoReturnable;

@Mixin(value = LMDBStorageBackend.Config.class, remap = false)
public abstract class LMDBConfigMixin {
    @Inject(method = "build", at = @At("HEAD"), cancellable = true)
    private void voxylmdbfix$buildFixedLmdb(ConfigBuildCtx ctx, CallbackInfoReturnable<StorageBackend> cir) {
        String path = ctx.ensurePathExists(ctx.substituteString(ctx.resolvePath()));
        cir.setReturnValue(new FixedLMDBStorageBackend(path));
    }
}
