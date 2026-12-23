package pwt.netopt.core.codec;

/**
 * 追踪 BundleDelimiterPacket 成对边界状态，防止一个 Bundle 被拆散到多个 Flush 周期。
 * <p>
 * 调用方通过显式 {@link #onBundleStart()} / {@link #onBundleEnd()} 或翻转 {@link #toggleDelimiter()} 更新。
 */
public final class BundleTracker {
    private boolean inBundle;

    public boolean isInBundle() {
        return inBundle;
    }

    public void onBundleStart() {
        this.inBundle = true;
    }

    public void onBundleEnd() {
        this.inBundle = false;
    }

    /**
     * 遇到一次成对出现的 BundleDelimiter 时调用。
     *
     * @return 若本次分隔符结束了当前 Bundle，返回 {@code true}
     */
    public boolean toggleDelimiter() {
        this.inBundle = !this.inBundle;
        return !this.inBundle;
    }

    public void reset() {
        this.inBundle = false;
    }
}
