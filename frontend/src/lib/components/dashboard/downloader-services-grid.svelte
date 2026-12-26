<script lang="ts">
    import { cn } from "#lib/utils.js";
    import { Badge } from "#lib/components/ui/badge/index.js";
    import { formatBytes, getServiceDisplayName } from "#lib/helpers.js";
    import { formatDate } from "#lib/utils/date.js";
    import type { DebridUserInfo } from "#lib/gql/schema.js";

    let { services }: { services: DebridUserInfo[] } = $props();

    // Countdowns tick locally between data refreshes: blockedUntil /
    // quotaRefillAt / cooldownUntil are absolute timestamps, so no polling
    // is needed to keep "refills in 5h 12m" honest.
    let now = $state(Date.now());
    $effect(() => {
        const interval = window.setInterval(() => {
            now = Date.now();
        }, 30_000);
        return () => window.clearInterval(interval);
    });

    function daysLeft(premiumUntil: string | null | undefined): number | null {
        const ms = premiumUntil ? new Date(premiumUntil).getTime() : NaN;
        return Number.isNaN(ms) ? null : Math.ceil((ms - now) / 86_400_000);
    }

    /** "5h 12m" / "42m" / "under a minute" until `iso`, or null if past/invalid. */
    function countdown(iso: string | null | undefined): string | null {
        const ms = iso ? new Date(iso).getTime() : NaN;
        if (Number.isNaN(ms) || ms <= now) return null;
        const minutes = Math.floor((ms - now) / 60_000);
        if (minutes < 1) return "under a minute";
        if (minutes < 60) return `${minutes}m`;
        const hours = Math.floor(minutes / 60);
        if (hours < 48) return `${hours}h ${minutes % 60}m`;
        return `${Math.floor(hours / 24)}d ${hours % 24}h`;
    }

    function localTime(iso: string | null | undefined): string | null {
        const ms = iso ? new Date(iso).getTime() : NaN;
        return Number.isNaN(ms)
            ? null
            : new Date(ms).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
    }

    const premiumMeta = {
        premium: {
            variant: "default" as const,
            class: "rounded-xl bg-amber-600/30 text-amber-300 hover:bg-amber-600/40",
            label: "Premium"
        },
        trial: {
            variant: "secondary" as const,
            class: "rounded-xl bg-blue-600/20 text-blue-300",
            label: "Trial"
        },
        expired: { variant: "destructive" as const, class: "rounded-xl", label: "Expired" },
        // A blocked store cannot be asked about its subscription; that is
        // "unknown", not "expired".
        unknown: {
            variant: "secondary" as const,
            class: "rounded-xl bg-neutral-600/30 text-neutral-300",
            label: "Unknown"
        }
    };

    function badgeFor(downloader: DebridUserInfo) {
        if (downloader.blockedUntil && countdown(downloader.blockedUntil)) {
            return {
                variant: "destructive" as const,
                class: "rounded-xl",
                label: downloader.blockedReason === "quota" ? "Quota exhausted" : "Rate limited"
            };
        }
        if (downloader.subscriptionStatus === "premium") return premiumMeta.premium;
        if (downloader.subscriptionStatus === "trial") return premiumMeta.trial;
        if (downloader.subscriptionStatus) return premiumMeta.expired;
        return premiumMeta.unknown;
    }
</script>

{#snippet Field({
    label,
    value,
    valueClass = "mt-0.5 text-sm font-medium text-neutral-100"
}: {
    label: string;
    value: string | number;
    valueClass?: string;
})}
    <div>
        <p class="text-xs font-medium text-neutral-400">{label}</p>
        <p class={valueClass}>{value}</p>
    </div>
{/snippet}

<section class="border-border/60 border-b py-8">
    <div class="mb-6 flex items-end justify-between gap-4">
        <h2 class="text-base font-semibold">Downloaders</h2>
        {#if services.length > 0}
            <span class="text-muted-foreground text-sm">{services.length} configured</span>
        {/if}
    </div>

    <div class="grid gap-x-8 gap-y-6 md:grid-cols-2 lg:grid-cols-3 2xl:grid-cols-4">
        {#each services as downloader (downloader.store)}
            {const premiumDaysLeft = $derived(daysLeft(downloader.premiumUntil))}
            {const premium = $derived(badgeFor(downloader))}
            {const blockedFor = $derived(countdown(downloader.blockedUntil))}
            {const refillIn = $derived(countdown(downloader.quotaRefillAt))}
            {const cooldownFor = $derived(
                downloader.cooldownUntil &&
                    downloader.cooldownUntil !== downloader.blockedUntil &&
                    downloader.cooldownUntil !== downloader.quotaRefillAt
                    ? countdown(downloader.cooldownUntil)
                    : null
            )}
            {const limitPct = $derived(
                typeof downloader.limitUsed === "number"
                    ? Math.min(100, Math.max(0, downloader.limitUsed * 100))
                    : null
            )}

            <div class="border-border/60 border-b pb-5">
                <div class="flex items-center justify-between gap-3">
                    <h3 class="text-base font-semibold text-neutral-50">
                        {getServiceDisplayName(downloader.store)}
                    </h3>
                    <Badge variant={premium.variant} class={premium.class}>{premium.label}</Badge>
                </div>

                <div class="mt-3 space-y-3">
                    {#if downloader.username || downloader.email}
                        {@render Field({
                            label: "Account",
                            value: downloader.username || downloader.email || "Unknown"
                        })}
                    {/if}

                    {#if blockedFor}
                        <div
                            class="rounded-md bg-red-600/20 p-2 text-xs font-medium text-red-300">
                            {downloader.blockedReason === "quota"
                                ? "Quota exhausted — downloads fall through to the next provider."
                                : "Rate limited — paused."}
                            Back in {blockedFor}
                            {#if localTime(downloader.blockedUntil)}
                                ({localTime(downloader.blockedUntil)})
                            {/if}
                        </div>
                    {/if}

                    {#if limitPct !== null}
                        <div>
                            <div class="flex items-baseline justify-between gap-3">
                                <p class="text-xs font-medium text-neutral-400">
                                    Fair-use limit used
                                </p>
                                <p
                                    class={cn(
                                        "text-sm font-semibold",
                                        limitPct >= 90
                                            ? "text-red-400"
                                            : limitPct >= 70
                                              ? "text-amber-300"
                                              : "text-green-400"
                                    )}>
                                    {limitPct.toFixed(1)}%
                                </p>
                            </div>
                            <div
                                class="mt-1 h-1.5 overflow-hidden rounded-full bg-neutral-700/60"
                                role="progressbar"
                                aria-valuenow={Math.round(limitPct)}
                                aria-valuemin="0"
                                aria-valuemax="100"
                                aria-label="Fair-use limit used">
                                <div
                                    class={cn(
                                        "h-full rounded-full",
                                        limitPct >= 90
                                            ? "bg-red-400"
                                            : limitPct >= 70
                                              ? "bg-amber-300"
                                              : "bg-green-400"
                                    )}
                                    style="width: {limitPct}%"></div>
                            </div>
                            {#if refillIn}
                                <p class="mt-1 text-xs text-neutral-400">
                                    Refills in {refillIn}
                                    {#if localTime(downloader.quotaRefillAt)}
                                        ({localTime(downloader.quotaRefillAt)} local, midnight UTC)
                                    {/if}
                                </p>
                            {/if}
                        </div>
                    {:else if refillIn && !blockedFor}
                        {@render Field({
                            label: "Quota refills in",
                            value: refillIn
                        })}
                    {/if}

                    {#if downloader.budgetState}
                        {@render Field({ label: "Quota budget", value: `${downloader.budgetState}${typeof downloader.estimatedRemainingGb === "number" ? ` · ~${downloader.estimatedRemainingGb} GB left` : ""}${downloader.backgroundAllowed === false ? " · background deferred" : ""}` })}
                    {/if}
                    {#if downloader.subscriptionStatus === "premium" && (downloader.premiumUntil || premiumDaysLeft !== null)}
                        <div class="grid grid-cols-2 gap-3">
                            {#if downloader.premiumUntil}
                                {@render Field({
                                    label: "Expires",
                                    value: formatDate(downloader.premiumUntil) ?? "Unknown"
                                })}
                            {/if}
                            {#if premiumDaysLeft !== null}
                                {@render Field({
                                    label: "Days Left",
                                    value: premiumDaysLeft,
                                    valueClass: cn(
                                        "mt-0.5 text-sm font-semibold",
                                        premiumDaysLeft < 7
                                            ? "text-red-400"
                                            : premiumDaysLeft < 30
                                              ? "text-amber-300"
                                              : "text-green-400"
                                    )
                                })}
                            {/if}
                        </div>
                    {/if}

                    <div class="grid grid-cols-2 gap-3">
                        {#if typeof downloader.points === "number"}
                            {@render Field({
                                label: "Points",
                                value: downloader.points.toLocaleString()
                            })}
                        {/if}
                        {#if downloader.totalDownloadedBytes != null}
                            {@render Field({
                                label: "Downloaded",
                                value: formatBytes(downloader.totalDownloadedBytes)
                            })}
                        {/if}
                        {#if typeof downloader.healthScore === "number"}
                            {@render Field({
                                label: "Health score",
                                value:
                                    downloader.healthScore > 0
                                        ? `+${downloader.healthScore}`
                                        : downloader.healthScore,
                                valueClass: cn(
                                    "mt-0.5 text-sm font-semibold",
                                    downloader.healthScore < 0
                                        ? "text-red-400"
                                        : "text-neutral-100"
                                )
                            })}
                        {/if}
                        {#if downloader.checkedAt && localTime(downloader.checkedAt)}
                            {@render Field({
                                label: "Checked",
                                value: localTime(downloader.checkedAt) ?? "Unknown"
                            })}
                        {/if}
                    </div>

                    {#if cooldownFor}
                        <div
                            class="rounded-md bg-amber-600/20 p-2 text-xs font-medium text-amber-300">
                            Cooldown for {cooldownFor} (until {localTime(
                                downloader.cooldownUntil
                            )})
                        </div>
                    {/if}
                </div>
            </div>
        {/each}
    </div>
</section>
