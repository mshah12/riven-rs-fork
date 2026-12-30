<script lang="ts">
    import { gqlClient } from "#lib/graphql-client.js";
    import { onMount } from "svelte";
    type Counter = { provider: string; kind: string; last24h: number; total: number; lastAt: string | null };
    type LinkHealth = {
        lastRunAt: string | null; lastRunDetail: string | null;
        repaired24h: number; repairedTotal: number;
        deferred24h: number; deferredTotal: number;
    };
    let counters = $state<Counter[]>([]);
    let health = $state<LinkHealth | null>(null);
    let loaded = $state(false);

    const LABELS: Record<string, string> = {
        rate_limit_429: "429 rate limits",
        quota_exhausted: "Quota exhausted",
        dead_data: "Dead-data blacklists",
        verify_dead: "Verify failed (dead)",
        verify_passed: "Verify passed",
        verify_inconclusive: "Verify inconclusive (deferred)",
        link_health_repaired: "Link-health repaired",
        link_health_deferred: "Link-health deferred"
    };
    const KINDS = Object.keys(LABELS);

    function providers(): string[] {
        return [...new Set(counters.map((c) => c.provider))].sort();
    }
    function count(provider: string, kind: string): Counter | undefined {
        return counters.find((c) => c.provider === provider && c.kind === kind);
    }
    function when(iso: string | null): string {
        return iso ? new Date(iso).toLocaleString() : "never";
    }

    onMount(async () => {
        try {
            const r = await gqlClient<{ providerEventCounters: Counter[]; linkHealthStatus: LinkHealth }>(
                `{ providerEventCounters { provider kind last24h total lastAt }
                   linkHealthStatus { lastRunAt lastRunDetail repaired24h repairedTotal deferred24h deferredTotal } }`);
            counters = r.providerEventCounters ?? [];
            health = r.linkHealthStatus ?? null;
        } catch {
            counters = [];
            health = null;
        }
        loaded = true;
    });
</script>

{#if loaded}
    <section class="border-border/60 border-b py-6">
        <h2 class="text-xl font-semibold">Provider events &amp; link health</h2>
        <div class="text-muted-foreground mt-2 text-sm">
            {#if health?.lastRunAt}
                Link-health last run: {when(health.lastRunAt)}
                {#if health.lastRunDetail}· {health.lastRunDetail}{/if}<br />
                Repaired: {health.repaired24h} (24h) · {health.repairedTotal} total ·
                Deferred: {health.deferred24h} (24h) · {health.deferredTotal} total
            {:else}
                Link-health: no run recorded yet — counters start when the
                link-rot backend records its first run.
            {/if}
        </div>
        {#if providers().length > 0}
            <div class="mt-4 grid grid-cols-1 gap-4 md:grid-cols-3">
                {#each providers() as provider (provider)}
                    <div class="border-border/60 rounded-lg border p-4">
                        <div class="font-medium capitalize">{provider}</div>
                        <div class="text-muted-foreground mt-2 text-sm">
                            {#each KINDS as kind (kind)}
                                {@const c = count(provider, kind)}
                                {LABELS[kind]}: {c?.last24h ?? 0} (24h) · {c?.total ?? 0} total<br />
                            {/each}
                        </div>
                    </div>
                {/each}
            </div>
        {:else}
            <div class="text-muted-foreground mt-2 text-sm">
                No provider events recorded yet (429 / quota / dead-data / verify
                counters persist from first occurrence).
            </div>
        {/if}
    </section>
{/if}
