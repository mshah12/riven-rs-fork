<script lang="ts">
    import { gqlClient } from "#lib/graphql-client.js";
    import { onMount } from "svelte";
    type Metric = { provider: string; entries: number; totalGb: number; blacklistedActive: number; blacklistedDeadData: number; blacklistedQuotaEra: number };
    let metrics = $state<Metric[]>([]);
    onMount(async () => {
        try {
            const r = await gqlClient<{ providerMetrics: Metric[] }>(
                `{ providerMetrics { provider entries totalGb blacklistedActive blacklistedDeadData blacklistedQuotaEra } }`);
            metrics = r.providerMetrics ?? [];
        } catch { metrics = []; }
    });
</script>

{#if metrics.length > 0}
    <section class="border-border/60 border-b py-6">
        <h2 class="text-xl font-semibold">Provider metrics</h2>
        <div class="mt-4 grid grid-cols-1 gap-4 md:grid-cols-3">
            {#each metrics as m (m.provider)}
                <div class="border-border/60 rounded-lg border p-4">
                    <div class="font-medium capitalize">{m.provider}</div>
                    <div class="text-muted-foreground mt-2 text-sm">
                        {m.entries.toLocaleString()} entries · {m.totalGb.toFixed(0)} GB<br />
                        Blacklisted active: {m.blacklistedActive.toLocaleString()}<br />
                        Dead data: {m.blacklistedDeadData.toLocaleString()} · Quota-era: {m.blacklistedQuotaEra.toLocaleString()}
                    </div>
                    {#if m.blacklistedActive > 1000}
                        <div class="mt-2 text-sm text-amber-300">Alert: large active blacklist — check quota-era expiry</div>
                    {/if}
                </div>
            {/each}
        </div>
    </section>
{/if}
