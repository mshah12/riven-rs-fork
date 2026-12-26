<script lang="ts">
    import { gqlClient } from "#lib/graphql-client.js";
    import { onMount } from "svelte";
    type Item = {
        id: number; title: string; itemType: string; state: string;
        parentTitle: string | null; failedAttempts: number;
        candidates: number; nonBlacklisted: number;
        lastWalkAt: string | null; lastWalkKind: string | null;
        lastWalkDetail: string | null; category: string;
    };
    type Sched = { queue: string; scheduled: number; due: number; stranded: number; active: number; nextDueInSecs: number | null; oldestDueAgeSecs: number | null };
    let items = $state<Item[]>([]);
    let sched = $state<Sched[]>([]);
    let loaded = $state(false);
    const LABELS: Record<string, string> = {
        blocked_quota: "Quota-blocked", blocked_rate_limit: "Rate-limited",
        failed: "Failed", no_candidates: "No candidates",
        all_blacklisted: "All blacklisted", waiting: "Waiting"
    };
    async function load() {
        try {
            const r = await gqlClient<{ queueHealth: Item[] }>(
                `{ queueHealth(limit: 50) { id title itemType state parentTitle failedAttempts candidates nonBlacklisted lastWalkAt lastWalkKind lastWalkDetail category } }`);
            items = r.queueHealth ?? [];
            const s = await gqlClient<{ scheduledQueues: Sched[] }>(
                `{ scheduledQueues { queue scheduled due stranded active nextDueInSecs oldestDueAgeSecs } }`);
            sched = (s.scheduledQueues ?? []).filter((q) => q.scheduled > 0 || q.due > 0 || q.stranded > 0);
        } catch { /* keep last snapshot */ }
        loaded = true;
    }
    onMount(() => { load(); const t = setInterval(load, 60000); return () => clearInterval(t); });
    function count(cat: string) { return items.filter((i) => i.category === cat).length; }
    function when(iso: string | null) { return iso ? new Date(iso).toLocaleString() : "never"; }
</script>

{#if loaded}
    <section class="border-border/60 border-b py-6">
        <h2 class="text-xl font-semibold">Queue health</h2>
        <div class="text-muted-foreground mt-2 text-sm">
            {#each Object.keys(LABELS) as cat (cat)}
                <span class="mr-3">{LABELS[cat]}: {count(cat)}</span>
            {/each}
        </div>
        {#if sched.length > 0}
            <div class="text-muted-foreground mt-1 text-sm">
                {#each sched as q (q.queue)}
                    <span class="mr-3">{q.queue}: scheduled {q.scheduled} · due {q.due} · stranded {q.stranded} · active {q.active}{q.oldestDueAgeSecs !== null ? ` · oldest due ${q.oldestDueAgeSecs}s` : ""}</span>
                {/each}
            </div>
        {/if}
        {#if items.length === 0}
            <div class="text-muted-foreground mt-2 text-sm">No stuck or blocked titles. Attempt history starts at ship date, never backfilled.</div>
        {:else}
            <div class="mt-4 space-y-2">
                {#each items.slice(0, 20) as item (item.id)}
                    <div class="border-border/60 rounded-lg border p-3 text-sm">
                        <span class="font-medium">{item.parentTitle ? `${item.parentTitle} — ` : ""}{item.title}</span>
                        <span class="text-muted-foreground"> · {LABELS[item.category] ?? item.category} · {item.state} · failed {item.failedAttempts} · candidates {item.nonBlacklisted}/{item.candidates}</span>
                        {#if item.lastWalkKind}
                            <div class="text-muted-foreground">{item.lastWalkKind} · {when(item.lastWalkAt)}{item.lastWalkDetail ? ` · ${item.lastWalkDetail}` : ""}</div>
                        {/if}
                    </div>
                {/each}
            </div>
        {/if}
    </section>
{/if}
