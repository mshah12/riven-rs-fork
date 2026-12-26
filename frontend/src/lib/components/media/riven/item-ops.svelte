<script lang="ts">
    import { gqlClient } from "#lib/graphql-client.js";
    import { retryItems } from "#lib/services/library-mutations.js";
    let { itemId }: { itemId: number } = $props();
    type Event = { id: number | null; at: string; kind: string; title: string; detail: string; provider: string | null; walkId: string | null };
    type Dup = { entryId: number; provider: string | null; resolution: string | null; path: string; isKeeper: boolean; fileSize: number };
    let events = $state<Event[]>([]);
    let dups = $state<Dup[]>([]);
    let message = $state("");
    async function load() {
        try {
            const r = await gqlClient<{ requestTimeline: Event[]; duplicateVersions: Dup[] }>(
                `query($id:Int!){ requestTimeline(itemId:$id){id at kind title detail provider walkId} duplicateVersions(itemId:$id){entryId provider resolution path isKeeper fileSize} }`,
                { id: itemId });
            events = r.requestTimeline ?? []; dups = r.duplicateVersions ?? [];
        } catch { events = []; dups = []; }
    }
    $effect(() => { void itemId; load(); });
    async function dedupe() {
        const r = await gqlClient<{ dedupeIdenticalVersions: number }>(
            `mutation($id:Int!){ dedupeIdenticalVersions(itemId:$id) }`, { id: itemId });
        message = `Removed ${r.dedupeIdenticalVersions} identical cop${r.dedupeIdenticalVersions === 1 ? "y" : "ies"}`;
        await load();
    }
    async function retry() { await retryItems([itemId]); message = "Retry queued"; await load(); }
</script>

<section class="border-border/60 mt-6 rounded-lg border p-4">
    <div class="flex flex-wrap items-center justify-between gap-3">
        <h2 class="text-lg font-semibold">Request timeline</h2>
        <div class="flex gap-2">
            <button class="min-h-11 rounded border px-4 py-2" onclick={retry}>Retry</button>
            {#if dups.length > 0}
                <button class="min-h-11 rounded border px-4 py-2" onclick={dedupe}>Collapse identical copies ({dups.length})</button>
            {/if}
        </div>
    </div>
    {#if message}<p class="mt-2 text-sm">{message}</p>{/if}
    <ol class="mt-4 space-y-3">
        {#each events as e (e.id ?? e.at + e.title + e.detail)}
            <li class="border-border/40 border-l-2 pl-3">
                <div class="font-medium">{e.title}{#if e.provider} <span class="text-muted-foreground text-xs">· {e.provider}</span>{/if} <span class="text-muted-foreground text-xs">{new Date(e.at).toLocaleString()}</span></div>
                <div class="text-muted-foreground text-sm break-words">{e.detail}</div>
            </li>
        {/each}
    </ol>
    {#if dups.length > 0}
        <h3 class="mt-5 font-medium">Duplicate versions</h3>
        <ul class="mt-2 space-y-2 text-sm">
            {#each dups as d (d.entryId)}
                <li class="break-all">{d.isKeeper ? "Keeper" : "Duplicate"} · {d.provider ?? "unknown"} · {d.resolution ?? ""} · {(d.fileSize / 1e9).toFixed(1)} GB · {d.path}</li>
            {/each}
        </ul>
    {/if}
</section>
