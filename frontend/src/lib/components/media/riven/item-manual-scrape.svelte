<script lang="ts">
    import { can } from "#lib/permissions.js";
    import { formatBytes } from "#lib/helpers.js";
    import { refreshAll } from "$app/navigation";
    import { gqlClient } from "#lib/graphql-client.js";
    import { toast } from "svelte-sonner";
    import type { Snippet } from "svelte";
    import * as Dialog from "#lib/components/ui/dialog/index.js";
    import * as DropdownMenu from "#lib/components/ui/dropdown-menu/index.js";
    import ChevronDown from "@lucide/svelte/icons/chevron-down";
    import { Button } from "#lib/components/ui/button/index.js";
    import { Label } from "#lib/components/ui/label/index.js";
    import { Badge } from "#lib/components/ui/badge/index.js";
    import { Input } from "#lib/components/ui/input/index.js";
    import LoaderCircle from "@lucide/svelte/icons/loader-circle";
    import WandSparkles from "@lucide/svelte/icons/wand-sparkles";
    import ChevronLeft from "@lucide/svelte/icons/chevron-left";
    import HardDrive from "@lucide/svelte/icons/hard-drive";
    import Newspaper from "@lucide/svelte/icons/newspaper";
    import Magnet from "@lucide/svelte/icons/magnet";
    import SeasonSelector, { type SeasonInfo } from "./season-selector.svelte";
    import { page } from "$app/state";

    interface Props {
        title: string | null | undefined;
        itemId: string | null;
        externalId: string;
        mediaType: "tv" | "movie";
        variant?: "ghost" | "default" | "link" | "destructive" | "outline" | "secondary";
        size?: "default" | "sm" | "lg" | "icon" | "icon-sm" | "icon-lg";
        class?: string;
        seasons?: SeasonInfo[];
        /** Scopes the whole dialog to one episode: no season picker, every
         * search and download targets exactly this season+episode. */
        episodeNumber?: number | null;
        seasonNumber?: number | null;
        episodeItemId?: number | null;
        seasonItemIds?: Record<number, number>;
        children?: Snippet;
    }

    interface StreamCandidate {
        key: string;
        title: string;
        infoHash: string;
        magnet: string;
        parsedData?: {
            resolution?: string;
            quality?: string;
            audio?: string[];
            languages?: string[];
            seasons?: number[];
        } | null;
        rank?: number | null;
        fileSizeBytes?: number | null;
        isCached: boolean;
        cachedProviders?: string[];
        itemType: "MOVIE" | "SEASON" | "EPISODE";
        seasonNumber?: number | null;
        episodeNumber?: number | null;
    }

    /**
     * Usenet releases carry a synthetic `nzb-` info hash (the same marker the
     * backend uses to route them); everything else is a torrent/debrid hash.
     */
    function providerLabel(store: string) {
        return store === "realdebrid" ? "Real-Debrid" : store === "premiumize" ? "Premiumize" : store === "torbox" ? "TorBox" : store;
    }
    function isUsenet(infoHash: string) {
        return infoHash.startsWith("nzb-");
    }

    function closeDialog() {
        open = false;
    }

    const DISCOVER_STREAMS_MUTATION = `mutation($itemType: MediaItemType!, $title: String!, $imdbId: String, $tmdbId: String, $tvdbId: String, $seasons: [Int!], $episodeNumber: Int, $cachedOnly: Boolean) {
        discoverStreams(itemType: $itemType, title: $title, imdbId: $imdbId, tmdbId: $tmdbId, tvdbId: $tvdbId, seasons: $seasons, episodeNumber: $episodeNumber, cachedOnly: $cachedOnly) {
            key
            title
            infoHash
            magnet
            parsedData
            rank
            fileSizeBytes
            isCached
            cachedProviders
            itemType
            seasonNumber
            episodeNumber
        }
    }`;

    const DOWNLOAD_DISCOVERED_STREAM_MUTATION = `mutation($itemType: MediaItemType!, $title: String!, $imdbId: String, $tmdbId: String, $tvdbId: String, $seasonNumber: Int, $episodeNumber: Int, $seasons: [Int!], $infoHash: String!, $magnet: String!, $parsedData: JSON, $rank: Int, $profileName: String, $force: Boolean) {
        downloadDiscoveredStream(itemType: $itemType, title: $title, imdbId: $imdbId, tmdbId: $tmdbId, tvdbId: $tvdbId, seasonNumber: $seasonNumber, episodeNumber: $episodeNumber, seasons: $seasons, infoHash: $infoHash, magnet: $magnet, parsedData: $parsedData, rank: $rank, profileName: $profileName, force: $force)
    }`;

    const BLACKLISTED_STREAMS_QUERY = `query($itemId: Int!) {
        blacklistedStreams(itemId: $itemId) { mediaItemId streamId infoHash reason provider permanent expiresAt active }
    }`;
    const UNBLACKLIST_MUTATION = `mutation($itemId: Int!, $streamId: Int!) {
        unblacklistStream(itemId: $itemId, streamId: $streamId)
    }`;
    interface BlacklistEntry { mediaItemId: number; streamId: number; infoHash: string; reason: string; provider?: string|null; permanent: boolean; expiresAt?: string|null; active: boolean; }

    let {
        title,
        itemId,
        externalId,
        mediaType,
        variant = "ghost",
        size = "sm",
        seasons = [],
        episodeNumber = null,
        seasonNumber = null,
        episodeItemId = null,
        seasonItemIds = {},
        children,
        ...restProps
    }: Props = $props();

    let open = $state(false);
    let loading = $state(false);
    let error = $state<string | null>(null);
    let selectedSeasons = $state<number[]>([]);
    let cachedOnly = $state(true);
    const ALL_PROVIDERS = ["realdebrid", "premiumize", "torbox"];
    let selectedProviders = $state<string[]>([...ALL_PROVIDERS]);
    let advancedOpen = $state(false);
    let customTmdbId = $state("");
    let customTvdbId = $state("");
    let explicitHash = $state("");
    let profileName = $state("");
    let streams = $state.raw<StreamCandidate[]>([]);
    let downloadingKey = $state<string | null>(null);
    let blacklist = $state.raw<BlacklistEntry[]>([]);

    const isEpisodeMode = $derived(mediaType === "tv" && episodeNumber != null);
    const hasSeasonSelector = $derived(
        mediaType === "tv" && seasons.length > 0 && !isEpisodeMode
    );
    const visibleStreams = $derived(
        streams.filter((stream) => {
            if (cachedOnly && !stream.isCached) return false;
            // Subset selected: only candidates cached on a chosen provider.
            // Uncached / provider-unknown candidates have no provider yet, so
            // they hide until "All providers" is reselected.
            if (selectedProviders.length < ALL_PROVIDERS.length)
                return (stream.cachedProviders ?? []).some((p) => selectedProviders.includes(p));
            return true;
        })
    );
    const providerFilterLabel = $derived(
        selectedProviders.length === ALL_PROVIDERS.length
            ? "All providers"
            : selectedProviders.length === 0
              ? "No providers"
              : selectedProviders.map(providerLabel).join(" + ")
    );
    function toggleProvider(provider: string, checked: boolean) {
        selectedProviders = checked
            ? [...new Set([...selectedProviders, provider])]
            : selectedProviders.filter((p) => p !== provider);
    }
    const resolvedTmdbId = $derived(
        mediaType === "movie" ? (clean(customTmdbId) ?? externalId) : null
    );
    const resolvedTvdbId = $derived(
        mediaType === "tv" ? (clean(customTvdbId) ?? externalId) : null
    );
    const cleanedHash = $derived(
        (() => {
            const trimmed = explicitHash.trim();
            if (!trimmed) return null;
            // Extract hash from a full magnet URI
            const btih = trimmed.match(/urn:btih:([a-fA-F0-9]{40}|[a-zA-Z0-9]{32})/i);
            if (btih) return btih[1].toLowerCase();
            // Accept a bare 40- or 64-char hex hash
            if (/^[0-9a-fA-F]{40}$/.test(trimmed) || /^[0-9a-fA-F]{64}$/.test(trimmed))
                return trimmed.toLowerCase();
            return null;
        })()
    );
    const hadExistingItem = $derived(Boolean(itemId));

    function shortHash(value: string) {
        return value.length > 14 ? `${value.slice(0, 8)}...${value.slice(-6)}` : value;
    }

    function clean(value: string) {
        const trimmed = value.trim();
        return trimmed.length ? trimmed : null;
    }

    function toggleSeason(seasonNumber: number) {
        selectedSeasons = selectedSeasons.includes(seasonNumber)
            ? selectedSeasons.filter((value) => value !== seasonNumber)
            : [...selectedSeasons, seasonNumber].sort((a, b) => a - b);
    }

    function reset() {
        loading = false;
        error = null;
        streams = [];
        blacklist = [];
        downloadingKey = null;
        customTmdbId = "";
        customTvdbId = "";
        explicitHash = "";
        profileName = "";
        advancedOpen = false;
        selectedProviders = [...ALL_PROVIDERS];
        selectedSeasons = seasons
            .filter((season) => season.status !== "Available")
            .map((season) => season.season_number)
            .sort((a, b) => a - b);
    }

    async function submitDownload(
        key: string,
        vars: {
            itemType: "MOVIE" | "SEASON" | "EPISODE";
            seasonNumber: number | null;
            episodeNumber?: number | null;
            seasons?: number[] | null;
            infoHash: string;
            magnet: string;
            parsedData?: StreamCandidate["parsedData"];
            rank?: number | null;
            force?: boolean;
        }
    ) {
        downloadingKey = key;
        error = null;

        try {
            await gqlClient<{ downloadDiscoveredStream: string }>(
                DOWNLOAD_DISCOVERED_STREAM_MUTATION,
                {
                    itemType: vars.itemType,
                    title: title ?? "Unknown",
                    imdbId: null,
                    tmdbId: resolvedTmdbId,
                    tvdbId: resolvedTvdbId,
                    seasonNumber: vars.seasonNumber,
                    episodeNumber: vars.episodeNumber ?? null,
                    seasons: vars.seasons ?? null,
                    infoHash: vars.infoHash,
                    magnet: vars.magnet,
                    parsedData: vars.parsedData ?? null,
                    rank: vars.rank ?? null,
                    profileName: clean(profileName),
                    force: vars.force ?? false
                }
            );

            toast.success(
                hadExistingItem
                    ? "Stream queued for download"
                    : "Item created and stream queued for download"
            );
            open = false;
            await refreshAll();
        } catch (e) {
            error = e instanceof Error ? e.message : "Failed to start download";
            toast.error(error);
        } finally {
            downloadingKey = null;
        }
    }

    async function discoverStreams() {
        loading = true;
        error = null;

        try {
            const data = await gqlClient<{ discoverStreams: StreamCandidate[] }>(
                DISCOVER_STREAMS_MUTATION,
                {
                    itemType: mediaType === "movie" ? "MOVIE" : "SHOW",
                    title: title ?? "Unknown",
                    imdbId: null,
                    tmdbId: resolvedTmdbId,
                    tvdbId: resolvedTvdbId,
                    seasons: hasSeasonSelector
                        ? selectedSeasons
                        : isEpisodeMode && seasonNumber != null
                          ? [seasonNumber]
                          : null,
                    episodeNumber: isEpisodeMode ? episodeNumber : null,
                    cachedOnly
                }
            );

            streams = data.discoverStreams ?? [];
            const targetIds = [...new Set([itemId ? Number(itemId) : NaN, episodeItemId ?? NaN, ...Object.values(seasonItemIds)].filter((n) => Number.isInteger(n) && n > 0))];
            try { const lists = await Promise.all(targetIds.map(async (tid) => (await gqlClient<{blacklistedStreams: BlacklistEntry[]}>(BLACKLISTED_STREAMS_QUERY,{itemId:tid})).blacklistedStreams ?? [])); blacklist = lists.flat().filter(e=>e.active); } catch { blacklist=[]; }
            toast.success(streams.length ? "Streams found" : "No streams found");
        } catch (e) {
            error = e instanceof Error ? e.message : "Failed to discover streams";
            toast.error(error);
        } finally {
            loading = false;
        }
    }

    function targetItemIdFor(stream: StreamCandidate): number | null { if (mediaType === "movie") return itemId ? Number(itemId) : null; if (isEpisodeMode) return episodeItemId; const pack = stream.parsedData?.seasons?.filter(n=>n>0) ?? []; if (pack.length > 1) return itemId ? Number(itemId) : null; const season = pack[0] ?? stream.seasonNumber; return season != null ? (seasonItemIds[season] ?? null) : null; }
    function blacklistFor(stream: StreamCandidate) { const tid = targetItemIdFor(stream); return blacklist.find(e=>e.mediaItemId===tid && e.infoHash.toLowerCase()===stream.infoHash.toLowerCase()); }
    async function unblacklist(entry: BlacklistEntry) { try { await gqlClient(UNBLACKLIST_MUTATION,{itemId:entry.mediaItemId,streamId:entry.streamId}); blacklist=blacklist.filter(e=>!(e.mediaItemId===entry.mediaItemId&&e.streamId===entry.streamId)); toast.success("Stream unblacklisted for this item"); } catch(e) { toast.error(e instanceof Error ? e.message : "Unblacklist failed"); } }
    function downloadStream(stream: StreamCandidate, force=false) {
        // A pack that parses to multiple seasons fills every one it contains;
        // the backend links it to the show rather than a single season. Not
        // relevant in episode mode: every result there is already scoped to
        // the one season+episode the dialog was opened for.
        const packSeasons = isEpisodeMode
            ? []
            : (stream.parsedData?.seasons?.filter((n) => n > 0) ?? []);
        return submitDownload(stream.key, {
            itemType: stream.itemType,
            seasonNumber: stream.seasonNumber ?? null,
            episodeNumber: stream.episodeNumber ?? null,
            seasons: packSeasons.length ? packSeasons : null,
            infoHash: stream.infoHash,
            magnet: stream.magnet,
            parsedData: stream.parsedData,
            rank: stream.rank,
            force
        });
    }

    function downloadExplicitHash() {
        if (!cleanedHash) {
            error = "Enter a valid 40-char info hash or paste a magnet link";
            return;
        }

        if (isEpisodeMode) {
            if (seasonNumber == null) {
                error = "No season number available for this episode";
                toast.error(error);
                return;
            }
            return submitDownload(`manual:${cleanedHash}`, {
                itemType: "EPISODE",
                seasonNumber,
                episodeNumber,
                seasons: null,
                infoHash: cleanedHash,
                magnet: `magnet:?xt=urn:btih:${cleanedHash}`,
                parsedData: null
            });
        }

        if (mediaType === "tv" && selectedSeasons.length === 0) {
            error = "Select at least one season before downloading an explicit hash";
            toast.error(error);
            return;
        }

        return submitDownload(`manual:${cleanedHash}`, {
            itemType: mediaType === "movie" ? "MOVIE" : "SEASON",
            seasonNumber: mediaType === "tv" ? selectedSeasons[0] : null,
            seasons: mediaType === "tv" ? selectedSeasons : null,
            infoHash: cleanedHash,
            magnet: `magnet:?xt=urn:btih:${cleanedHash}`,
            parsedData: null
        });
    }
</script>

{#if can(page.data.permissions, "SCRAPE_ITEMS")}
    <Dialog.Root
        bind:open={
            () => open,
            (next) => {
                // Start every session from a clean slate.
                if (next) reset();
                open = next;
            }
        }>
        <Dialog.Trigger>
            {#snippet child({ props })}
                <Button {variant} {size} {...restProps} {...props}>{@render children?.()}</Button>
            {/snippet}
        </Dialog.Trigger>
        <Dialog.Content
            class="flex max-h-[85vh] w-full flex-col overflow-hidden border-white/10 bg-zinc-950/95 backdrop-blur-xl sm:max-h-[80vh] sm:max-w-4xl">
            <Dialog.Header>
                <Dialog.Title>Manual Scrape</Dialog.Title>
                <Dialog.Description>
                    Find stream candidates first. Nothing downloads until you choose a specific
                    result.
                </Dialog.Description>
            </Dialog.Header>

            {#if error}
                <p
                    class="rounded-md border border-red-500/30 bg-red-500/10 px-3 py-2 text-sm text-red-200">
                    {error}
                </p>
            {/if}

            <div class="min-h-0 flex-1 overflow-y-auto pr-1">
                <div class="space-y-5">
                    <div class="rounded-2xl border border-white/10 bg-white/5 p-4">
                        <div
                            class="flex flex-col gap-4 md:flex-row md:items-start md:justify-between">
                            <div class="space-y-2">
                                <p class="text-base font-semibold text-white">
                                    {title ?? "Unknown item"}
                                </p>
                                <p class="text-xs text-zinc-400">
                                    {mediaType === "movie"
                                        ? "Movie discovery"
                                        : isEpisodeMode
                                          ? `Episode ${episodeNumber} discovery`
                                          : "Season pack discovery"}
                                </p>
                                <button
                                    type="button"
                                    class={`inline-flex w-fit items-center rounded-full border min-h-11 px-3 py-2 text-sm transition ${
                                        cachedOnly
                                            ? "border-emerald-400/40 bg-emerald-500/10 text-emerald-200"
                                            : "border-white/10 bg-transparent text-zinc-400"
                                    }`}
                                    onclick={() => {
                                        cachedOnly = !cachedOnly;
                                    }}>
                                    Cached only {cachedOnly ? "On" : "Off"}
                                </button>
                                <DropdownMenu.Root>
                                    <DropdownMenu.Trigger>
                                        {#snippet child({ props })}
                                            <button type="button" {...props} class="inline-flex w-fit items-center gap-1 rounded-full border min-h-11 px-3 py-2 text-sm transition {selectedProviders.length < ALL_PROVIDERS.length ? 'border-emerald-400/40 bg-emerald-500/10 text-emerald-200' : 'border-white/10 text-zinc-400'}">
                                                {providerFilterLabel}<ChevronDown class="h-4 w-4" />
                                            </button>
                                        {/snippet}
                                    </DropdownMenu.Trigger>
                                    <DropdownMenu.Content align="start">
                                        <DropdownMenu.Item onclick={() => (selectedProviders = [...ALL_PROVIDERS])}>All providers</DropdownMenu.Item>
                                        <DropdownMenu.Separator />
                                        {#each ALL_PROVIDERS as provider (provider)}
                                            <DropdownMenu.CheckboxItem checked={selectedProviders.includes(provider)} onCheckedChange={(checked) => toggleProvider(provider, checked)} closeOnSelect={false}>{providerLabel(provider)}</DropdownMenu.CheckboxItem>
                                        {/each}
                                    </DropdownMenu.Content>
                                </DropdownMenu.Root>
                                <button
                                    type="button"
                                    class="inline-flex w-fit items-center rounded-full border border-white/10 min-h-11 px-3 py-2 text-sm text-zinc-400 transition hover:border-white/20 hover:text-zinc-200"
                                    onclick={() => {
                                        advancedOpen = !advancedOpen;
                                    }}>
                                    Advanced {advancedOpen ? "Hide" : "Show"}
                                </button>
                            </div>
                            <Button
                                onclick={discoverStreams}
                                disabled={loading ||
                                    (hasSeasonSelector && selectedSeasons.length === 0)}>
                                {#if loading}
                                    <LoaderCircle class="mr-2 h-4 w-4 animate-spin" />
                                {:else}
                                    <WandSparkles class="mr-2 h-4 w-4" />
                                {/if}
                                {streams.length ? "Search Again" : "Find Streams"}
                            </Button>
                        </div>

                        {#if hasSeasonSelector}
                            <div class="mt-4 space-y-2">
                                <div class="flex items-center justify-between">
                                    <Label>Seasons</Label>
                                    <button
                                        type="button"
                                        class="text-xs text-zinc-400 transition hover:text-zinc-200 disabled:cursor-not-allowed disabled:opacity-50"
                                        onclick={() => (selectedSeasons = [])}
                                        disabled={selectedSeasons.length === 0}>
                                        Deselect all
                                    </button>
                                </div>
                                <div
                                    class="max-h-56 overflow-y-auto rounded-xl border border-white/10 bg-black/20 p-2">
                                    <SeasonSelector
                                        {seasons}
                                        {selectedSeasons}
                                        onToggle={toggleSeason} />
                                </div>
                            </div>
                        {/if}

                        {#if advancedOpen}
                            <div class="mt-4 grid gap-3 md:grid-cols-2">
                                <div class="space-y-2">
                                    <Label
                                        >{mediaType === "movie"
                                            ? "Custom TMDB ID"
                                            : "Custom TVDB ID"}</Label>
                                    {#if mediaType === "movie"}<Input
                                            bind:value={customTmdbId}
                                            placeholder={externalId} />{:else}<Input
                                            bind:value={customTvdbId}
                                            placeholder={externalId} />{/if}
                                </div>
                                <div class="space-y-2">
                                    <Label>Explicit Stream Hash</Label>
                                    <Input
                                        bind:value={explicitHash}
                                        placeholder="40-char info hash" />
                                </div>
                                <div class="space-y-2">
                                    <Label>Profile</Label>
                                    <Input
                                        bind:value={profileName}
                                        placeholder="e.g. hd, ultra_hd — tag only, replaces the existing copy" />
                                </div>
                            </div>
                        {/if}
                        {#if cleanedHash}
                            <div class="mt-4 flex justify-end">
                                <Button
                                    variant="outline"
                                    onclick={downloadExplicitHash}
                                    disabled={downloadingKey !== null}>
                                    {#if downloadingKey === `manual:${cleanedHash}`}<LoaderCircle
                                            class="mr-2 h-4 w-4 animate-spin" />{/if}
                                    Download Explicit Hash
                                </Button>
                            </div>
                        {/if}
                    </div>

                    <div class="rounded-2xl border border-white/10 bg-white/5 p-4">
                        <div class="mb-4 flex items-center justify-between gap-3">
                            <div>
                                <p class="text-sm font-semibold text-white">Stream Candidates</p>
                                <p class="text-xs text-zinc-400">
                                    Fresh discovery results from the scraper plugins.
                                </p>
                            </div>
                            <Badge variant="outline">{visibleStreams.length} found</Badge>
                        </div>

                        {#if !visibleStreams.length}
                            <div
                                class="rounded-xl border border-dashed border-white/15 px-6 py-12 text-center text-sm text-zinc-400">
                                {#if loading}
                                    <LoaderCircle class="mx-auto mb-3 h-5 w-5 animate-spin" />
                                    Waiting for backend results...
                                {:else if streams.length && cachedOnly}
                                    No streams matched the current filters. Provider filter hides uncached candidates — reselect All providers to see them.
                                {:else}
                                    Click "Find Streams" to start discovery.
                                {/if}
                            </div>
                        {:else}
                            <div
                                class="max-h-[48vh] overflow-y-auto rounded-xl pr-1 sm:max-h-[52vh]">
                                <div class="space-y-3">
                                    {#each visibleStreams as stream (stream.key)}
                                        <div
                                            class="rounded-xl border border-white/10 bg-black/20 p-4">
                                            <div
                                                class="flex flex-col gap-3 md:flex-row md:items-center md:justify-between">
                                                <div class="min-w-0 space-y-2">
                                                    <div class="flex flex-wrap gap-2">
                                                        {#if isUsenet(stream.infoHash)}
                                                            <Badge
                                                                class="border-transparent bg-sky-500/15 text-sky-300">
                                                                <Newspaper class="mr-1 h-3 w-3" />
                                                                Usenet
                                                            </Badge>
                                                        {:else}
                                                            <Badge
                                                                class="border-transparent bg-amber-500/15 text-amber-300">
                                                                <Magnet class="mr-1 h-3 w-3" />
                                                                Torrent
                                                            </Badge>
                                                        {/if}
                                                        {#if stream.seasonNumber != null}
                                                            <Badge variant="outline"
                                                                >Season {stream.seasonNumber}</Badge>
                                                        {/if}
                                                        {#if stream.episodeNumber != null}
                                                            <Badge variant="outline"
                                                                >Episode {stream.episodeNumber}</Badge>
                                                        {/if}
                                                        <Badge
                                                            variant={stream.isCached
                                                                ? "default"
                                                                : "outline"}>
                                                            {stream.isCached
                                                                ? "Cached"
                                                                : "Uncached"}
                                                        </Badge>
                                                        {#each stream.cachedProviders ?? [] as provider (provider)}
                                                            <Badge class="border-transparent bg-emerald-500/15 text-emerald-300">Cached on {providerLabel(provider)}</Badge>
                                                        {/each}
                                                        {#if stream.isCached && !(stream.cachedProviders?.length)}
                                                            <Badge variant="outline">Provider unknown</Badge>
                                                        {/if}
                                                        {#if blacklistFor(stream)}
                                                            <Badge class="border-transparent bg-red-500/15 text-red-300">Blacklisted: {blacklistFor(stream)?.reason}{blacklistFor(stream)?.provider ? ` on ${blacklistFor(stream)?.provider}` : ""}{blacklistFor(stream)?.permanent ? " (permanent)" : blacklistFor(stream)?.expiresAt ? ` until ${blacklistFor(stream)?.expiresAt}` : ""}</Badge>
                                                        {/if}
                                                        <Badge
                                                            >{stream.parsedData?.resolution ??
                                                                "Unknown"}</Badge>
                                                        {#if stream.parsedData?.quality}
                                                            <Badge variant="outline"
                                                                >{stream.parsedData.quality}</Badge>
                                                        {/if}
                                                        {#if stream.rank != null}
                                                            <Badge variant="outline"
                                                                >Rank {stream.rank}</Badge>
                                                        {/if}
                                                    </div>
                                                    <p
                                                        class="text-sm break-all text-zinc-200">
                                                        {stream.title}
                                                    </p>
                                                    <p class="truncate text-xs text-zinc-400">
                                                        {shortHash(stream.infoHash)}
                                                    </p>
                                                </div>
                                                <div
                                                    class="flex flex-wrap gap-2 text-xs text-zinc-400 md:justify-end">
                                                    <span class="inline-flex items-center gap-1">
                                                        <HardDrive class="h-3.5 w-3.5" />
                                                        {stream.fileSizeBytes ? formatBytes(stream.fileSizeBytes) : "Unknown size"}
                                                    </span>
                                                    {#if stream.parsedData?.audio?.length}
                                                        <span
                                                            >{stream.parsedData.audio.join(
                                                                ", "
                                                            )}</span>
                                                    {/if}
                                                    {#if stream.parsedData?.languages?.length}
                                                        <span
                                                            >{stream.parsedData.languages
                                                                .join(", ")
                                                                .toUpperCase()}</span>
                                                    {/if}
                                                </div>
                                            </div>
                                            <div class="mt-3 flex justify-end gap-2">
                                                {#if blacklistFor(stream)}
                                                    <Button size="sm" variant="outline" onclick={() => unblacklist(blacklistFor(stream)!)}>Unblacklist</Button>
                                                    <Button size="sm" variant="destructive" onclick={() => downloadStream(stream, true)} disabled={downloadingKey !== null}>Force Download</Button>
                                                {/if}
                                                <Button
                                                    size="sm"
                                                    onclick={() => downloadStream(stream)}
                                                    disabled={downloadingKey !== null}>
                                                    {#if downloadingKey === stream.key}
                                                        <LoaderCircle
                                                            class="mr-2 h-4 w-4 animate-spin" />
                                                    {/if}
                                                    Download This
                                                </Button>
                                            </div>
                                        </div>
                                    {/each}
                                </div>
                            </div>
                        {/if}
                    </div>
                </div>
            </div>

            <div
                class="mt-5 flex shrink-0 items-center justify-between gap-3 border-t border-white/10 pt-4">
				<Button variant="outline" onclick={closeDialog}>
                    <ChevronLeft class="mr-2 h-4 w-4" />
                    Close
                </Button>
            </div>
        </Dialog.Content>
    </Dialog.Root>
{/if}
