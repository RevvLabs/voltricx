---
title: AutoPlay & Recommendations
description: Keep the music going forever with Voltricx's intelligent AutoPlay engine.
---

# AutoPlay & Recommendations

Voltricx's AutoPlay engine automatically queues recommended tracks when the queue runs dry, keeping the music flowing without manual interaction.

## AutoPlay Modes

There are three autoplay modes controlled via `player.autoplay`:

| Mode | Enum | Behavior |
|------|------|----------|
| `partial` | `AutoPlayMode.partial` | *(Default)* Plays through the queue normally; does NOT auto-recommend new tracks |
| `enabled` | `AutoPlayMode.enabled` | Actively fetches recommendations (Spotify, Deezer, YouTube) when the queue is empty |
| `disabled` | `AutoPlayMode.disabled` | Stops completely when the queue is empty |

```python
from voltricx import AutoPlayMode

player.autoplay = AutoPlayMode.enabled    # Full auto-recommendations
player.autoplay = AutoPlayMode.partial    # Manual queue only
player.autoplay = AutoPlayMode.disabled  # No autoplay
```

---

## Setting AutoPlay

```python
@bot.command()
async def autoplay(ctx: commands.Context, mode: str = "partial"):
    player: voltricx.Player = ctx.voice_client
    if not player:
        return await ctx.send("Not connected.")

    try:
        amode = voltricx.AutoPlayMode(mode.lower())
        player.autoplay = amode
        await ctx.send(f"✅ AutoPlay set to **{amode.value}**")
    except ValueError:
        await ctx.send("❌ Invalid mode. Use: `enabled`, `partial`, or `disabled`")
```

---

## How the Recommendation Engine Works

When `autoplay` is `enabled` and the queue is empty, Voltricx:

1. **Plays from the buffer** if `auto_queue` already holds more than `_auto_cutoff` tracks (no search).
2. **Draws 5 seed tracks at random** from the 20 most relevant candidates: the current track, recent
   history (newest first), then upcoming `auto_queue` tracks. Newer tracks are more likely to be
   drawn. A seed rests until 25 newer seeds have been used, so the mix keeps moving.
3. **Builds one query per source** among the seeds and runs them concurrently:

    | Seed source | Query | Requires |
    |-------------|-------|----------|
    | Spotify | `sprec:seed_tracks=ID1,ID2,ID3` | LavaSrc plugin |
    | Deezer | `dzrec:ID` | LavaSrc plugin |
    | YouTube / YouTube Music | `https://www.youtube.com/watch?v=ID&list=RDID` | YouTube source |

4. **Falls back to a text search** (`"title author"`) if those queries return nothing, e.g. for
   SoundCloud seeds or a node without LavaSrc.
5. **Fills `auto_queue`** with up to `_auto_cutoff` tracks (default: 20), taking results from each
   source in turn so no source crowds out the others. Anything still queued, playing, or among the
   last 50 tracks played is skipped.
6. **Plays the next track** from `auto_queue`. Played recommendations are kept in
   `auto_queue.history` (last 100) for de-duplication.
7. **Uses HyperCache as a last resort** if no recommendation was found (see below).

---

## Pre-Populating Recommendations

You can trigger recommendation population immediately when playing a track using the `populate` flag:

```python
await player.play(track, populate=True, max_populate=10)
```

This is useful for warming up the auto_queue **before** the current track ends.

---

## Tuning AutoPlay Behaviour

```python
player._auto_cutoff = 20    # Max tracks held in auto_queue at once
player._auto_weight = 3     # Higher = seeds drawn from further back in history
```

---

## The `auto_queue`

`player.auto_queue` is a separate `Queue` object that holds recommendation tracks. You can inspect or modify it:

```python
# View recommended tracks
for track in player.auto_queue:
    print(f"  Recommended: {track.title}")

# Clear recommendations
player.auto_queue.clear()
```

Recommended tracks have `track.recommended == True`:

```python
if track.recommended:
    print("This track was auto-recommended")
```

---

## HyperCache Integration

When `autoplay = enabled` and the recommendation queries find nothing new, Voltricx plays a random
track from HyperCache L2 instead of going idle. Tracks the listeners just heard are skipped. This means:

- Recently searched tracks keep the music going even when recommendation sources are unavailable
- No extra Lavalink request for this fallback

Enable caching when connecting the Pool:

```python
await voltricx.Pool.connect(
    client=bot,
    nodes=[...],
    cache_config={"capacity": 200, "track_capacity": 2000},
)
```

---

## Full AutoPlay Bot Example

```python
class MusicCog(commands.Cog):
    def __init__(self, bot):
        self.bot = bot

    @commands.Cog.listener()
    async def on_voltricx_track_end(self, player: voltricx.Player, track, reason):
        # Only show a message for naturally finished tracks
        if str(reason) == "finished" and player.home:
            await player.home.send(f"✅ Finished: **{track.title}**")

    @commands.Cog.listener()
    async def on_voltricx_inactive_player(self, player: voltricx.Player):
        if player.home:
            await player.home.send("💤 Queue empty and autoplay exhausted. Leaving.")
        await player.disconnect()

    @commands.command()
    async def play(self, ctx: commands.Context, *, query: str):
        if not ctx.voice_client:
            player = await ctx.author.voice.channel.connect(cls=voltricx.Player)
            player.home = ctx.channel
            player.autoplay = voltricx.AutoPlayMode.enabled  # Enable autoplay
        else:
            player = ctx.voice_client

        results = await voltricx.Pool.fetch_tracks(query)
        if not results:
            return await ctx.send("No results.")

        if isinstance(results, voltricx.Playlist):
            player.queue.put(results)
            await ctx.send(f"📋 Queued playlist **{results.name}**")
        else:
            player.queue.put(results[0])
            await ctx.send(f"➕ Queued **{results[0].title}**")

        if not player.playing:
            await player.play(player.queue.get(), populate=True)
```
