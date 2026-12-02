"""Tests for the AutoPlay recommendation engine in Player."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from voltricx.exceptions import LavalinkLoadException
from voltricx.node import Node
from voltricx.player import (
    _AUTO_HISTORY_LIMIT,
    _RNG,
    _SEED_POOL_SIZE,
    _SEEDS_PER_REFILL,
    Player,
)
from voltricx.pool import Pool
from voltricx.typings.common import TrackException
from voltricx.typings.enums import AutoPlayMode, NodeStatus
from voltricx.typings.track import Playable, Playlist, TrackInfo


@pytest.fixture(autouse=True)
def clean_pool():
    Pool._Pool__nodes = {}


def make_player() -> Player:
    node = AsyncMock(spec=Node)
    node.identifier = "N1"
    node.status = NodeStatus.connected
    node._players = {}
    node.client = MagicMock()
    node._update_player = AsyncMock(return_value=None)
    Pool._Pool__nodes["N1"] = node

    channel = MagicMock()
    channel.guild.id = 12345
    return Player(client=MagicMock(), channel=channel, nodes=[node])


def track(ident: str, source: str = "youtube", title: str | None = None) -> Playable:
    info = TrackInfo(
        identifier=ident,
        isSeekable=True,
        author="Author",
        length=180000,
        isStream=False,
        position=0,
        title=title or f"Title {ident}",
        sourceName=source,
    )
    return Playable(encoded=f"enc-{ident}", info=info)


def enabled_player():
    p = make_player()
    p._autoplay = AutoPlayMode.enabled
    p.play = AsyncMock()
    return p


# --- Seeds ---


def test_seed_candidates_order_and_pool_size():
    p = make_player()
    p.queue.history.put([track(f"h{i}") for i in range(30)])
    p.auto_queue.put(track("up"))
    p._current = track("cur")

    ids = [t.identifier for t in p._seed_candidates()]
    assert ids[:3] == ["cur", "h29", "h28"]
    assert len(ids) == _SEED_POOL_SIZE
    assert "up" not in ids  # pool filled by newer history first


def test_pick_seeds_favours_recent_tracks():
    p = make_player()
    p.queue.history.put([track(f"h{i}") for i in range(10)])
    # With equal random draws the weights alone decide: newest first.
    with patch.object(_RNG, "random", return_value=0.5):
        ids = [t.identifier for t in p._pick_seeds(None)]
    assert ids == ["h9", "h8", "h7", "h6", "h5"][:_SEEDS_PER_REFILL]


def test_pick_seeds_rests_cooled_down_seeds_unless_nothing_else():
    p = make_player()
    p.queue.history.put([track("a"), track("b")])
    p._seed_cooldown.append("b")
    assert [t.identifier for t in p._pick_seeds(None)] == ["a"]

    p._seed_cooldown.append("a")
    assert {t.identifier for t in p._pick_seeds(None)} == {"a", "b"}


def test_pick_seeds_populate_track_first_and_unique():
    p = make_player()
    t = track("a")
    p.queue.history.put([t, track("b")])
    ids = [s.identifier for s in p._pick_seeds(t)]
    assert ids[0] == "a"
    assert len(ids) == len(set(ids))


# --- Queries ---


def test_queries_per_source_and_cooldown_recorded():
    p = make_player()
    seeds = [
        track("sp1", "spotify"),
        track("dz1", "deezer"),
        track("sp2", "spotify"),
        track("yt1", "youtube"),
        track("sc1", "soundcloud"),
        track("sp3", "spotify"),
        track("sp4", "spotify"),
    ]
    queries = p._build_recommendation_queries(seeds)
    assert queries == [
        "sprec:seed_tracks=sp1,sp2,sp3",
        "dzrec:dz1",
        "https://www.youtube.com/watch?v=yt1&list=RDyt1",
    ]
    assert set(p._seed_cooldown) == {"sp1", "sp2", "sp3", "dz1", "yt1"}


def test_queries_empty_for_unsupported_sources():
    p = make_player()
    assert p._build_recommendation_queries([track("sc1", "soundcloud")]) == []


# --- Filling the auto-queue ---


@pytest.mark.asyncio
async def test_fill_interleaves_sources():
    p = make_player()
    by_query = {
        "a": [track("a1"), track("a2"), track("a3")],
        "b": [track("b1")],
    }
    with patch.object(Pool, "fetch_tracks", AsyncMock(side_effect=lambda q, node: by_query[q])):
        await p._fill_auto_queue(["a", "b"], fallback=None, limit=10)
    assert [t.identifier for t in p.auto_queue] == ["a1", "b1", "a2", "a3"]


@pytest.mark.asyncio
async def test_fill_runs_queries_concurrently_and_dedupes():
    p = make_player()
    heard = track("heard")
    queued = track("queued")
    p.queue.history.put(heard)
    p.auto_queue.put(queued)

    by_query = {
        "q1": [heard, track("n1"), track("n2")],
        "q2": Playlist(
            info={"name": "Mix", "selectedTrack": -1},
            tracks=[queued, track("n2"), track("n3")],
        ),
    }
    with patch.object(Pool, "fetch_tracks", AsyncMock(side_effect=lambda q, node: by_query[q])):
        added = await p._fill_auto_queue(["q1", "q2"], fallback="text", limit=10)

    assert added == 3
    new_ids = {t.identifier for t in list(p.auto_queue)[1:]}
    assert new_ids == {"n1", "n2", "n3"}
    assert all(t.recommended for t in list(p.auto_queue)[1:])


@pytest.mark.asyncio
async def test_fill_respects_limit():
    p = make_player()
    results = [track(f"n{i}") for i in range(10)]
    with patch.object(Pool, "fetch_tracks", AsyncMock(return_value=results)):
        added = await p._fill_auto_queue(["q"], fallback=None, limit=4)
    assert added == 4
    assert len(p.auto_queue) == 4


@pytest.mark.asyncio
async def test_fill_falls_back_to_text_when_queries_find_nothing():
    p = make_player()
    fetch = AsyncMock(
        side_effect=[
            LavalinkLoadException(  # sprec unsupported on node
                data=TrackException(
                    message="no source", severity="common", cause="x", causeStackTrace=""
                )
            ),
            [],
            [track("txt")],
        ]
    )
    with patch.object(Pool, "fetch_tracks", fetch):
        added = await p._fill_auto_queue(["sprec:x", "dzrec:y"], fallback="Song Artist", limit=5)
    assert added == 1
    assert fetch.call_args_list[-1].args[0] == "Song Artist"


# --- _do_recommendation ---


@pytest.mark.asyncio
async def test_recommendation_plays_from_search_not_cache():
    p = enabled_player()
    p.queue.history.put(track("seed"))
    rec = track("rec")
    with (
        patch.object(Pool, "fetch_tracks", AsyncMock(return_value=[rec])),
        patch.object(Pool, "get_random_cached_track") as cache,
    ):
        await p._do_recommendation()

    p.play.assert_called_once_with(rec, add_history=False)
    cache.assert_not_called()
    assert list(p.auto_queue.history) == [rec]


@pytest.mark.asyncio
async def test_recommendation_cache_skips_already_heard_track():
    p = enabled_player()
    heard = track("heard", source="soundcloud")
    p.queue.history.put(heard)
    with (
        patch.object(Pool, "fetch_tracks", AsyncMock(return_value=[])),
        patch.object(Pool, "get_random_cached_track", return_value=heard),
        patch.object(p, "_start_inactivity_check") as idle,
    ):
        await p._do_recommendation()

    p.play.assert_not_called()
    idle.assert_called_once()


@pytest.mark.asyncio
async def test_populate_fills_without_playing():
    p = enabled_player()
    seed = track("seed")
    with patch.object(Pool, "fetch_tracks", AsyncMock(return_value=[track("a"), track("b")])):
        await p._do_recommendation(populate_track=seed, max_population=1)
    assert len(p.auto_queue) == 1
    p.play.assert_not_called()


@pytest.mark.asyncio
async def test_auto_history_is_bounded():
    p = enabled_player()
    for i in range(_AUTO_HISTORY_LIMIT + 5):
        await p._play_recommended(track(f"t{i}"))
    history = list(p.auto_queue.history)
    assert len(history) == _AUTO_HISTORY_LIMIT
    assert history[-1].identifier == f"t{_AUTO_HISTORY_LIMIT + 4}"
