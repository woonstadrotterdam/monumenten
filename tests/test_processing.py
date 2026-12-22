"""Tests for batch processing and API-level retry/split logic."""

import asyncio
import contextlib
import logging
import re
import warnings
from collections import Counter
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import geopandas as gpd
import pandas as pd
import pytest
import shapely
from shapely.geometry import Point, box

from monumenten._api._backoff import (
    MAX_CONSECUTIVE_FAILURES,
    MAX_SPLIT_DEPTH,
    MIN_BATCH_SIZE,
    OUTAGE_PROBE_SECONDS,
)
from monumenten._api._cultureel_erfgoed import (
    _query_rijksmonumenten,
    _query_rijksmonumenten_via_aktes,
)
from monumenten._api._kadaster import (
    _MAX_PER_BAG_REQUEST,
    _WFS_MAX_FEATURES,
    _in_groepen,
    _koppel_beperkingen,
    _punten_voor_query,
    _query_adrespunten,
    _query_beperkingen,
)
from monumenten._api._provincies import (
    DRENTHE,
    ProvincialeMonumentenError,
)
from monumenten._bronfouten import (
    BAG,
    BRK_PB,
    RCE,
    VERWERKING,
    BronFoutError,
    Bronuitval,
    MonumentStatusOnbepaaldWarning,
)
from monumenten._processing import (
    _GRENS_BUFFER_METER,
    _QUERY_BATCH_GROOTTE,
    _bepaal_provinciale_monumenten,
    _get_beschermde_gezichten,
    _get_provinciegrenzen,
    _lege_provinciale_monumenten,
    _bepaal_beschermde_gezichten,
    _bepaal_rijks_en_gemeentelijke_monumenten,
    _akte_nummers_frame,
    _beperkingen_frame,
    _process_batch,
    _query,
    _rce_frame,
    _verzamel_waarden,
)
from monumenten.client import MonumentenClient

pytestmark = pytest.mark.usefixtures("klok")

_RD = "EPSG:28992"


def _make_batch_result(identificaties):
    """Answers of a batch in which the RCE knows every ID as a rijksmonument."""
    return (
        _rce_frame(
            [{"identificatie": i, "rijksmonument_nummer": "1"} for i in identificaties]
        ),
        _beperkingen_frame([]),
    )


@pytest.fixture
def empty_geodataframe():
    return gpd.GeoDataFrame(
        columns=["rijksbeschermd_gezicht_naam", "geometry"],
        geometry="geometry",
        crs=_RD,
    )


@pytest.mark.asyncio
async def test_query_success(empty_geodataframe):
    """_query returns merged result when _process_batch succeeds."""
    ids = ["id1", "id2", "id3"]

    async def mock_process_batch(session, batch, brk_pb_adrespunten, uitval):
        return _make_batch_result(batch)

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch("monumenten._processing._query_adrespunten", return_value={}),
        patch("monumenten._processing._process_batch", side_effect=mock_process_batch),
    ):
        async with aiohttp.ClientSession() as session:
            result, uitval = await _query(session, ids)

    assert uitval.mislukt == {}
    assert len(result) == 3
    assert set(result["identificatie"]) == {"id1", "id2", "id3"}
    assert list(result.columns) == [
        "identificatie",
        "rijksmonument_nummer",
        "rijksmonument_bron",
        "rijksmonument_voorbescherming",
        "rijksbeschermd_gezicht_naam",
        "grondslag_gemeentelijk_monument",
        "akte_gemeentelijk_monument",
        "provinciaal_monument_omschrijving",
    ]


@pytest.mark.asyncio
async def test_query_sorteert_batches_ruimtelijk(empty_geodataframe):
    """Een batch bevat verblijfsobjecten die bij elkaar liggen, ongeacht de invoervolgorde."""
    adrespunten = {
        "rotterdam1": (92000.0, 437000.0),
        "groningen1": (233000.0, 582000.0),
        "rotterdam2": (92100.0, 437100.0),
        "groningen2": (233100.0, 582100.0),
    }
    batches = []

    async def mock_process_batch(session, batch, brk_pb_adrespunten, uitval):
        batches.append(set(batch))
        return _make_batch_result(batch)

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch("monumenten._processing._query_adrespunten", return_value=adrespunten),
        patch("monumenten._processing._process_batch", side_effect=mock_process_batch),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", 2),
        # De punten in Groningen liggen in de bounding box van Drenthe
        patch(
            "monumenten._processing._bepaal_provinciale_monumenten",
            AsyncMock(return_value=_lege_provinciale_monumenten()),
        ),
    ):
        async with aiohttp.ClientSession() as session:
            result, uitval = await _query(session, [*adrespunten, "onbekend"])

    assert {"rotterdam1", "rotterdam2"} in batches
    assert {"groningen1", "groningen2"} in batches
    # Een verblijfsobject zonder adrespunt wordt nog steeds verwerkt
    assert set(result["identificatie"]) == {*adrespunten, "onbekend"}
    assert uitval.zonder_adrespunt == {"onbekend"}
    assert uitval.mislukt == {}


@pytest.mark.asyncio
async def test_query_zonder_adrespunt_niet_bij_uitval_van_de_bag(
    empty_geodataframe, caplog
):
    """Gaf de BAG voor een verblijfsobject geen antwoord, dan is het onbepaald en
    telt het niet als verblijfsobject zonder adrespunt; alleen een verblijfsobject
    dat de BAG niet kent wel."""

    async def mock_adrespunten(session, identificaties, uitval, voortgang=None):
        # Een antwoord voor de andere twee, anders ligt de BAG plat
        uitval.registreer_antwoord(BAG, 2)
        uitval.registreer_fout(BAG, ["bag_fout"], RuntimeError("503"))
        return {"bekend": (92000.0, 437000.0)}

    async def mock_process_batch(session, batch, brk_pb_adrespunten, uitval):
        return _make_batch_result(batch)

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch(
            "monumenten._processing._query_adrespunten", side_effect=mock_adrespunten
        ),
        patch("monumenten._processing._process_batch", side_effect=mock_process_batch),
    ):
        async with aiohttp.ClientSession() as session:
            _, uitval = await _query(session, ["bekend", "onbekend", "bag_fout"])

    assert uitval.zonder_adrespunt == {"onbekend"}
    assert "bag_fout" in uitval.mislukt[BAG]
    # Ook in de log, voor wie warnings niet opvangt
    assert (
        "Voor 1 van 3 verblijfsobjecten heeft de BAG van PDOK geen adrespunt"
        in caplog.text
    )


def _make_cm_response(identificaties=None, fail=False, rijen=None):
    """Return a synchronous context manager mock for session.post(...).

    The RCE answers with rijksmonument 1 for every identificatie, or with ``rijen``.
    """
    resp = MagicMock()
    if fail:
        resp.raise_for_status = MagicMock(side_effect=RuntimeError("transient fail"))
    else:
        resp.raise_for_status = MagicMock()
        resp.json = AsyncMock(
            return_value=[
                {"identificatie": i, "rijksmonument_nummer": "1"}
                for i in (identificaties or [])
            ]
            if rijen is None
            else rijen
        )
    resp.__aenter__ = AsyncMock(return_value=resp)
    resp.__aexit__ = AsyncMock(return_value=None)
    return resp


@pytest.mark.asyncio
async def test_rijksmonumenten_splits_on_failure():
    """_query_rijksmonumenten splits batch on failure and returns combined result."""
    post_calls = []

    def mock_post_side_effect(*args, **kwargs):
        query = kwargs.get("data", {}).get("query", "")
        post_calls.append(query)
        if len(post_calls) == 1:
            return _make_cm_response(fail=True)
        if '"id1"' in query:
            return _make_cm_response(["id1"])
        return _make_cm_response(["id2"])

    session = MagicMock()
    session.post = MagicMock(side_effect=mock_post_side_effect)

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ["id1", "id2"], uitval)

    assert uitval.mislukt == {}
    assert len(post_calls) == 3
    assert len(result) == 2
    assert {r["identificatie"] for r in result} == {"id1", "id2"}


@pytest.mark.asyncio
async def test_rijksmonumenten_via_aktes_terug_naar_de_akte():
    """De RCE legt deel en deelnummer los vast, zonder voorloopnullen: "7" hoort bij
    de akte "HYP4 90000/007". Een akte in een andere vorm gaat niet mee, want zij kan
    geen exacte match geven."""
    queries = []

    def post(*args, **kwargs):
        query = kwargs["data"]["query"]
        queries.append(query)
        rijen = [{"deel": "90000", "deelnummer": "7", "rijksmonument_nummer": "4296"}]
        return _make_cm_response(rijen=rijen)

    session = MagicMock()
    session.post = MagicMock(side_effect=post)

    result = await _query_rijksmonumenten_via_aktes(
        session, ["HYP4 90000/007", "HYP4 90000/123", "HYP4 82963/52"]
    )

    (query,) = queries
    assert '("90000" "7")' in query and '("90000" "123")' in query
    assert "82963" not in query
    assert result == [{"akte": "HYP4 90000/007", "rijksmonument_nummer": "4296"}]


def _bag_response(identificaties):
    """Minimal BAG WFS response: one verblijfsobject per identificatie."""
    return {
        "features": [
            {
                "properties": {"identificatie": identificatie},
                "geometry": {"type": "Point", "coordinates": [nummer, 0.0]},
            }
            for nummer, identificatie in enumerate(identificaties)
        ]
    }


@pytest.mark.asyncio
async def test_adrespunten_bag_failure_splits_on_identificaties():
    """BAG failure → split on identificaties → both halves are retried.

    BAG call 1 (["id1","id2"]) fails → split into ["id1"] and ["id2"].
    BAG is called twice more (once per half).
    """
    queries = []

    async def mock_post_wfs(session, endpoint, query, context):
        queries.append(query)
        if len(queries) == 1:
            raise RuntimeError("BAG transient fail")
        return _bag_response([i for i in ("id1", "id2") if i in query])

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        result = await _query_adrespunten(AsyncMock(), ["id1", "id2"], uitval)

    assert uitval.mislukt == {}
    assert set(result) == {"id1", "id2"}
    assert len(queries) == 3  # 1 failed + 2 per-half successes


@pytest.mark.asyncio
async def test_adrespunten_maximaal_per_request():
    """Meer dan _MAX_PER_BAG_REQUEST identificaties gaan in meerdere requests."""
    identificaties = [
        f"id{nummer:04d}" for nummer in range(2 * _MAX_PER_BAG_REQUEST + 1)
    ]
    aantallen = []

    async def mock_post_wfs(session, endpoint, query, context):
        gevraagd = [i for i in identificaties if i in query]
        aantallen.append(len(gevraagd))
        return _bag_response(gevraagd)

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        result = await _query_adrespunten(AsyncMock(), identificaties, Bronuitval())

    assert set(result) == set(identificaties)
    assert sorted(aantallen) == [1, _MAX_PER_BAG_REQUEST, _MAX_PER_BAG_REQUEST]


@pytest.mark.asyncio
async def test_beperkingen_brk_pb_failure_splits_on_adrespunten():
    """BRK-PB failure → split on adrespunten → both halves are retried.

    BRK-PB call 1 (both adrespunten) fails → split into one adrespunt each.
    BRK-PB is called twice more (once per half).
    """
    call_count = 0

    async def mock_post_wfs(session, endpoint, query, context):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("BRK-PB transient fail")
        return {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        result = await _query_beperkingen(
            AsyncMock(), {"id1": (0.0, 0.0), "id2": (1.0, 0.0)}, uitval
        )

    assert uitval.mislukt == {}
    assert {r["identificatie"] for r in result} == {"id1", "id2"}
    assert call_count == 3  # 1 failed + 2 per-half successes


@pytest.mark.asyncio
async def test_beperkingen_splitst_op_grootste_sprong():
    """Adrespunten die ver uit elkaar liggen gaan niet samen in één request."""
    adrespunten = {
        **{f"rotterdam{n}": (92000.0 + n, 437000.0 + n) for n in range(6)},
        **{f"groningen{n}": (233000.0 + n, 582000.0 + n) for n in range(6)},
    }
    queries = []

    async def mock_post_wfs(session, endpoint, query, context):
        queries.append(query)
        return {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        result = await _query_beperkingen(AsyncMock(), adrespunten, Bronuitval())

    assert {r["identificatie"] for r in result} == set(adrespunten)
    assert len(queries) == 2
    rotterdam, groningen = sorted(queries, key=lambda q: "233000.0" in q)
    assert rotterdam.count("<gml:Point ") == groningen.count("<gml:Point ") == 6
    assert "233000.0" not in rotterdam and "92000.0" not in groningen


@pytest.mark.parametrize(
    "adrespunten",
    [
        {"a": (100.0, 5.0), "b": (200.0, 5.0)},  # horizontaal
        {"a": (5.0, 100.0), "b": (5.0, 200.0), "c": (5.0, 150.0)},  # verticaal
    ],
)
def test_punten_voor_query_hulppunt_bij_lijn(adrespunten):
    """Liggen alle adrespunten op één as-lijn, dan krijgt het request een hulppunt."""
    punten = _punten_voor_query(adrespunten)

    assert punten[:-1] == list(adrespunten.values())
    xs, ys = zip(*punten)
    assert max(xs) > min(xs) and max(ys) > min(ys)


@pytest.mark.parametrize(
    "adrespunten",
    [
        {"a": (5.0, 5.0)},  # één punt werkt al
        {"a": (5.0, 5.0), "b": (5.0, 5.0)},  # zelfde punt
        {"a": (0.0, 0.0), "b": (1.0, 1.0)},  # rechthoek
    ],
)
def test_punten_voor_query_geen_hulppunt(adrespunten):
    """Een los punt of een echte rechthoek krijgt geen hulppunt."""
    assert _punten_voor_query(adrespunten) == list(adrespunten.values())


@pytest.mark.asyncio
async def test_beperkingen_hulppunt_niet_in_uitvoer():
    """Het hulppunt gaat mee in het request maar levert geen rij in de uitvoer."""
    queries = []

    async def mock_post_wfs(session, endpoint, query, context):
        queries.append(query)
        return {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        result = await _query_beperkingen(
            AsyncMock(), {"a": (100.0, 5.0), "b": (200.0, 5.0)}, Bronuitval()
        )

    assert queries[0].count("<gml:Point ") == 3
    assert [r["identificatie"] for r in result] == ["a", "b"]


def test_koppel_beperkingen_alleen_binnen_beperkingsgebied():
    """Alleen het adrespunt binnen het beperkingsgebied krijgt de grondslag."""
    beperking = {
        "type": "Feature",
        "properties": {
            "grondslagCode": "GWA",
            "grondslagOmschrijving": "Gemeentewet: Aanwijzing gemeentelijk monument",
            "gebaseerdOpStuk": "HYP4 12345/001",
        },
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]]],
        },
    }

    result = _koppel_beperkingen(
        {"binnen": (5.0, 5.0), "buiten": (15.0, 5.0)}, [beperking]
    )

    assert result == [
        {
            "identificatie": "binnen",
            "grondslagcode": "GWA",
            "grondslag_gemeentelijk_monument": "Gemeentewet: Aanwijzing gemeentelijk monument",
            "akte": "HYP4 12345/001",
        },
        {
            "identificatie": "buiten",
            "grondslagcode": None,
            "grondslag_gemeentelijk_monument": None,
            "akte": None,
        },
    ]


@pytest.mark.asyncio
async def test_rijksmonumenten_single_id_failure_is_registered():
    """A batch of size 1 that fails cannot split: no rows, and the ID is registered as
    unanswered so it is not mistaken for "no rijksmonument"."""
    session = MagicMock()
    session.post = MagicMock(return_value=_make_cm_response(fail=True))

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ["only_one"], uitval)

    assert result == []
    assert list(uitval.mislukt) == [RCE]
    assert list(uitval.mislukt[RCE]) == ["only_one"]
    assert str(uitval.laatste_fout[RCE]) == "transient fail"


def _beschermde_gezichten(naam, minx, miny, maxx, maxy):
    """GeoDataFrame in RD met één beschermd gezicht als rechthoek."""
    return gpd.GeoDataFrame(
        {"rijksbeschermd_gezicht_naam": [naam]},
        geometry=[shapely.box(minx, miny, maxx, maxy)],
        crs="EPSG:28992",
    )


@pytest.mark.asyncio
async def test_process_batch_zonder_adrespunten_houdt_rce_rijksmonumenten():
    """Zonder adrespunten in de batch blijven de rijksmonumenten van de RCE behouden."""
    with (
        patch(
            "monumenten._processing._query_rijksmonumenten",
            return_value=[{"identificatie": "ligplaats", "rijksmonument_nummer": "1"}],
        ),
        patch("monumenten._processing._query_beperkingen", return_value=[]),
    ):
        rce_df, beperkingen_df = await _process_batch(
            AsyncMock(), ["ligplaats", "onbekend"], {}, Bronuitval()
        )
    rijksmonumenten, gemeentelijk = _bepaal_rijks_en_gemeentelijke_monumenten(
        rce_df, beperkingen_df, _akte_nummers_frame([])
    )

    assert rijksmonumenten.to_dict("records") == [
        {
            "identificatie": "ligplaats",
            "rijksmonument_nummer": "1",
            "rijksmonument_bron": "RCE",
            "rijksmonument_voorbescherming": False,
        }
    ]
    assert gemeentelijk.empty


@pytest.mark.asyncio
async def test_beschermd_gezicht_volgt_uit_het_adrespunt():
    """Het beschermd gezicht volgt alleen uit het adrespunt, niet uit de BRK-PB."""
    gezichten = _bepaal_beschermde_gezichten(
        {"binnen": (5.0, 5.0), "buiten": (15.0, 5.0)},
        _beschermde_gezichten("Gezicht", 0, 0, 10, 10),
    )

    assert gezichten.to_dict("records") == [
        {"identificatie": "binnen", "rijksbeschermd_gezicht_naam": "Gezicht"}
    ]


@pytest.mark.asyncio
async def test_query_bag_faalt_definitief_houdt_rce_rijksmonumenten(
    empty_geodataframe,
):
    """Faalt de BAG definitief voor een verblijfsobject, dan staan de uitkomsten van de
    RCE voor dat verblijfsobject nog in de uitvoer. (Faalt de BAG voor alle
    verblijfsobjecten, dan volgt een BronFoutError.)"""

    async def mock_post_wfs(session, endpoint, query, context):
        if ">id1<" in query:
            raise RuntimeError("BAG onbereikbaar")
        return {"features": []}

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs),
        patch(
            "monumenten._processing._query_rijksmonumenten",
            return_value=[{"identificatie": "id1", "rijksmonument_nummer": "1"}],
        ),
    ):
        result, uitval = await _query(AsyncMock(), ["id1", "id2"])

    assert list(uitval.mislukt[BAG]) == ["id1"]
    assert result[
        ["identificatie", "rijksmonument_nummer", "rijksmonument_bron"]
    ].to_dict("records") == [
        {
            "identificatie": "id1",
            "rijksmonument_nummer": "1",
            "rijksmonument_bron": "RCE",
        }
    ]


@pytest.mark.asyncio
async def test_beperkingen_afgekapt_antwoord_splitst():
    """Een afgekapt BRK-PB antwoord (1.000 features) leidt tot splitsen en nieuwe requests."""
    afgekapt = {
        "features": [
            {
                "type": "Feature",
                "properties": {"grondslagCode": "GWA", "grondslagOmschrijving": ""},
                "geometry": {"type": "Point", "coordinates": [0, 0]},
            }
        ]
        * _WFS_MAX_FEATURES
    }
    queries = []

    async def mock_post_wfs(session, endpoint, query, context):
        queries.append(query)
        return afgekapt if len(queries) == 1 else {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        result = await _query_beperkingen(
            AsyncMock(), {"id1": (0.0, 0.0), "id2": (1.0, 0.0)}, Bronuitval()
        )

    assert {r["identificatie"] for r in result} == {"id1", "id2"}
    assert len(queries) == 3  # 1 afgekapt + 2 per helft
    assert all(q.count("<gml:Point ") == 1 for q in queries[1:])


@pytest.mark.asyncio
async def test_beschermde_gezichten_buiten_nederland_geeft_fout():
    """Levert de RCE geen WGS84 meer, dan volgt een fout in plaats van een lege join."""
    # De cache negeert de session; leeg hem zodat een eerdere test hem niet vult
    await _get_beschermde_gezichten.cache.clear()
    with patch(
        "monumenten._processing._query_beschermde_gezichten",
        return_value=[
            {
                "rijksbeschermd_gezicht_naam": "In RD",
                "gezichtWKT": "POLYGON ((92000 437000, 93000 437000, 93000 438000, 92000 437000))",
            }
        ],
    ):
        with pytest.raises(ValueError, match="buiten Nederland"):
            await _get_beschermde_gezichten(MagicMock())


def test_constants():
    """Batch and split constants match design."""
    assert _QUERY_BATCH_GROOTTE == 500
    assert MIN_BATCH_SIZE == 1
    assert MAX_SPLIT_DEPTH == 10
    assert MAX_CONSECUTIVE_FAILURES == 10
    assert OUTAGE_PROBE_SECONDS == 10


# ---------------------------------------------------------------------------
# A source that gives no answer is not the same as "not a monument"
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rijksmonumenten_partial_failure_registers_only_failed_ids():
    """id1 answers after the split, id2 keeps failing: only id2 is unanswered."""

    def mock_post_side_effect(*args, **kwargs):
        query = kwargs.get("data", {}).get("query", "")
        if '"id2"' in query:
            return _make_cm_response(fail=True)
        return _make_cm_response(["id1"])

    session = MagicMock()
    session.post = MagicMock(side_effect=mock_post_side_effect)

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ["id1", "id2"], uitval)

    assert [r["identificatie"] for r in result] == ["id1"]
    assert list(uitval.mislukt[RCE]) == ["id2"]
    uitval.controleer()  # the RCE answered for id1, so it is not down


@pytest.mark.asyncio
async def test_rijksmonumenten_unexpected_format_is_not_an_empty_answer():
    """A response that is not a list is no answer and must not read as "no rijksmonument"."""
    response = _make_cm_response()
    response.json = AsyncMock(return_value={"error": "boom"})
    session = MagicMock()
    session.post = MagicMock(return_value=response)

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ["only_one"], uitval)

    assert result == []
    assert list(uitval.mislukt[RCE]) == ["only_one"]


@pytest.mark.asyncio
async def test_adrespunten_unknown_id_is_an_answer_not_a_failure():
    """An ID that is not in the BAG gives a valid empty answer: no adrespunt, no failure."""

    async def mock_post_wfs(session, endpoint, query, context):
        return {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        result = await _query_adrespunten(AsyncMock(), ["unknown"], uitval)

    assert result == {}
    assert uitval.mislukt == {}
    uitval.controleer()
    assert uitval.waarschuwing() is None


@pytest.mark.asyncio
async def test_adrespunten_bag_failure_is_registered():
    """The same empty result after a BAG error is a failure. The BAG answered for no ID
    at all, so controleer raises."""

    async def mock_post_wfs(session, endpoint, query, context):
        raise RuntimeError("BAG down")

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        result = await _query_adrespunten(AsyncMock(), ["id1", "id2"], uitval)

    assert result == {}
    assert list(uitval.mislukt) == [BAG]
    with pytest.raises(BronFoutError, match="BAG down") as exc_info:
        uitval.controleer()
    assert exc_info.value.verblijfsobject_ids == {BAG: ["id1", "id2"]}
    assert str(exc_info.value.__cause__) == "BAG down"


@pytest.mark.asyncio
async def test_beperkingen_brk_pb_failure_is_registered_per_verblijfsobject():
    """BRK-PB keeps failing for id2 only: id2 is unanswered by BRK-PB and gets no
    rows; id1 gets its (empty) answer."""

    async def mock_post_wfs(session, endpoint, query, context):
        if "<gml:pos>1.0 0.0</gml:pos>" in query:
            raise RuntimeError("BRK-PB down")
        return {"features": []}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        result = await _query_beperkingen(
            AsyncMock(), {"id1": (0.0, 0.0), "id2": (1.0, 0.0)}, uitval
        )

    assert [(r["identificatie"], r["grondslagcode"]) for r in result] == [
        ("id1", None),
    ]
    assert list(uitval.mislukt) == [BRK_PB]
    uitval.controleer()  # BRK-PB answered for id1, so it is not down
    waarschuwing = uitval.waarschuwing()
    assert isinstance(waarschuwing, MonumentStatusOnbepaaldWarning)
    assert waarschuwing.verblijfsobject_ids == {BRK_PB: ["id2"]}
    assert "id2" in str(waarschuwing)
    assert "BRK-PB down" in str(waarschuwing)


@pytest.mark.asyncio
async def test_query_returns_partial_failure(empty_geodataframe):
    """A source that fails for one batch but answers for another is not down: the
    result comes back together with the IDs that are still unanswered after the
    retry at the end."""

    async def mock_process_batch(session, batch, brk_pb_adrespunten, uitval):
        uitval.registreer_antwoord(RCE, len(batch))
        if "id1" in brk_pb_adrespunten:
            uitval.registreer_fout(BRK_PB, ["id1"], RuntimeError("503"))
            return _make_batch_result([])
        uitval.registreer_antwoord(BRK_PB, len(brk_pb_adrespunten))
        return _make_batch_result(batch)

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch(
            "monumenten._processing._query_adrespunten",
            return_value={"id1": (0.0, 0.0), "id2": (1.0, 1.0)},
        ),
        patch("monumenten._processing._process_batch", side_effect=mock_process_batch),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", 1),
    ):
        async with aiohttp.ClientSession() as session:
            result, uitval = await _query(session, ["id1", "id2"])

    assert list(result["identificatie"]) == ["id2"]
    assert list(uitval.mislukt) == [BRK_PB]
    assert list(uitval.mislukt[BRK_PB]) == ["id1"]


# Client with all three sources mocked ---------------------------------------

_VO_RIJKS = "0599010000000001"  # rijksmonument according to the RCE
_VO_GEEN = "0599010000000002"  # no monument
_VO_GEMEENTE = "0599010000000003"  # gemeentelijk monument in a rijksbeschermd gezicht
_VO_KADASTER_RIJKS = "0599010000000004"  # rijksmonument according to Kadaster only
_VO_ONBEKEND = "0599010000000005"  # not in the BAG
_ALLE = [_VO_RIJKS, _VO_GEEN, _VO_GEMEENTE, _VO_KADASTER_RIJKS, _VO_ONBEKEND]
_ID_KOLOM = "bag_verblijfsobject_id"
_STATUSSEN = [
    "rijksmonument",
    "rijksmonument_voorbescherming",
    "rijksbeschermd_gezicht",
    "gemeentelijk_monument",
]
# Adrespunt (RD) per verblijfsobject in the BAG; the gezicht is the square (0, 0)-(10, 10)
_ADRESPUNT = {
    _VO_RIJKS: (50.0, 50.0),
    _VO_GEEN: (60.0, 60.0),
    _VO_GEMEENTE: (5.0, 5.0),
    _VO_KADASTER_RIJKS: (70.0, 70.0),
}


def _pos(vo_id):
    """The adrespunt of a verblijfsobject as it appears in a BRK-PB query."""
    x, y = _ADRESPUNT[vo_id]
    return f"<gml:pos>{x} {y}</gml:pos>"


def _beperking_feature(vo_id, grondslagcode, grondslag, akte=None):
    """A beperking whose gebied is a small square around the adrespunt."""
    x, y = _ADRESPUNT[vo_id]
    return {
        "type": "Feature",
        "properties": {
            "grondslagCode": grondslagcode,
            "grondslagOmschrijving": grondslag,
            "gebaseerdOpStuk": akte,
        },
        "geometry": {
            "type": "Polygon",
            "coordinates": [
                [
                    [x - 1, y - 1],
                    [x + 1, y - 1],
                    [x + 1, y + 1],
                    [x - 1, y + 1],
                    [x - 1, y - 1],
                ]
            ],
        },
    }


_BEPERKINGEN = {
    _VO_GEMEENTE: _beperking_feature(
        _VO_GEMEENTE, "GWA", "Gemeentewet: Aanwijzing", "HYP4 79572/145"
    ),
    _VO_KADASTER_RIJKS: _beperking_feature(
        _VO_KADASTER_RIJKS, "EWE", "Erfgoedwet: Afschrift", "HYP4 82963/052"
    ),
}
# The RCE registers rijksmonument 4296 with the akte of the EWE above
_RCE_AKTE = {"deel": "82963", "deelnummer": "52", "rijksmonument_nummer": "4296"}


_GEZICHT_MET_KOMMA = "Sint-Geertruid, Moerslag en Bruisterbosch"


@contextlib.contextmanager
def _mocked_sources(rce_down=(), bag_down=(), brk_pb_down=(), rce_aktes_down=False):
    """Yield a client whose sources are mocked for the verblijfsobjecten above.

    A source fails every request that contains one of its ``*_down`` IDs, so after
    splitting exactly those IDs stay unanswered. The collections are read at every
    request: a test can bring a source back by emptying its list. With
    ``rce_aktes_down`` the RCE fails every request for the aktes.
    """

    def rce_post(*args, **kwargs):
        query = kwargs["data"]["query"]
        if any(vo_id in query for vo_id in rce_down):
            return _make_cm_response(fail=True)
        if "kadasterdeel" in query:
            if rce_aktes_down:
                return _make_cm_response(fail=True)
            return _make_cm_response(
                rijen=[_RCE_AKTE] if '("82963" "52")' in query else []
            )
        return _make_cm_response([i for i in (_VO_RIJKS,) if i in query])

    async def kadaster_post(session, endpoint, query, context):
        if "BAG" in context:
            if any(vo_id in query for vo_id in bag_down):
                raise RuntimeError("BAG 503")
            return {
                "features": [
                    {
                        "properties": {"identificatie": vo_id},
                        "geometry": {"type": "Point", "coordinates": list(punt)},
                    }
                    for vo_id, punt in _ADRESPUNT.items()
                    if vo_id in query
                ]
            }
        if any(_pos(vo_id) in query for vo_id in brk_pb_down if vo_id in _ADRESPUNT):
            raise RuntimeError("BRK-PB 503")
        return {
            "features": [
                beperking
                for vo_id, beperking in _BEPERKINGEN.items()
                if _pos(vo_id) in query
            ]
        }

    session = MagicMock()
    session.post = MagicMock(side_effect=rce_post)
    # Een echte naam met een komma: in process_from_list blijft die één naam
    gezichten = gpd.GeoDataFrame(
        {"rijksbeschermd_gezicht_naam": [_GEZICHT_MET_KOMMA]},
        geometry=[box(0, 0, 10, 10)],
        crs=_RD,
    )
    with (
        patch("monumenten._api._kadaster._post_wfs_json", side_effect=kadaster_post),
        patch(
            "monumenten._processing._get_beschermde_gezichten", return_value=gezichten
        ),
    ):
        yield MonumentenClient(session=session)


def _statussen(result, **per_status):
    """Expected status columns, in the order of _ALLE."""
    return pd.DataFrame(per_status, index=result.index, dtype="boolean")[_STATUSSEN]


def _onbepaald(record):
    """The IDs per source of the one MonumentStatusOnbepaaldWarning in the record."""
    (waarschuwing,) = [
        w.message
        for w in record
        if issubclass(w.category, MonumentStatusOnbepaaldWarning)
    ]
    return {bron: sorted(ids) for bron, ids in waarschuwing.verblijfsobject_ids.items()}


@pytest.mark.asyncio
async def test_client_all_sources_answer():
    """Baseline: every status is a nullable boolean without NA, and nothing is warned.
    The ID that is not in the BAG is a valid empty answer and stays False."""
    with _mocked_sources() as client, warnings.catch_warnings():
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    assert list(result[_ID_KOLOM]) == _ALLE
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, False, False, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[False, False, True, False, False],
            rijksmonument_voorbescherming=[False, False, False, False, False],
        ),
    )
    assert list(result["rijksmonument_bron"].fillna("")) == [
        "RCE",
        "",
        "",
        "Kadaster",
        "",
    ]
    # The rijksmonument that only the Kadaster finds gets its number via the akte
    assert list(result["rijksmonument_nummer"].fillna("")) == ["1", "", "", "4296", ""]
    assert result["rijksmonument_url"].iloc[3] == (
        "https://monumentenregister.cultureelerfgoed.nl/monumenten/4296"
    )
    # process_from_df geeft tekst, nooit een lijst; de naam met een komma blijft heel
    assert not result.map(lambda waarde: isinstance(waarde, list)).any().any()
    assert result["rijksbeschermd_gezicht_naam"].iloc[2] == _GEZICHT_MET_KOMMA


@pytest.mark.asyncio
async def test_client_akte_niet_op_te_halen_laat_alleen_het_nummer_leeg(caplog):
    """Zonder nummer via de akte blijft de status gelijk: geen pd.NA en geen
    MonumentStatusOnbepaaldWarning, alleen een leeg nummer en een logregel."""
    with (
        _mocked_sources(rce_aktes_down=True) as client,
        warnings.catch_warnings(),
        caplog.at_level(logging.WARNING),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    kadaster = result.iloc[3]
    assert bool(kadaster["rijksmonument"]) is True
    assert kadaster["rijksmonument_bron"] == "Kadaster"
    assert pd.isna(kadaster["rijksmonument_nummer"])
    assert pd.isna(kadaster["rijksmonument_url"])
    assert [
        r.levelno
        for r in caplog.records
        if r.name == "monumenten.api.cultureel_erfgoed"
    ] == [logging.WARNING]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("down", "bron"), [("rce_down", RCE), ("bag_down", BAG), ("brk_pb_down", BRK_PB)]
)
async def test_client_raises_when_a_source_is_down(down, bron):
    """The incident of 7 October 2026: with a Kadaster source down, a known
    rijksmonument came back as rijksmonument False. Now the call fails."""
    with _mocked_sources(**{down: _ALLE}) as client:
        with pytest.raises(BronFoutError, match=bron) as exc_info:
            await client.process_from_list(_ALLE)

    assert list(exc_info.value.verblijfsobject_ids) == [bron]


@pytest.mark.asyncio
async def test_client_partial_brk_pb_failure_gives_na_and_warning():
    """BRK-PB fails for two IDs. What depends on the beperkingen is NA for those two;
    the rijksmonument the RCE knows stays True, and the rijksbeschermd gezicht only
    needs the adrespunt from the BAG."""
    brk_pb_down = [_VO_RIJKS, _VO_GEMEENTE]
    with _mocked_sources(brk_pb_down=brk_pb_down) as client:
        with pytest.warns(MonumentStatusOnbepaaldWarning, match="BRK-PB 503") as record:
            result = await client.process_from_df(
                pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
            )

    assert _onbepaald(record) == {BRK_PB: sorted(brk_pb_down)}
    # De waarschuwing wijst naar de code van de gebruiker, niet naar de client
    assert {w.filename for w in record} == {__file__}
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, False, pd.NA, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[pd.NA, False, pd.NA, False, False],
            rijksmonument_voorbescherming=[pd.NA, False, pd.NA, False, False],
        ),
    )


@pytest.mark.asyncio
async def test_client_partial_bag_failure_gives_na_and_warning():
    """The BAG fails for two IDs. Without an adrespunt nothing from the Kadaster can
    be determined for them; the rijksmonument the RCE knows stays True."""
    bag_down = [_VO_RIJKS, _VO_GEEN]
    with _mocked_sources(bag_down=bag_down) as client:
        with pytest.warns(MonumentStatusOnbepaaldWarning, match="BAG 503") as record:
            result = await client.process_from_df(
                pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
            )

    assert _onbepaald(record) == {BAG: sorted(bag_down)}
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, pd.NA, False, True, False],
            rijksbeschermd_gezicht=[pd.NA, pd.NA, True, False, False],
            gemeentelijk_monument=[pd.NA, pd.NA, True, False, False],
            rijksmonument_voorbescherming=[pd.NA, pd.NA, False, False, False],
        ),
    )
    # Zonder adrespunt is ook niet te bepalen of het in een provinciaal monument ligt
    pd.testing.assert_series_equal(
        result["provinciaal_monument"],
        pd.Series(
            [pd.NA, pd.NA, False, False, False],
            index=result.index,
            dtype="boolean",
            name="provinciaal_monument",
        ),
    )


@pytest.mark.asyncio
async def test_client_partial_rce_failure_only_affects_rijksmonument():
    """The RCE fails for two IDs. Only rijksmonument is NA, and only where the
    Kadaster does not already say it is one."""
    rce_down = [_VO_GEEN, _VO_KADASTER_RIJKS]
    with _mocked_sources(rce_down=rce_down) as client:
        with pytest.warns(MonumentStatusOnbepaaldWarning) as record:
            result = await client.process_from_df(
                pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
            )

    assert _onbepaald(record) == {RCE: sorted(rce_down)}
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, pd.NA, False, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[False, False, True, False, False],
            rijksmonument_voorbescherming=[False, False, False, False, False],
        ),
    )
    # Het provinciale monument hangt niet van de RCE af
    assert not result["provinciaal_monument"].isna().any()


@pytest.mark.asyncio
async def test_client_partial_failure_from_list():
    """In process_from_list an undetermined status is None; in VERA format the whole
    value is None, because a list would be incomplete."""
    with _mocked_sources(brk_pb_down=[_VO_RIJKS, _VO_GEEN]) as client:
        with pytest.warns(MonumentStatusOnbepaaldWarning):
            result = await client.process_from_list(_ALLE)
        with pytest.warns(MonumentStatusOnbepaaldWarning):
            vera = await client.process_from_list(_ALLE, to_vera=True)

    assert result[_VO_RIJKS]["rijksmonument"] is True
    assert result[_VO_RIJKS]["rijksmonument_bron"] == ["RCE"]
    assert result[_VO_RIJKS]["rijksbeschermd_gezicht"] is False
    assert result[_VO_RIJKS]["gemeentelijk_monument"] is None
    assert result[_VO_RIJKS]["rijksmonument_voorbescherming"] is None
    assert [result[_VO_GEEN][status] for status in _STATUSSEN] == [
        None,
        None,
        False,
        None,
    ]
    assert [result[_VO_GEMEENTE][status] for status in _STATUSSEN] == [
        False,
        False,
        True,
        True,
    ]
    assert result[_VO_GEMEENTE]["akte_gemeentelijk_monument"] == ["HYP4 79572/145"]
    assert result[_VO_GEMEENTE]["rijksbeschermd_gezicht_naam"] == [_GEZICHT_MET_KOMMA]
    assert [result[_VO_ONBEKEND][status] for status in _STATUSSEN] == [
        False,
        False,
        False,
        False,
    ]

    assert vera[_VO_RIJKS] is None
    assert vera[_VO_GEEN] is None
    assert [status["code"] for status in vera[_VO_GEMEENTE]] == ["SGR", "GEM"]
    assert [status["code"] for status in vera[_VO_KADASTER_RIJKS]] == ["RIJ"]
    assert vera[_VO_ONBEKEND] == []


# ---------------------------------------------------------------------------
# A source that is down: stop instead of splitting down to every single ID
# ---------------------------------------------------------------------------


def _ids(aantal):
    return [f"vo{nummer:04d}" for nummer in range(aantal)]


def _ids_in(query):
    return re.findall(r"vo\d{4}", query)


@pytest.mark.asyncio
async def test_rijksmonumenten_stops_splitting_when_rce_is_down():
    """Splitting a full batch down to single IDs would cost 999 failed requests."""
    ids = _ids(_QUERY_BATCH_GROOTTE)
    session = MagicMock()
    session.post = MagicMock(return_value=_make_cm_response(fail=True))

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ids, uitval)

    assert result == []
    assert session.post.call_count == MAX_CONSECUTIVE_FAILURES
    assert sorted(uitval.mislukt[RCE]) == ids
    with pytest.raises(BronFoutError, match="transient fail"):
        uitval.controleer()


@pytest.mark.asyncio
async def test_adrespunten_stops_splitting_when_bag_is_down():
    """The BAG gets MAX_CONSECUTIVE_FAILURES requests, not one per ID and split."""
    ids = _ids(_MAX_PER_BAG_REQUEST)
    post = AsyncMock(side_effect=RuntimeError("BAG 503"))

    with patch("monumenten._api._kadaster._post_wfs_json", post):
        uitval = Bronuitval()
        result = await _query_adrespunten(AsyncMock(), ids, uitval)

    assert result == {}
    assert post.await_count == MAX_CONSECUTIVE_FAILURES
    assert sorted(uitval.mislukt[BAG]) == ids


@pytest.mark.asyncio
async def test_beperkingen_stops_splitting_when_brk_pb_is_down():
    """BRK-PB gets MAX_CONSECUTIVE_FAILURES requests, not one per adrespunt and split.
    No adrespunt gets beperkingen; all are registered as unanswered."""
    ids = _ids(_QUERY_BATCH_GROOTTE)
    adrespunten = {vo_id: (float(nummer), 0.0) for nummer, vo_id in enumerate(ids)}
    post = AsyncMock(side_effect=RuntimeError("BRK-PB 503"))

    with patch("monumenten._api._kadaster._post_wfs_json", post):
        uitval = Bronuitval()
        result = await _query_beperkingen(AsyncMock(), adrespunten, uitval)

    assert post.await_count == MAX_CONSECUTIVE_FAILURES
    assert result == []
    assert sorted(uitval.mislukt[BRK_PB]) == ids


@pytest.mark.asyncio
async def test_rijksmonumenten_keeps_splitting_while_smaller_queries_succeed():
    """What splitting is for: a query that is too heavy. More than
    MAX_CONSECUTIVE_FAILURES requests fail in total, but never in a row."""
    ids = _ids(64)
    mislukt = []

    def mock_post_side_effect(*args, **kwargs):
        bevraagd = _ids_in(kwargs["data"]["query"])
        if len(bevraagd) > 4:
            mislukt.append(len(bevraagd))
            return _make_cm_response(fail=True)
        return _make_cm_response(bevraagd)

    session = MagicMock()
    session.post = MagicMock(side_effect=mock_post_side_effect)

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ids, uitval)

    assert len(mislukt) > MAX_CONSECUTIVE_FAILURES
    assert not uitval.in_storing(RCE)
    assert uitval.mislukt == {}
    assert [r["identificatie"] for r in result] == ids


@pytest.mark.asyncio
async def test_full_batch_can_split_down_to_single_ids_without_being_down():
    """The limit leaves room for the deepest split of one full batch: when only
    single-ID queries succeed, every ID is still answered."""
    ids = _ids(_QUERY_BATCH_GROOTTE)

    def mock_post_side_effect(*args, **kwargs):
        bevraagd = _ids_in(kwargs["data"]["query"])
        return _make_cm_response(bevraagd, fail=len(bevraagd) > 1)

    session = MagicMock()
    session.post = MagicMock(side_effect=mock_post_side_effect)

    uitval = Bronuitval()
    result = await _query_rijksmonumenten(session, ids, uitval)

    assert uitval.mislukt == {}
    assert [r["identificatie"] for r in result] == ids


@contextlib.contextmanager
def _counting_sources(fails, batch_grootte, kadaster_wacht=False, klok=None):
    """Yield a session and a request count per source, for sources that know any ID.

    ``fails(bron, nummer)`` tells whether the request with that number (per source,
    counted from 1) fails. With ``kadaster_wacht`` a Kadaster request gives way to
    other requests before it is answered, as a real request does. With ``klok`` every
    request takes a second. The batches keep the order of the input, so that a test
    can tell which IDs were in which batch.
    """
    requests = Counter()

    def tik():
        if klok is not None:
            klok.nu += 1

    def rce_post(*args, **kwargs):
        requests[RCE] += 1
        tik()
        return _make_cm_response(fail=fails(RCE, requests[RCE]))

    async def kadaster_post(session, endpoint, query, context):
        bron = BAG if "BAG" in context else BRK_PB
        requests[bron] += 1
        tik()
        mislukt = fails(bron, requests[bron])
        if kadaster_wacht:
            await asyncio.sleep(0)
        if mislukt:
            raise RuntimeError(f"{bron} 503")
        if bron == BAG:
            return _bag_response(_ids_in(query))
        return {"features": []}

    session = MagicMock()
    session.post = MagicMock(side_effect=rce_post)
    gezichten = gpd.GeoDataFrame(
        {"rijksbeschermd_gezicht_naam": ["Testgezicht"]},
        geometry=[box(0, 0, 10, 10)],
        crs=_RD,
    )
    with (
        patch("monumenten._api._kadaster._post_wfs_json", side_effect=kadaster_post),
        patch(
            "monumenten._processing._get_beschermde_gezichten", return_value=gezichten
        ),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", batch_grootte),
        patch(
            "monumenten._processing._sorteer_ruimtelijk",
            side_effect=lambda verblijfsobject_ids, adrespunten: verblijfsobject_ids,
        ),
    ):
        yield session, requests


@pytest.mark.asyncio
@pytest.mark.parametrize("bron", [RCE, BAG, BRK_PB])
async def test_query_fails_when_a_source_never_answers(bron, klok):
    """100 batches, every request takes a second, and one source never answers. That
    source gets MAX_CONSECUTIVE_FAILURES requests instead of one per ID and split,
    then a probe request every OUTAGE_PROBE_SECONDS and one before the retry at
    the end. The retry has no use, so the call fails with every ID unanswered."""
    aantal_batches = 100
    ids = _ids(aantal_batches * 16)

    with _counting_sources(
        lambda b, nummer: b == bron, batch_grootte=16, klok=klok
    ) as (session, requests):
        with pytest.raises(BronFoutError, match=bron) as exc_info:
            await _query(session, ids)

    # Eén proefrequest per OUTAGE_PROBE_SECONDS: elke request verzet de klok één seconde
    proefrequests = sum(requests.values()) // OUTAGE_PROBE_SECONDS + 1
    assert (
        MAX_CONSECUTIVE_FAILURES
        < requests[bron]
        <= MAX_CONSECUTIVE_FAILURES + proefrequests + 1
    )
    assert list(exc_info.value.verblijfsobject_ids) == [bron]
    assert sorted(exc_info.value.verblijfsobject_ids[bron]) == ids
    assert str(exc_info.value.__cause__) in {"transient fail", f"{bron} 503"}


@pytest.mark.asyncio
async def test_query_asks_the_other_sources_before_failing_when_bag_is_down():
    """Without the BAG there is no adrespunt, so the BRK-PB is not asked at all. The
    RCE is asked for every batch; the probe request before the retry at the end
    fails, and then the call stops."""
    with _counting_sources(lambda b, nummer: b == BAG, batch_grootte=16) as (
        session,
        requests,
    ):
        with pytest.raises(BronFoutError, match="BAG"):
            await _query(session, _ids(20 * 16))

    assert requests[RCE] == 20
    assert BRK_PB not in requests
    assert MAX_CONSECUTIVE_FAILURES < requests[BAG] <= MAX_CONSECUTIVE_FAILURES + 2


@pytest.mark.asyncio
async def test_query_continues_without_a_source_that_goes_down_halfway():
    """BRK-PB answers for the first two batches and then goes down for good. The call
    still returns: after MAX_CONSECUTIVE_FAILURES failed requests BRK-PB is only
    asked once more, by the probe request at the end. That fails, so nothing is
    retried, and only the IDs BRK-PB did not answer for are reported."""
    ids = _ids(20 * 16)

    with _counting_sources(
        lambda b, nummer: b == BRK_PB and nummer > 2, batch_grootte=16
    ) as (session, requests):
        result, uitval = await _query(session, ids)

    assert requests == {RCE: 20, BAG: 4, BRK_PB: 2 + MAX_CONSECUTIVE_FAILURES + 1}
    assert list(uitval.mislukt) == [BRK_PB]
    assert sorted(uitval.mislukt[BRK_PB]) == ids[2 * 16 :]
    # Geen bron kent een van deze verblijfsobjecten als monument
    assert result.empty
    assert isinstance(uitval.waarschuwing(), MonumentStatusOnbepaaldWarning)


@pytest.mark.asyncio
async def test_query_resumes_when_a_source_recovers():
    """BRK-PB answers for two batches, fails MAX_CONSECUTIVE_FAILURES requests and
    then answers again. The probe request brings BRK-PB back right away, so every
    later batch is answered. Only what was under way while it was down is retried at
    the end, and after that no ID is left open."""
    ids = _ids(20 * 16)

    def fails(bron, nummer):
        return bron == BRK_PB and 2 < nummer <= 2 + MAX_CONSECUTIVE_FAILURES

    with (
        _counting_sources(fails, batch_grootte=16) as (session, requests),
        patch("monumenten._bronfouten.OUTAGE_PROBE_SECONDS", 0),
    ):
        result, uitval = await _query(session, ids)

    assert not uitval.in_storing(BRK_PB)
    assert uitval.mislukt == {}
    assert result.empty
    # De RCE gaf overal antwoord en krijgt in de herkansing niets opnieuw
    assert requests[RCE] == 20
    assert requests[BAG] == 4


@pytest.mark.asyncio
async def test_query_retry_at_the_end_fills_what_a_short_outage_left_open(klok):
    """BRK-PB goes down after two batches and stays down while all other batches
    pass, so it is skipped for every one of them. At the end the call waits for the
    probe request, BRK-PB answers again, and all 18 batches without an answer are
    processed after all."""
    ids = _ids(20 * 16)
    start = klok.nu

    def fails(bron, nummer):
        # Down until the wait for the probe request at the end moves the clock
        return bron == BRK_PB and nummer > 2 and klok.nu == start

    with _counting_sources(fails, batch_grootte=16, kadaster_wacht=True) as (
        session,
        requests,
    ):
        result, uitval = await _query(session, ids)

    assert klok.nu - start == OUTAGE_PROBE_SECONDS
    # Alleen de BRK-PB krijgt de herkansing; de RCE gaf al overal antwoord
    assert requests[RCE] == 20
    assert requests[BAG] == 4
    assert requests[BRK_PB] >= 2 + MAX_CONSECUTIVE_FAILURES + 1 + 18
    assert uitval.mislukt == {}
    assert uitval.waarschuwing() is None
    assert result.empty


@pytest.mark.asyncio
async def test_client_retry_at_the_end_replaces_the_incomplete_answer():
    """BRK-PB fails for two IDs and answers at the retry. The retry replaces what the
    first round knew: the rijksmonument that then only had the RCE as its source now
    has both, in a single row, and nothing is left undetermined."""
    brk_pb_down = [_VO_RIJKS, _VO_KADASTER_RIJKS]
    met_ewe = {_VO_RIJKS: _beperking_feature(_VO_RIJKS, "EWE", "Erfgoedwet: Afschrift")}

    with (
        _mocked_sources(brk_pb_down=brk_pb_down) as client,
        patch.dict(_BEPERKINGEN, met_ewe),
        # BRK-PB comes back while the call waits for the retry
        patch.object(
            Bronuitval,
            "wacht_op_proefrequest",
            AsyncMock(side_effect=brk_pb_down.clear),
        ),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    assert list(result[_ID_KOLOM]) == _ALLE
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, False, False, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[False, False, True, False, False],
            rijksmonument_voorbescherming=[False, False, False, False, False],
        ),
    )
    assert list(result["rijksmonument_bron"].fillna("")) == [
        "RCE, Kadaster",
        "",
        "",
        "Kadaster",
        "",
    ]


@pytest.mark.asyncio
async def test_client_retry_at_the_end_fetches_the_missing_adrespunten():
    """The BAG fails for two IDs and answers at the retry. Their adrespunten are
    fetched after all, so the beperkingen and the rijksbeschermd gezicht that depend
    on them are determined too."""
    bag_down = [_VO_GEMEENTE, _VO_GEEN]

    with (
        _mocked_sources(bag_down=bag_down) as client,
        # The BAG comes back while the call waits for the retry
        patch.object(
            Bronuitval, "wacht_op_proefrequest", AsyncMock(side_effect=bag_down.clear)
        ),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    assert list(result[_ID_KOLOM]) == _ALLE
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, False, False, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[False, False, True, False, False],
            rijksmonument_voorbescherming=[False, False, False, False, False],
        ),
    )


# ---------------------------------------------------------------------------
# Provinciale monumenten: kandidaten via bbox en provinciegrens, daarna sjoin
# ---------------------------------------------------------------------------

# Adrespunten in RD, zoals PDOK ze levert
_ROLDE = Point(239495.0, 556475.0)  # Kerkbrink 7, PM1-0001
_ROLDE_NAAST = Point(239600.0, 556600.0)  # wel in Drenthe, geen monument
_HAARLEM = Point(103800.0, 488600.0)
_LEIDEN = Point(93911.705, 464260.065)  # in de bbox van Noord-Holland, niet erin
_ROTTERDAM = Point(92500.0, 437500.0)

_DRENTSE_GRENS = box(200000, 520000, 270000, 580000)
_NH_GRENS = box(100000, 470000, 150000, 580000)


def _adrespunten(punten):
    """Adrespunten zoals _query_adrespunten ze levert: (x, y) in RD per ID."""
    return {identificatie: (p.x, p.y) for identificatie, p in punten.items()}


def _drenthe_monumenten():
    return gpd.GeoDataFrame(
        {"provinciaal_monument_omschrijving": ["PM1-0001 Dwarshuisboerderij Rolde"]},
        geometry=[_ROLDE.buffer(5)],
        crs="EPSG:28992",
    )


def _nh_monumenten():
    return gpd.GeoDataFrame(
        {"provinciaal_monument_omschrijving": ["Stelling van Amsterdam"]},
        geometry=[_HAARLEM.buffer(5)],
        crs="EPSG:28992",
    )


async def _bepaal(adrespunten, grenzen=None, monumenten=None):
    """Draai _bepaal_provinciale_monumenten met gemockte grenzen en vlakken.

    ``grenzen`` is een dict of een exception; ``monumenten`` per provincienaam een
    GeoDataFrame of een exception. Geeft het resultaat met de onbepaalde ID's per
    provincie, de opgehaalde provincies en de mock van de grenzen.
    """
    uitval = Bronuitval()
    opgehaald = []

    async def get_monumenten(session, provincie):
        opgehaald.append(provincie.naam)
        antwoord = (monumenten or {})[provincie.naam]
        if isinstance(antwoord, BaseException):
            raise antwoord
        return antwoord

    with (
        patch(
            "monumenten._processing._get_provinciegrenzen",
            AsyncMock(
                side_effect=grenzen
                if isinstance(grenzen, BaseException)
                else lambda session: grenzen
            ),
        ) as get_grenzen,
        patch(
            "monumenten._processing._get_provinciale_monumenten",
            side_effect=get_monumenten,
        ),
    ):
        resultaat = await _bepaal_provinciale_monumenten(
            MagicMock(), adrespunten, uitval
        )
    return (resultaat, uitval.mislukt), opgehaald, get_grenzen


_GRENZEN = {"27": _NH_GRENS, "22": _DRENTSE_GRENS}


@pytest.mark.asyncio
async def test_bepaal_provinciaal_alleen_benodigde_provincie():
    """Alleen provincies met een kandidaat worden opgehaald."""
    adrespunten = _adrespunten(
        {"rolde_in": _ROLDE, "rolde_uit": _ROLDE_NAAST, "rotterdam": _ROTTERDAM}
    )
    (result, onbepaald), opgehaald, _ = await _bepaal(
        adrespunten, _GRENZEN, {"Drenthe": _drenthe_monumenten()}
    )

    assert opgehaald == [DRENTHE.naam]
    assert onbepaald == {}
    assert result.to_dict(orient="records") == [
        {
            "identificatie": "rolde_in",
            "provinciaal_monument_omschrijving": "PM1-0001 Dwarshuisboerderij Rolde",
        }
    ]


@pytest.mark.asyncio
async def test_bepaal_provinciaal_buiten_bbox_geen_enkele_request():
    """Buiten de bboxen wordt ook de grens niet opgehaald."""
    (result, onbepaald), opgehaald, get_grenzen = await _bepaal(
        _adrespunten({"rotterdam": _ROTTERDAM}), AssertionError("geen grenzen")
    )

    assert opgehaald == []
    get_grenzen.assert_not_called()
    assert onbepaald == {}
    assert result.empty
    assert list(result.columns) == [
        "identificatie",
        "provinciaal_monument_omschrijving",
    ]


@pytest.mark.asyncio
async def test_bepaal_provinciaal_in_bbox_buiten_grens_geen_download():
    """Leiden ligt in de bbox van Noord-Holland, maar niet binnen de grens: False,
    ook als Noord-Holland plat ligt."""
    (result, onbepaald), opgehaald, _ = await _bepaal(
        _adrespunten({"leiden": _LEIDEN}),
        _GRENZEN,
        {"Noord-Holland": ProvincialeMonumentenError("Noord-Holland plat")},
    )

    assert opgehaald == []
    assert onbepaald == {}
    assert result.empty


@pytest.mark.asyncio
async def test_bepaal_provinciaal_provincie_plat_geeft_onbepaald(caplog):
    """Een kandidaat in een uitgevallen provincie is onbepaald; de andere
    provincie wordt gewoon bepaald."""
    adrespunten = _adrespunten(
        {"haarlem": _HAARLEM, "leiden": _LEIDEN, "rolde": _ROLDE}
    )
    with caplog.at_level(logging.WARNING):
        (result, onbepaald), opgehaald, _ = await _bepaal(
            adrespunten,
            _GRENZEN,
            {
                "Noord-Holland": ProvincialeMonumentenError("Noord-Holland plat"),
                "Drenthe": _drenthe_monumenten(),
            },
        )

    assert sorted(opgehaald) == ["Drenthe", "Noord-Holland"]
    assert onbepaald == {"Noord-Holland": {"haarlem"}}
    assert result["identificatie"].tolist() == ["rolde"]
    assert "Noord-Holland plat" in caplog.text


@pytest.mark.asyncio
async def test_bepaal_provinciaal_grenzen_falen_terugval_op_bbox(caplog):
    """Zonder grenzen is elk punt in de bbox kandidaat, ook Leiden."""
    with caplog.at_level(logging.WARNING):
        (result, onbepaald), opgehaald, _ = await _bepaal(
            _adrespunten({"haarlem": _HAARLEM, "leiden": _LEIDEN}),
            ProvincialeMonumentenError("PDOK plat"),
            {"Noord-Holland": ProvincialeMonumentenError("Noord-Holland plat")},
        )

    assert opgehaald == ["Noord-Holland"]
    assert sorted(onbepaald["Noord-Holland"]) == [
        "haarlem",
        "leiden",
    ]
    assert result.empty
    assert "PDOK plat" in caplog.text


@pytest.mark.asyncio
async def test_bepaal_provinciaal_onverwachte_fout_geeft_onbepaald(caplog):
    """Een fout buiten ProvincialeMonumentenError (zoals een geometrie die
    from_features niet leest) breekt de aanroep niet af."""
    with caplog.at_level(logging.WARNING):
        (result, onbepaald), _, _ = await _bepaal(
            _adrespunten({"haarlem": _HAARLEM, "rolde": _ROLDE}),
            _GRENZEN,
            {
                "Noord-Holland": ValueError("ongeldige geometrie"),
                "Drenthe": _drenthe_monumenten(),
            },
        )

    assert onbepaald == {"Noord-Holland": {"haarlem"}}
    assert "ValueError: ongeldige geometrie" in caplog.text
    assert result["identificatie"].tolist() == ["rolde"]
    # De traceback staat in de log
    assert any(record.exc_info for record in caplog.records)


@pytest.mark.asyncio
async def test_bepaal_provinciaal_onverwachte_fout_grenzen_terugval(caplog):
    """Ook een onverwachte fout bij de grenzen valt terug op de bbox."""
    with caplog.at_level(logging.WARNING):
        (result, onbepaald), opgehaald, _ = await _bepaal(
            _adrespunten({"haarlem": _HAARLEM}),
            TypeError("onverwacht"),
            {"Noord-Holland": _nh_monumenten()},
        )

    assert opgehaald == ["Noord-Holland"]
    assert onbepaald == {}
    assert result["identificatie"].tolist() == ["haarlem"]
    assert "Provinciegrenzen niet op te halen" in caplog.text


@pytest.mark.asyncio
async def test_query_mislukte_batch_bepaalt_provinciaal_monument_wel(
    empty_geodataframe,
):
    """Geeft de RCE geen antwoord voor een batch, dan wordt het provinciale monument
    toch bepaald: de adrespunten zijn er al voor de batches beginnen."""

    async def mislukte_batch(session, batch, brk_pb_adrespunten, uitval):
        if batch == ["rolde"]:
            uitval.registreer_fout(RCE, batch, RuntimeError("RCE onbereikbaar"))
        else:
            uitval.registreer_antwoord(RCE, len(batch))
        return _make_batch_result([])

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch(
            "monumenten._processing._query_adrespunten",
            return_value=_adrespunten({"rolde": _ROLDE}),
        ),
        patch("monumenten._processing._process_batch", side_effect=mislukte_batch),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", 1),
        patch(
            "monumenten._processing._get_provinciegrenzen",
            AsyncMock(return_value=_GRENZEN),
        ),
        patch(
            "monumenten._processing._get_provinciale_monumenten",
            AsyncMock(return_value=_drenthe_monumenten()),
        ),
    ):
        result, uitval = await _query(AsyncMock(), ["rolde", "ander"])

    assert uitval.mislukt == {RCE: {"rolde"}}
    assert result[["identificatie", "provinciaal_monument_omschrijving"]].to_dict(
        "records"
    ) == [
        {
            "identificatie": "rolde",
            "provinciaal_monument_omschrijving": ["PM1-0001 Dwarshuisboerderij Rolde"],
        }
    ]


@pytest.mark.asyncio
async def test_get_provinciegrenzen_buffer():
    """Een punt 50 m buiten de grens is kandidaat, een punt op 150 m niet."""
    grens = box(100000, 470000, 150000, 580000)
    with patch(
        "monumenten._processing._query_provinciegrenzen",
        AsyncMock(return_value={"27": grens, "22": _DRENTSE_GRENS}),
    ):
        # Zonder de cache, zodat andere tests er geen last van hebben
        gebieden = await _get_provinciegrenzen.__wrapped__(MagicMock())

    assert _GRENS_BUFFER_METER == 100
    assert gebieden["27"].contains(Point(99950, 500000))
    assert not gebieden["27"].contains(Point(99850, 500000))


@pytest.mark.asyncio
async def test_query_provinciaal_samen_met_rijks_en_gemeentelijk():
    """Een provinciaal monument op een ID met ook een rijks- en gemeentelijke
    status geeft één rij met alle drie; een ID met alleen een provinciaal monument
    krijgt een eigen rij. Twee gemeentelijke aktes op één ID komen gesorteerd in
    één waarde."""
    adrespunten = {
        "rolde_alles": (_ROLDE.x, _ROLDE.y),
        "rolde_provinciaal": (_ROLDE.x + 1, _ROLDE.y + 1),
    }
    beperkingen = [
        _beperking("rolde_alles", "GWA", "Gemeentewet", "HYP4 79575/052"),
        _beperking("rolde_alles", "GWA", "Gemeentewet", "HYP4 79572/145"),
    ]
    drenthe_df = gpd.GeoDataFrame(
        {"provinciaal_monument_omschrijving": ["PM1-0001 Dwarshuisboerderij Rolde"]},
        geometry=[_ROLDE.buffer(5)],
        crs="EPSG:28992",
    )
    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=gpd.GeoDataFrame(
                columns=["rijksbeschermd_gezicht_naam", "geometry"]
            ),
        ),
        patch(
            "monumenten._processing._query_rijksmonumenten",
            AsyncMock(
                return_value=[
                    {"identificatie": "rolde_alles", "rijksmonument_nummer": "12345"}
                ]
            ),
        ),
        patch(
            "monumenten._processing._query_adrespunten",
            AsyncMock(return_value=adrespunten),
        ),
        patch(
            "monumenten._processing._query_beperkingen",
            AsyncMock(return_value=beperkingen),
        ),
        patch(
            "monumenten._processing._get_provinciegrenzen",
            AsyncMock(return_value=_GRENZEN),
        ),
        patch(
            "monumenten._processing._get_provinciale_monumenten",
            AsyncMock(return_value=drenthe_df),
        ),
    ):
        async with aiohttp.ClientSession() as session:
            result, uitval = await _query(session, ["rolde_alles", "rolde_provinciaal"])

    assert uitval.mislukt == {}
    assert sorted(result["identificatie"]) == ["rolde_alles", "rolde_provinciaal"]
    alles = _rij(result, "rolde_alles")
    assert alles["rijksmonument_nummer"] == "12345"
    assert alles["rijksmonument_bron"] == "RCE"
    assert alles["grondslag_gemeentelijk_monument"] == "Gemeentewet"
    assert alles["akte_gemeentelijk_monument"] == ["HYP4 79572/145", "HYP4 79575/052"]
    assert alles["provinciaal_monument_omschrijving"] == [
        "PM1-0001 Dwarshuisboerderij Rolde"
    ]
    alleen = _rij(result, "rolde_provinciaal")
    assert pd.isna(alleen["rijksmonument_nummer"])
    assert pd.isna(alleen["grondslag_gemeentelijk_monument"])
    assert alleen["provinciaal_monument_omschrijving"] == [
        "PM1-0001 Dwarshuisboerderij Rolde"
    ]


# ---------------------------------------------------------------------------
# Grondslagcodes: EWE = rijksmonument, EWD = voorbescherming (geen rijksmonument)
# ---------------------------------------------------------------------------


def _beperking(identificatie, grondslagcode=None, grondslag=None, akte=None):
    return {
        "identificatie": identificatie,
        "grondslagcode": grondslagcode,
        "grondslag_gemeentelijk_monument": grondslag,
        "akte": akte,
    }


_EWD_GRONDSLAG = (
    "Erfgoedwet: Toezending ontwerpbesluit aanwijzing rijksmonument "
    "door minister OCW (voorbescherming)"
)
_EWE_GRONDSLAG = (
    "Erfgoedwet: Afschrift inschrijving monument of archeologisch monument "
    "in rijksmonumentenregister door minister OCW"
)


def _leid_af(rijksmonumenten, beperkingen, nummers_per_akte=()):
    """De rijks- en gemeentelijke monumenten uit de antwoorden van RCE en BRK-PB, en
    de monumentnummers die de RCE bij de aktes vond, als (akte, nummer)."""
    return _bepaal_rijks_en_gemeentelijke_monumenten(
        _rce_frame(rijksmonumenten),
        _beperkingen_frame(beperkingen),
        _akte_nummers_frame(
            [
                {"akte": akte, "rijksmonument_nummer": nummer}
                for akte, nummer in nummers_per_akte
            ]
        ),
    )


def _rij(rm_df, identificatie):
    rows = rm_df[rm_df["identificatie"] == identificatie]
    assert len(rows) == 1, (
        f"verwacht precies 1 rij voor {identificatie}, kreeg {len(rows)}"
    )
    return rows.iloc[0]


@pytest.mark.asyncio
async def test_process_batch_ewd_is_geen_rijksmonument(empty_geodataframe):
    """EWD (voorbescherming) zet alleen rijksmonument_voorbescherming, geen bron."""
    rm_df, gm_df = _leid_af(
        rijksmonumenten=[],
        beperkingen=[_beperking("vo_ewd", "EWD", _EWD_GRONDSLAG)],
    )

    assert list(rm_df.columns) == [
        "identificatie",
        "rijksmonument_nummer",
        "rijksmonument_bron",
        "rijksmonument_voorbescherming",
    ]
    row = _rij(rm_df, "vo_ewd")
    assert pd.isna(row["rijksmonument_nummer"])
    assert pd.isna(row["rijksmonument_bron"])
    assert bool(row["rijksmonument_voorbescherming"]) is True
    # EWD is ook geen gemeentelijk monument
    assert gm_df.empty


@pytest.mark.asyncio
async def test_process_batch_ewe_is_rijksmonument_zonder_voorbescherming(
    empty_geodataframe,
):
    rm_df, _ = _leid_af(
        rijksmonumenten=[],
        beperkingen=[_beperking("vo_ewe", "EWE", _EWE_GRONDSLAG)],
    )

    row = _rij(rm_df, "vo_ewe")
    assert row["rijksmonument_bron"] == "Kadaster"
    assert bool(row["rijksmonument_voorbescherming"]) is False


@pytest.mark.asyncio
async def test_process_batch_ewe_en_ewd_op_zelfde_verblijfsobject(empty_geodataframe):
    """EWE + EWD: één rij, bron Kadaster én voorbescherming True."""
    rm_df, _ = _leid_af(
        rijksmonumenten=[],
        beperkingen=[
            _beperking("vo_beide", "EWE", _EWE_GRONDSLAG),
            _beperking("vo_beide", "EWD", _EWD_GRONDSLAG),
        ],
    )

    row = _rij(rm_df, "vo_beide")
    assert row["rijksmonument_bron"] == "Kadaster"
    assert bool(row["rijksmonument_voorbescherming"]) is True


@pytest.mark.asyncio
async def test_process_batch_rce_en_ewd(empty_geodataframe):
    """RCE-nummer + EWD: bron is alleen RCE (EWD telt niet als Kadaster-bron)."""
    rm_df, _ = _leid_af(
        rijksmonumenten=[{"identificatie": "vo_rce", "rijksmonument_nummer": "12345"}],
        beperkingen=[_beperking("vo_rce", "EWD", _EWD_GRONDSLAG)],
    )

    row = _rij(rm_df, "vo_rce")
    assert row["rijksmonument_nummer"] == "12345"
    assert row["rijksmonument_bron"] == "RCE"
    assert bool(row["rijksmonument_voorbescherming"]) is True


@pytest.mark.asyncio
async def test_process_batch_rce_en_ewe(empty_geodataframe):
    rm_df, _ = _leid_af(
        rijksmonumenten=[{"identificatie": "vo_rce", "rijksmonument_nummer": "12345"}],
        beperkingen=[_beperking("vo_rce", "EWE", _EWE_GRONDSLAG)],
    )

    row = _rij(rm_df, "vo_rce")
    assert row["rijksmonument_bron"] == "RCE, Kadaster"
    assert bool(row["rijksmonument_voorbescherming"]) is False


@pytest.mark.asyncio
async def test_process_batch_zonder_beperking(empty_geodataframe):
    """Verblijfsobject zonder beperking komt niet in rijksmonumenten_df."""
    rm_df, gm_df = _leid_af(
        rijksmonumenten=[],
        beperkingen=[_beperking("vo_leeg")],
    )

    assert rm_df.empty
    assert gm_df.empty


@pytest.mark.asyncio
async def test_process_batch_geen_bron_is_none(empty_geodataframe):
    """Een rij zonder RCE-nummer en zonder EWE krijgt None als bron, geen "".

    De client leidt rijksmonument af uit een gevulde bron (notna), dus een lege
    string zou zo'n rij ten onrechte als rijksmonument laten tellen.
    """
    rm_df, _ = _leid_af(
        rijksmonumenten=[{"identificatie": "vo_rce", "rijksmonument_nummer": None}],
        beperkingen=[_beperking("vo_rce")],
    )

    row = _rij(rm_df, "vo_rce")
    assert pd.isna(row["rijksmonument_bron"])


# ---------------------------------------------------------------------------
# Rijksmonumentnummer via de akte (#69)
# ---------------------------------------------------------------------------

# Rijksmonument 4296 (Prinsengracht 263): kadasterdeel 82963, kadasterdeelnummer 52
_AKTE_4296 = "HYP4 82963/052"
_AKTE_ANDER = "HYP4 82977/065"


def test_rce_nummer_gaat_voor_op_de_akte():
    """Noemt de RCE het verblijfsobject zelf, dan telt haar nummer, ook als de akte
    van de beperking bij een ander monument hoort."""
    rm_df, _ = _leid_af(
        rijksmonumenten=[{"identificatie": "vo", "rijksmonument_nummer": "12345"}],
        beperkingen=[_beperking("vo", "EWE", _EWE_GRONDSLAG, _AKTE_4296)],
        nummers_per_akte=[(_AKTE_4296, "4296")],
    )

    row = _rij(rm_df, "vo")
    assert row["rijksmonument_nummer"] == "12345"
    assert row["rijksmonument_bron"] == "RCE, Kadaster"


@pytest.mark.parametrize(
    ("aktes", "nummers_per_akte"),
    [
        pytest.param(
            [_AKTE_4296, _AKTE_ANDER],
            [(_AKTE_4296, "4296"), (_AKTE_ANDER, "5905")],
            id="twee aktes, twee monumenten",
        ),
        pytest.param(
            [_AKTE_4296],
            [(_AKTE_4296, "4296"), (_AKTE_4296, "4297")],
            id="een akte, twee monumenten",
        ),
        pytest.param(
            [_AKTE_4296, _AKTE_ANDER],
            [(_AKTE_4296, "4296")],
            id="tweede akte niet bij de RCE",
        ),
    ],
)
def test_akte_zonder_eenduidig_nummer_laat_nummer_leeg(aktes, nummers_per_akte):
    """Alleen een eenduidig nummer telt. Bij twijfel blijft het nummer leeg; het
    verblijfsobject blijft een rijksmonument met bron Kadaster."""
    rm_df, _ = _leid_af(
        rijksmonumenten=[],
        beperkingen=[_beperking("vo", "EWE", _EWE_GRONDSLAG, akte) for akte in aktes],
        nummers_per_akte=nummers_per_akte,
    )

    rows = rm_df[rm_df["identificatie"] == "vo"].drop_duplicates()
    assert len(rows) == 1
    assert pd.isna(rows.iloc[0]["rijksmonument_nummer"])
    assert rows.iloc[0]["rijksmonument_bron"] == "Kadaster"


def test_akte_van_voorbescherming_telt_niet_mee():
    """Ligt een verblijfsobject ook onder een voorbescherming (EWD), dan telt die
    akte niet: zij hoort niet bij een rijksmonument, en zou het nummer van het
    rijksmonument (EWE) anders leeg maken."""
    rm_df, _ = _leid_af(
        rijksmonumenten=[],
        beperkingen=[
            _beperking("vo", "EWE", _EWE_GRONDSLAG, _AKTE_4296),
            _beperking("vo", "EWD", _EWD_GRONDSLAG, _AKTE_ANDER),
        ],
        nummers_per_akte=[(_AKTE_4296, "4296")],
    )

    row = _rij(rm_df, "vo")
    assert row["rijksmonument_nummer"] == "4296"
    assert bool(row["rijksmonument_voorbescherming"]) is True


@contextlib.contextmanager
def _batch_faalt(faalt, eenmalig=False):
    """Laat _process_batch onverwacht falen voor elke batch met een ID uit ``faalt``.

    Elke batch bevat één verblijfsobject. Met ``eenmalig`` faalt elk ID maar één keer,
    zoals bij een fout die in de herkansing niet terugkomt. Geeft de batches waarmee
    _process_batch werd aangeroepen.
    """
    echte_process_batch = _process_batch
    aanroepen = []

    async def process_batch(session, rce_ids, brk_pb_adrespunten, uitval):
        batch = sorted({*rce_ids, *brk_pb_adrespunten})
        aanroepen.append(batch)
        if any(i in faalt for i in batch):
            if eenmalig:
                faalt.difference_update(batch)
            raise ValueError("onverwachte data")
        return await echte_process_batch(session, rce_ids, brk_pb_adrespunten, uitval)

    with (
        patch("monumenten._processing._process_batch", side_effect=process_batch),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", 1),
    ):
        yield aanroepen


@pytest.mark.asyncio
async def test_client_onverwachte_batchfout_maakt_alleen_die_batch_onbepaald(caplog):
    """Een onverwachte fout in één batch breekt de aanroep niet af. De statussen uit
    de RCE en de BRK-PB van die batch zijn pd.NA; het beschermd gezicht en het
    provinciaal monument worden na de batches uit de adrespunten bepaald en blijven
    bepaald. De batch krijgt één herkansing."""
    with (
        _mocked_sources() as client,
        _batch_faalt({_VO_GEMEENTE}) as aanroepen,
        caplog.at_level(logging.WARNING),
    ):
        with pytest.warns(
            MonumentStatusOnbepaaldWarning, match="ValueError: onverwachte data"
        ) as record:
            result = await client.process_from_df(
                pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
            )

    assert _onbepaald(record) == {VERWERKING: [_VO_GEMEENTE]}
    assert aanroepen.count([_VO_GEMEENTE]) == 2
    pd.testing.assert_frame_equal(
        result[_STATUSSEN],
        _statussen(
            result,
            rijksmonument=[True, False, pd.NA, True, False],
            rijksbeschermd_gezicht=[False, False, True, False, False],
            gemeentelijk_monument=[False, False, pd.NA, False, False],
            rijksmonument_voorbescherming=[False, False, pd.NA, False, False],
        ),
    )
    assert not result["provinciaal_monument"].isna().any()
    # De traceback één keer, ook al faalde de batch ook in de herkansing
    assert sum(bool(record.exc_info) for record in caplog.records) == 1


@pytest.mark.asyncio
async def test_client_onverwachte_batchfout_herstelt_in_herkansing():
    """Komt de fout in de herkansing niet terug, dan is alles bepaald en volgt er
    geen waarschuwing."""
    with (
        _mocked_sources() as client,
        _batch_faalt({_VO_GEMEENTE}, eenmalig=True),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    assert not result[_STATUSSEN].isna().any().any()
    assert bool(result.loc[2, "gemeentelijk_monument"]) is True


@pytest.mark.asyncio
async def test_client_weigert_dataframe_met_uitvoerkolom():
    """Een DataFrame die al een kolom heeft die process_from_df toevoegt (zoals een
    eerder resultaat) geeft een duidelijke fout, voordat een bron wordt bevraagd."""
    df = pd.DataFrame({_ID_KOLOM: _ALLE, "rijksmonument_nummer": "1"})
    with _mocked_sources() as client:
        with pytest.raises(ValueError, match="rijksmonument_nummer"):
            await client.process_from_df(df, _ID_KOLOM)


def test_verzamel_waarden_slaat_lege_waarden_over():
    """Een lege naam (NaN, None of lege tekst) telt niet mee; een verblijfsobject met
    alleen lege namen krijgt geen rij, en dus pd.NA na de merge."""
    df = pd.DataFrame(
        {
            "identificatie": ["a", "a", "a", "b", "b", "c"],
            "naam": ["x", None, "y", float("nan"), "", "z"],
        }
    )
    samen = _verzamel_waarden(df, "naam")
    assert samen.to_dict("records") == [
        {"identificatie": "a", "naam": ["x", "y"]},
        {"identificatie": "c", "naam": ["z"]},
    ]


def test_in_groepen():
    assert _in_groepen([], 2) == []
    assert _in_groepen([1, 2, 3, 4, 5], 2) == [[1, 2], [3, 4], [5]]
    assert _in_groepen([1, 2], 5) == [[1, 2]]


@pytest.mark.asyncio
async def test_client_geen_enkele_batch_lukt_geeft_oorspronkelijke_fout():
    """Mislukt elke batch, dan is het geen uitval maar een programmeerfout: die
    bereikt de aanroeper, in plaats van een resultaat met alleen pd.NA."""
    with _mocked_sources() as client, _batch_faalt(set(_ALLE)):
        with pytest.raises(ValueError, match="onverwachte data"):
            await client.process_from_list(_ALLE)


@pytest.mark.asyncio
async def test_query_adrespunt_uit_herkansing_telt_mee_voor_provinciaal(
    empty_geodataframe,
):
    """Geeft de BAG het adrespunt pas in de herkansing, dan wordt het provinciale
    monument daarmee bepaald: de provinciale stap volgt na de herkansing."""
    bag_aanroepen = []

    async def query_adrespunten(session, ids, uitval, voortgang=None):
        bag_aanroepen.append(list(ids))
        if len(bag_aanroepen) == 1:
            uitval.registreer_fout(BAG, ["rolde"], RuntimeError("BAG 503"))
            uitval.registreer_antwoord(BAG, len(ids) - 1)
            return {}
        uitval.registreer_antwoord(BAG, len(ids))
        return _adrespunten({"rolde": _ROLDE})

    with (
        patch(
            "monumenten._processing._get_beschermde_gezichten",
            return_value=empty_geodataframe,
        ),
        patch(
            "monumenten._processing._query_adrespunten",
            side_effect=query_adrespunten,
        ),
        patch(
            "monumenten._processing._process_batch",
            AsyncMock(return_value=_make_batch_result([])),
        ),
        patch(
            "monumenten._processing._get_provinciegrenzen",
            AsyncMock(return_value=_GRENZEN),
        ),
        patch(
            "monumenten._processing._get_provinciale_monumenten",
            AsyncMock(return_value=_drenthe_monumenten()),
        ),
    ):
        result, uitval = await _query(AsyncMock(), ["rolde", "ander"])

    assert bag_aanroepen == [["rolde", "ander"], ["rolde"]]
    assert uitval.mislukt == {}
    assert result[["identificatie", "provinciaal_monument_omschrijving"]].to_dict(
        "records"
    ) == [
        {
            "identificatie": "rolde",
            "provinciaal_monument_omschrijving": ["PM1-0001 Dwarshuisboerderij Rolde"],
        }
    ]


@pytest.mark.asyncio
async def test_query_adrespunten_meldt_elk_id_precies_een_keer_aan_voortgang():
    """De voortgang telt per groep van _MAX_PER_BAG_REQUEST, met of zonder antwoord,
    ook als een groep wordt gesplitst; opgeteld precies het aantal ID's."""
    ids = _ids(2 * _MAX_PER_BAG_REQUEST + 50)
    gemeld = []

    async def mock_post_wfs(session, endpoint, query, context):
        if "vo0007<" in query:
            raise RuntimeError("BAG 503")
        return _bag_response(_ids_in(query))

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=mock_post_wfs):
        uitval = Bronuitval()
        adrespunten = await _query_adrespunten(
            AsyncMock(), ids, uitval, voortgang=gemeld.append
        )

    assert sorted(gemeld) == [50, _MAX_PER_BAG_REQUEST, _MAX_PER_BAG_REQUEST]
    assert uitval.mislukt == {BAG: {"vo0007"}}
    assert sorted(adrespunten) == [i for i in ids if i != "vo0007"]


@pytest.mark.asyncio
async def test_process_batch_annuleert_andere_query_bij_onverwachte_fout(
    empty_geodataframe,
):
    """Faalt de ene query onverwacht, dan loopt de andere niet ongezien door."""
    geannuleerd = asyncio.Event()

    async def trage_beperkingen(session, adrespunten, uitval):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            geannuleerd.set()
            raise
        return []

    with (
        patch(
            "monumenten._processing._query_rijksmonumenten",
            AsyncMock(side_effect=ValueError("onverwacht")),
        ),
        patch(
            "monumenten._processing._query_beperkingen", side_effect=trage_beperkingen
        ),
    ):
        with pytest.raises(ValueError, match="onverwacht"):
            await _process_batch(
                AsyncMock(), ["id1"], {"id1": (0.0, 0.0)}, Bronuitval()
            )
        await asyncio.wait_for(geannuleerd.wait(), timeout=1)


class _Balk:
    """Neemt de plaats in van tqdm en onthoudt de voortgang per fase."""

    alle: list = []

    def __init__(self, total, desc, disable):
        self.total, self.desc, self.n, self.postfix = total, desc, 0, {}
        self.alle.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def update(self, n):
        self.n += n

    def set_postfix(self, refresh=True, **postfix):
        self.postfix = postfix


@pytest.fixture
def balken():
    """Vervang tqdm door _Balk; geeft de balken die de aanroep maakt."""
    with (
        patch.object(_Balk, "alle", []),
        patch("monumenten._processing.tqdm_asyncio", _Balk),
    ):
        yield _Balk.alle


@pytest.mark.asyncio
async def test_voortgang_loopt_vol_en_telt_onvolledig_bepaalde_verblijfsobjecten(
    balken,
):
    """Ook een mislukte batch is afgehandeld: elke balk loopt vol, en ernaast staat
    hoeveel verblijfsobjecten onvolledig bepaald zijn."""
    with _mocked_sources() as client, _batch_faalt({_VO_GEMEENTE}):
        with pytest.warns(MonumentStatusOnbepaaldWarning):
            await client.process_from_list(_ALLE)

    assert [(b.desc, b.n, b.total, b.postfix) for b in balken] == [
        ("Adrespunten (BAG)", len(_ALLE), len(_ALLE), {}),
        ("Monumentstatus", len(_ALLE), len(_ALLE), {"onvolledig_bepaald": 1}),
        ("Herkansing", 1, 1, {"onvolledig_bepaald": 1}),
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("down", ["rce_down", "bag_down", "brk_pb_down"])
async def test_client_een_id_overleeft_korte_hapering(down):
    """Eén verblijfsobject en een bron die één keer hapert: de herkansing redt de
    aanroep, in plaats van direct een BronFoutError."""
    hapert = [_VO_RIJKS]
    with (
        _mocked_sources(**{down: hapert}) as client,
        patch.object(
            Bronuitval, "wacht_op_proefrequest", AsyncMock(side_effect=hapert.clear)
        ),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_list([_VO_RIJKS])

    assert result[_VO_RIJKS]["rijksmonument"] is True


@pytest.mark.asyncio
async def test_herkansing_vraagt_alleen_de_bron_die_geen_antwoord_gaf():
    """De RCE faalt voor het gemeentelijk monument, de BRK-PB gaf wel antwoord. In de
    herkansing gaat alleen de RCE opnieuw; dat de BRK-PB intussen hapert, maakt het
    gemeentelijk monument dus niet alsnog onbepaald."""
    rce_down = [_VO_GEMEENTE]
    brk_pb_down = []

    def herstel_rce_en_storing_brk_pb():
        rce_down.clear()
        brk_pb_down.append(_VO_GEMEENTE)

    with (
        _mocked_sources(rce_down=rce_down, brk_pb_down=brk_pb_down) as client,
        patch.object(
            Bronuitval,
            "wacht_op_proefrequest",
            AsyncMock(side_effect=herstel_rce_en_storing_brk_pb),
        ),
        warnings.catch_warnings(),
    ):
        warnings.simplefilter("error", MonumentStatusOnbepaaldWarning)
        result = await client.process_from_df(
            pd.DataFrame({_ID_KOLOM: _ALLE}), _ID_KOLOM
        )

    assert bool(result.loc[2, "gemeentelijk_monument"]) is True
    assert bool(result.loc[2, "rijksmonument"]) is False


@pytest.mark.asyncio
async def test_fout_bij_koppelen_is_verwerking_en_geen_brk_pb_uitval(caplog):
    """Een fout bij het koppelen van de beperkingen is geen uitval van de BRK-PB, die
    wel antwoord gaf: er wordt niet gesplitst, en de waarschuwing noemt verwerking."""
    echte_koppel = _koppel_beperkingen
    koppelingen = []

    def koppel(adrespunten, beperkingen):
        koppelingen.append(sorted(adrespunten))
        if _VO_GEMEENTE in adrespunten:
            raise ValueError("onleesbare geometrie")
        return echte_koppel(adrespunten, beperkingen)

    with (
        _mocked_sources() as client,
        patch("monumenten._api._kadaster._koppel_beperkingen", side_effect=koppel),
        patch("monumenten._processing._QUERY_BATCH_GROOTTE", 1),
    ):
        with pytest.warns(MonumentStatusOnbepaaldWarning) as record:
            await client.process_from_list(_ALLE)

    assert _onbepaald(record) == {VERWERKING: [_VO_GEMEENTE]}
    # Eén keer in de batch en één keer in de herkansing, zonder splitsen
    assert koppelingen.count([_VO_GEMEENTE]) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("bron", [RCE, BAG, BRK_PB])
async def test_query_overleeft_parallelle_fouten_aan_het_begin(bron, klok):
    """Aan het begin van een aanroep faalt elke request aan een bron, ook de requests
    die tegelijk onderweg zijn: samen minstens MAX_CONSECUTIVE_FAILURES. Daarna geeft
    de bron weer antwoord. Dat is een hapering: de proefrequest en de herkansing
    redden de aanroep, en geen verblijfsobject blijft onbepaald."""
    ids = _ids(20 * 16)
    start = klok.nu
    mislukt = Counter()

    def fails(b, nummer):
        # Tot de wachttijd voor de proefrequest de klok verzet
        if b == bron and klok.nu == start:
            mislukt[b] += 1
            return True
        return False

    with _counting_sources(fails, batch_grootte=16, kadaster_wacht=True) as (
        session,
        _,
    ):
        result, uitval = await _query(session, ids)

    assert mislukt[bron] >= MAX_CONSECUTIVE_FAILURES
    assert uitval.mislukt == {}
    assert uitval.waarschuwing() is None
    assert result.empty


def _fout_400():
    return aiohttp.ClientResponseError(
        request_info=MagicMock(), history=(), status=400, message="Bad Request"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("fout", ["400", "afgekapt"])
async def test_beperkingen_adrespunten_die_altijd_falen_geven_brk_pb_geen_storing(fout):
    """Twee adrespunten vooraan in een batch van 500 laten elke request waar een van
    beide in zit falen, ook na splitsen: 500, 250, ..., 3, 1 en 2 zijn
    MAX_CONSECUTIVE_FAILURES mislukte requests op rij, zonder één antwoord ertussen.
    Die fout hoort bij de request en niet bij de bron: alleen die twee
    verblijfsobjecten blijven zonder antwoord."""
    ids = _ids(_QUERY_BATCH_GROOTTE)
    adrespunten = {vo_id: (float(nummer), 0.0) for nummer, vo_id in enumerate(ids)}
    slecht = ("<gml:pos>0.0 0.0</gml:pos>", "<gml:pos>1.0 0.0</gml:pos>")

    async def post(session, endpoint, query, context):
        if not any(pos in query for pos in slecht):
            return {"features": []}
        if fout == "400":
            raise _fout_400()
        return {"features": [{}] * _WFS_MAX_FEATURES}

    with patch("monumenten._api._kadaster._post_wfs_json", side_effect=post):
        uitval = Bronuitval()
        await _query_beperkingen(AsyncMock(), adrespunten, uitval)

    assert uitval.mislukt == {BRK_PB: {ids[0], ids[1]}}
    assert not uitval.in_storing(BRK_PB)
    uitval.controleer()


@pytest.mark.asyncio
async def test_rijksmonumenten_ids_die_altijd_400_geven_geven_rce_geen_storing():
    """Hetzelfde voor de RCE: een 400 voor twee ID's maakt alleen die ID's onbepaald."""
    ids = _ids(_QUERY_BATCH_GROOTTE)

    def post(*args, **kwargs):
        resp = _make_cm_response()
        if any(f'"{i}"' in kwargs["data"]["query"] for i in ids[:2]):
            resp.raise_for_status = MagicMock(side_effect=_fout_400())
        return resp

    session = MagicMock()
    session.post = MagicMock(side_effect=post)
    uitval = Bronuitval()
    await _query_rijksmonumenten(session, ids, uitval)

    assert uitval.mislukt == {RCE: {ids[0], ids[1]}}
    assert not uitval.in_storing(RCE)
    uitval.controleer()


@pytest.mark.asyncio
async def test_rijksmonumenten_een_400_voor_elke_request_geeft_rce_wel_een_storing():
    """Faalt elke request met een 400, bijvoorbeeld omdat de API veranderde, dan
    krijgt de bron toch een storing: elk verblijfsobject waar splitsen niet meer helpt
    telt mee. Zonder die grens zou elke batch tot op elk los ID worden gesplitst."""
    ids = _ids(_QUERY_BATCH_GROOTTE)
    response = _make_cm_response()
    response.raise_for_status = MagicMock(side_effect=_fout_400())
    session = MagicMock()
    session.post = MagicMock(return_value=response)

    uitval = Bronuitval()
    await _query_rijksmonumenten(session, ids, uitval)

    assert uitval.in_storing(RCE)
    assert session.post.call_count < 3 * MAX_CONSECUTIVE_FAILURES
    assert sorted(uitval.mislukt[RCE]) == ids
