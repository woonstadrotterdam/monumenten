"""Vergelijk de snelheid van twee versies van de package.

Beide versies krijgen een eigen willekeurige steekproef uit dezelfde pools in
benchmarks/pool, bij elke run opnieuw. De API's cachen antwoorden op exact dezelfde
query en versnellen adressen die kort daarvoor zijn opgevraagd; met eigen
steekproeven profiteert geen van beide versies van de andere, en raken eerdere runs
beide versies even hard.

Elke ronde draait in een eigen proces, in de omgeving van de betreffende versie
(meetproces.py). Dit script gebruikt alleen de standaardbibliotheek, plus git en uv.

Gebruik:
    python benchmarks/snelheid.py --basis origin/main --kandidaat HEAD
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Tuple

HIER = Path(__file__).resolve().parent
REPO = HIER.parent
MARKER = "<!-- monumenten-snelheid -->"

# set -> (naam in de tabel, naam in een zin)
SETS = {
    "willekeurig": ("Willekeurig", "willekeurige adressen"),
    "monumentvlag": ("Monumenten", "monumenten"),
}
PDOK_HOST = "service.pdok.nl"
# Op PDOK delen meer onderdelen één host; het begin van het pad onderscheidt ze.
PDOK_ONDERDELEN = {
    "/kadaster/brk-publiekrechtelijke-beperkingen-wkpb/": "pdok-wkpb",
    "/kadaster/bag/": "pdok-bag",
    "/kadaster/bestuurlijkegebieden/": "pdok-provinciegrenzen",
}
WKPB = "pdok-wkpb"
BAG = "pdok-bag"
RCE = "api.linkeddata.cultureelerfgoed.nl"
PROVINCIES_UITLEG = (
    "De provincies leveren de vlakken van hun provinciale monumenten. De package haalt "
    "die per ronde in een paar grote pagina's op, los van de adressen."
)
# onderdeel -> (naam in de tabel, naam in een zin, uitleg in het rapport)
BRONNEN = {
    WKPB: (
        "Kadaster: beperkingen (WKPB)",
        "Kadaster",
        "Het Kadaster zoekt via PDOK welke beperkingen, zoals een monumentstatus, op "
        "het adrespunt rusten.",
    ),
    BAG: (
        "BAG: adrespunten",
        "BAG",
        "BAG zoekt via PDOK bij elk verblijfsobject het adrespunt.",
    ),
    RCE: ("RCE: rijksmonumenten", "RCE", "RCE zoekt de rijksmonumenten."),
    "pdok-provinciegrenzen": (
        "PDOK: provinciegrenzen",
        "de provinciegrenzen",
        "PDOK levert per ronde één keer de grenzen van de provincies, los van de "
        "adressen.",
    ),
    "geoservices.noord-holland.nl": (
        "Noord-Holland: provinciale monumenten",
        "Noord-Holland",
        PROVINCIES_UITLEG,
    ),
    "kaartportaal.drenthe.nl": (
        "Drenthe: provinciale monumenten",
        "Drenthe",
        PROVINCIES_UITLEG,
    ),
}
# deze onderdelen staan altijd in de tabel, ook als er geen metingen zijn
VASTE_BRONNEN = (WKPB, BAG, RCE)

DREMPEL = 0.20  # verschil vanaf waar een onderdeel trager of sneller heet
TRAGER = "⚠️ trager"
MOGELIJK_TRAGER = "❔ mogelijk trager"
GEEN_VERSCHIL = "✅ geen duidelijk verschil"
SNELLER = "🚀 sneller"
NIEUW = "🆕 nieuw onderdeel"
NIET_MEER = "➖ niet meer gebruikt"
BOOTSTRAP_TREKKINGEN = 2000


@dataclass
class Versie:
    """Een versie van de package, uitgecheckt en geïnstalleerd in een eigen omgeving."""

    naam: str
    ref: str
    sha: str
    python: Path


def _omgeving() -> Dict[str, str]:
    """Omgeving voor subprocessen, zonder verwijzing naar de actieve virtualenv."""
    return {
        k: v for k, v in os.environ.items() if k not in ("VIRTUAL_ENV", "PYTHONPATH")
    }


def _voer_uit(cmd: List[str], cwd: Path = REPO) -> str:
    resultaat = subprocess.run(
        cmd, cwd=cwd, env=_omgeving(), capture_output=True, text=True, check=False
    )
    if resultaat.returncode != 0:
        raise RuntimeError(
            f"{' '.join(cmd)} mislukt:\n{resultaat.stdout}\n{resultaat.stderr}"
        )
    return resultaat.stdout.strip()


def _installeer(naam: str, ref: str, map_: Path, python_versie: str) -> Versie:
    sha = _voer_uit(["git", "rev-parse", "--verify", f"{ref}^{{commit}}"])
    _voer_uit(["git", "worktree", "add", "--detach", str(map_), sha])
    _voer_uit(
        ["uv", "sync", "--frozen", "--no-dev", "--python", python_versie],
        cwd=map_,
    )
    bin_map = "Scripts" if sys.platform == "win32" else "bin"
    return Versie(naam, ref, sha, map_ / ".venv" / bin_map / "python")


def _trek_steekproeven(
    adressen: int, rng: random.Random
) -> Dict[str, Tuple[List[str], List[str]]]:
    """Trek per set twee disjuncte steekproeven: één voor de basis, één voor de kandidaat.

    Elke steekproef is twee keer zo groot als nodig, zodat er bij twijfel met nieuwe
    adressen doorgemeten kan worden.
    """
    gebruikt: set[str] = set()
    steekproeven = {}
    # monumentvlag eerst, zodat willekeurig geen adressen van die set hergebruikt
    for set_ in sorted(SETS, key=lambda s: s != "monumentvlag"):
        with gzip.open(HIER / "pool" / f"{set_}.txt.gz", "rt") as f:
            pool = [i for i in f.read().split() if i not in gebruikt]
        if len(pool) < 4 * adressen:
            raise SystemExit(f"Pool {set_} heeft maar {len(pool)} ID's")
        keuze = rng.sample(pool, 4 * adressen)
        gebruikt.update(keuze)
        steekproeven[set_] = (keuze[0::2], keuze[1::2])
    return steekproeven


def _onderdeel(verzoek: Dict[str, Any]) -> str:
    """Het onderdeel van een verzoek: de host, of bij PDOK de dienst achter de host.

    Een PDOK-dienst die niet in PDOK_ONDERDELEN staat, krijgt de host plus de eerste
    twee delen van het pad, zodat elke onbekende dienst een eigen regel krijgt.
    """
    host = str(verzoek["host"])
    if host != PDOK_HOST:
        return host
    pad = verzoek.get("pad", "")
    for begin, onderdeel in PDOK_ONDERDELEN.items():
        if pad.startswith(begin):
            return onderdeel
    return host + "/" + "/".join(pad.strip("/").split("/")[:2])


def _meet_ronde(versie: Versie, ids: List[str], tmp: Path) -> Dict[str, Any]:
    ids_pad = tmp / "ids.txt"
    uit_pad = tmp / "ronde.json"
    ids_pad.write_text("\n".join(ids))
    uit_pad.unlink(missing_ok=True)
    proces = subprocess.run(
        [
            str(versie.python),
            str(HIER / "meetproces.py"),
            "--ids",
            str(ids_pad),
            "--uit",
            str(uit_pad),
        ],
        cwd=tmp,
        env=_omgeving(),
        capture_output=True,
        text=True,
        check=False,
    )
    if proces.returncode != 0 or not uit_pad.exists():
        staart = "\n".join(proces.stderr.strip().splitlines()[-5:])
        return {
            "totaal_s": None,
            "fout": f"meetproces stopte met code {proces.returncode}: {staart}",
            "verzoeken": [],
        }
    resultaat: Dict[str, Any] = json.loads(uit_pad.read_text())
    for verzoek in resultaat["verzoeken"]:
        verzoek["onderdeel"] = _onderdeel(verzoek)
    return resultaat


def _gelukt(verzoek: Dict[str, Any]) -> bool:
    """Of een verzoek een volledig antwoord kreeg van de host die het vroeg.

    Een redirect naar een andere host, zoals een aanmelding, telt als mislukt. Een
    antwoord waarvan de body niet helemaal binnenkwam ook.
    """
    return (
        verzoek["status"] == 200
        and not verzoek["fout"]
        and verzoek.get("body", False)
        and verzoek.get("eind_host", verzoek["host"]) == verzoek["host"]
    )


def _zonder_antwoord(resultaten: List[Dict[str, Any]]) -> List[str]:
    """Onderdelen die bij beide versies geen enkel volledig antwoord gaven.

    Zo'n onderdeel heeft een storing buiten de package, bijvoorbeeld een bron die
    een aanmelding vraagt. Het zegt niets over het verschil tussen de versies.
    """
    gelukt: Dict[str, Dict[str, bool]] = {}
    for r in resultaten:
        for v in r["verzoeken"]:
            per_versie = gelukt.setdefault(v["onderdeel"], {})
            per_versie[r["versie"]] = per_versie.get(r["versie"], False) or _gelukt(v)
    return [
        onderdeel
        for onderdeel, per_versie in gelukt.items()
        if len(per_versie) == 2 and not any(per_versie.values())
    ]


def _meetverzoeken(ronde: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Geef de verzoeken van de batches, zonder de verzoeken bij het opstarten.

    Voordat de batches starten haalt de package de beschermde gezichten op bij RCE.
    Die verzoeken zijn klaar voordat het eerste verzoek naar de BAG begint.
    """
    verzoeken: List[Dict[str, Any]] = ronde["verzoeken"]
    eerste_batch = min(
        (v["start_epoch"] for v in verzoeken if v["onderdeel"] != RCE),
        default=float("inf"),
    )
    return [
        v
        for v in verzoeken
        if v["onderdeel"] != RCE
        or (
            v["duur_ms"] is not None
            and v["start_epoch"] + v["duur_ms"] / 1000 > eerste_batch
        )
    ]


def _bron(onderdeel: str) -> Tuple[str, str, str]:
    """Namen en uitleg van een onderdeel, ook als de benchmark het nog niet kent."""
    return BRONNEN.get(
        onderdeel,
        (
            onderdeel,
            onderdeel,
            "Een onderdeel zonder naam is een host of PDOK-dienst die de benchmark nog "
            "niet kent; voeg een naam toe aan `BRONNEN` in `benchmarks/snelheid.py`, en "
            "bij PDOK ook het begin van het pad aan `PDOK_ONDERDELEN`.",
        ),
    )


def _onderdelen(resultaten: List[Dict[str, Any]]) -> List[str]:
    """De vaste onderdelen, plus elk ander onderdeel dat een van de versies aanroept."""
    gezien = {v["onderdeel"] for r in resultaten for v in _meetverzoeken(r)}
    return [h for h in BRONNEN if h in VASTE_BRONNEN or h in gezien] + sorted(
        gezien - BRONNEN.keys()
    )


def _waarden(rondes: List[Dict[str, Any]], onderdeel: str) -> List[float]:
    waarden = []
    for ronde in rondes:
        for v in _meetverzoeken(ronde):
            if v["onderdeel"] != onderdeel or not _gelukt(v):
                continue
            waarde = v["duur_ms"]
            if waarde is not None:
                waarden.append(waarde)
    return waarden


def _verhouding(
    basis: List[List[float]], kandidaat: List[List[float]], rng: random.Random
) -> Tuple[float, float, float]:
    """Verhouding van de medianen (kandidaat / basis) met een bootstrap-interval van 90%.

    Verzoeken uit dezelfde ronde lijken op elkaar, omdat de API op dat moment even snel
    of traag is. Daarom trekt de bootstrap eerst rondes en pas daarbinnen verzoeken;
    anders wordt het interval te smal en volgt vaker een onterechte waarschuwing.
    """

    def trek(rondes: List[List[float]]) -> float:
        gekozen = rng.choices(rondes, k=len(rondes))
        return statistics.median(
            [x for ronde in gekozen for x in rng.choices(ronde, k=len(ronde))]
        )

    trekkingen = sorted(
        trek(kandidaat) / trek(basis) for _ in range(BOOTSTRAP_TREKKINGEN)
    )
    return (
        statistics.median([x for r in kandidaat for x in r])
        / statistics.median([x for r in basis for x in r]),
        trekkingen[int(0.05 * BOOTSTRAP_TREKKINGEN)],
        trekkingen[int(0.95 * BOOTSTRAP_TREKKINGEN) - 1],
    )


def _getal(x: float, decimalen: int = 0) -> str:
    return f"{x:,.{decimalen}f}".replace(",", "_").replace(".", ",").replace("_", ".")


def _procent(verhouding: float) -> str:
    """Schrijf een verhouding als procentueel verschil, bijvoorbeeld 1,26 als +26%."""
    verschil = round((verhouding - 1) * 100)
    if verschil > 0:
        return f"+{_getal(verschil)}%"
    if verschil < 0:
        return f"−{_getal(-verschil)}%"
    return "0%"


def _oordeel(verhouding: float, laag: float, hoog: float) -> str:
    """Vat een verschil samen, rekening houdend met de marge."""
    if verhouding >= 1 + DREMPEL:
        return TRAGER if laag > 1 else MOGELIJK_TRAGER
    if verhouding <= 1 - DREMPEL and hoog < 1:
        return SNELLER
    return GEEN_VERSCHIL


def _beoordeel(
    versies: Tuple[Versie, Versie], resultaten: List[Dict[str, Any]], seed: int
) -> List[Dict[str, Any]]:
    """Vergelijk per set en per onderdeel de basis met de kandidaat.

    Roept maar één versie een onderdeel aan, dan is er niets te vergelijken: het oordeel is
    dan NIEUW of NIET_MEER.
    """
    uitkomsten = []
    onderdelen = _onderdelen(resultaten)
    for set_ in SETS:
        for onderdeel in onderdelen:
            rondes_b, rondes_k = (
                [r for r in resultaten if r["set"] == set_ and r["versie"] == v.naam]
                for v in versies
            )
            aangeroepen_b, aangeroepen_k = (
                any(
                    v["onderdeel"] == onderdeel
                    for r in rondes
                    for v in _meetverzoeken(r)
                )
                for rondes in (rondes_b, rondes_k)
            )
            if not (aangeroepen_b or aangeroepen_k or onderdeel in VASTE_BRONNEN):
                continue
            # per versie een lijst met de waarden van elke ronde
            b, k = (
                [
                    waarden
                    for r in rondes
                    for waarden in [_waarden([r], onderdeel)]
                    if waarden
                ]
                for rondes in (rondes_b, rondes_k)
            )
            uitkomst: Dict[str, Any] = {
                "set": set_,
                "onderdeel": onderdeel,
                "b": [x for r in b for x in r],
                "k": [x for r in k for x in r],
            }
            if b and k:
                # eigen rng per regel: doormeten bij de ene set verandert de andere niet
                rng = random.Random(f"{seed}-{set_}-{onderdeel}")
                verhouding, laag, hoog = _verhouding(b, k, rng)
                uitkomst.update(
                    verhouding=verhouding,
                    laag=laag,
                    hoog=hoog,
                    oordeel=_oordeel(verhouding, laag, hoog),
                )
            elif aangeroepen_k and not aangeroepen_b:
                uitkomst["oordeel"] = NIEUW
            elif aangeroepen_b and not aangeroepen_k:
                uitkomst["oordeel"] = NIET_MEER
            uitkomsten.append(uitkomst)
    return uitkomsten


def _rapport(
    versies: Tuple[Versie, Versie],
    resultaten: List[Dict[str, Any]],
    rondes: int,
    seed: int,
    duur_s: float,
) -> str:
    basis, kandidaat = versies
    drempel = f"{_getal(DREMPEL * 100)}%"

    def mediaan(waarden: List[float]) -> str:
        return f"{_getal(statistics.median(waarden))} ms" if waarden else "–"

    def opsomming(namen: List[str]) -> str:
        return " en ".join([", ".join(namen[:-1]), namen[-1]] if namen[1:] else namen)

    regels = []
    per_oordeel: Dict[str, List[str]] = {}
    aantallen: set[int] = set()
    uitleg: Dict[str, None] = {}  # geordende set
    for u in _beoordeel(versies, resultaten, seed):
        set_kolom, set_zin = SETS[u["set"]]
        bron_kolom, bron_zin, bron_uitleg = _bron(u["onderdeel"])
        aantallen.update(len(w) for w in (u["b"], u["k"]) if w)
        uitleg[bron_uitleg] = None
        if "oordeel" not in u:
            regels.append(
                f"| {set_kolom} | {bron_kolom} | – | – | – | te weinig metingen |"
            )
            continue
        if u["oordeel"] in (NIEUW, NIET_MEER):
            namen = per_oordeel.setdefault(u["oordeel"], [])
            if bron_zin not in namen:
                namen.append(bron_zin)
            regels.append(
                f"| {set_kolom} | {bron_kolom} | {mediaan(u['b'])} | {mediaan(u['k'])} "
                f"| – | {u['oordeel']} |"
            )
            continue
        per_oordeel.setdefault(u["oordeel"], []).append(
            f"{bron_zin} bij {set_zin} ({_procent(u['verhouding'])})"
        )
        regels.append(
            f"| {set_kolom} | {bron_kolom} | {mediaan(u['b'])} | {mediaan(u['k'])} "
            f"| {_procent(u['verhouding'])}<br>"
            f"<sub>{_procent(u['laag'])} tot {_procent(u['hoog'])}</sub> "
            f"| {u['oordeel']} |"
        )

    doorgemeten = [
        set_
        for set_ in SETS
        if any(r["set"] == set_ and r["ronde"] >= rondes for r in resultaten)
    ]
    samenvatting = []
    if TRAGER in per_oordeel:
        samenvatting.append(
            f"⚠️ **Trager dan {basis.naam}:** " + "; ".join(per_oordeel[TRAGER]) + "."
        )
    if MOGELIJK_TRAGER in per_oordeel:
        samenvatting.append(
            f"❔ **Mogelijk trager dan {basis.naam}:** "
            + "; ".join(per_oordeel[MOGELIJK_TRAGER])
            + ". Dit kan toeval zijn"
            + (", ook na automatisch doormeten" if doorgemeten else "")
            + "; start de benchmark opnieuw om het te controleren."
        )
    if not samenvatting:
        samenvatting.append(
            f"✅ **Niet trager dan {basis.naam}** bij de onderdelen die beide gebruiken."
            if NIEUW in per_oordeel
            else f"✅ **Niet trager dan {basis.naam}.**"
        )
    if SNELLER in per_oordeel:
        samenvatting.append(
            f"🚀 **Sneller dan {basis.naam}:** " + "; ".join(per_oordeel[SNELLER]) + "."
        )
    if NIEUW in per_oordeel:
        samenvatting.append(
            f"🆕 **Nieuw in {kandidaat.naam}:** verzoeken naar "
            + opsomming(per_oordeel[NIEUW])
            + f". Die kosten extra tijd, maar zijn niet met {basis.naam} te "
            "vergelijken; de tabel toont hoe lang ze duren."
        )
    if NIET_MEER in per_oordeel:
        samenvatting.append(
            f"➖ **Niet meer gebruikt in {kandidaat.naam}:** verzoeken naar "
            + opsomming(per_oordeel[NIET_MEER])
            + "."
        )
    if doorgemeten:
        samenvatting.append(
            "Na de eerste meting was er twijfel bij "
            + " en ".join(SETS[set_][1] for set_ in doorgemeten)
            + ". Daarom is daar automatisch nog eens zoveel gemeten, met nieuwe "
            "adressen; de tabel telt beide metingen mee."
        )

    def per_versie(tel: Dict[str, int]) -> str:
        return f"{basis.naam} {tel[basis.naam]}, {kandidaat.naam} {tel[kandidaat.naam]}"

    zonder_antwoord = _zonder_antwoord(resultaten)
    cache: Dict[str, int] = {}
    mislukt: Dict[str, int] = {}
    for versie in versies:
        eigen = [r for r in resultaten if r["versie"] == versie.naam]
        meet = [v for r in eigen for v in _meetverzoeken(r)]
        cache[versie.naam] = sum(v["cache"] == "HIT" for v in meet)
        # een onderdeel zonder antwoord staat apart in het rapport
        mislukt[versie.naam] = sum(
            not _gelukt(v)
            for r in eigen
            for v in r["verzoeken"]
            if v["onderdeel"] not in zonder_antwoord
        )
    problemen = []
    if sum(cache.values()):
        problemen.append(
            f"{sum(cache.values())} antwoorden van RCE kwamen uit de cache "
            f"({per_versie(cache)}). Zo'n antwoord is sneller dan normaal."
        )
    if sum(mislukt.values()):
        problemen.append(
            f"{sum(mislukt.values())} verzoeken mislukten ({per_versie(mislukt)}). "
            "Details staan in de ruwe metingen (in CI: het artifact `benchmark`)."
        )
    problemen += [
        f"Ronde {r['ronde'] + 1} ({SETS[r['set']][1]}, {r['versie']}) mislukte: {r['fout']}"
        for r in resultaten
        if r["fout"]
    ]
    if problemen:
        betrouwbaarheid = [
            "⚠️ **De meting is mogelijk niet betrouwbaar:**",
            "",
            *(f"- {p}" for p in problemen),
        ]
    else:
        betrouwbaarheid = [
            "✅ De meting is betrouwbaar: geen antwoorden uit de cache van RCE en "
            "geen mislukte verzoeken. PDOK meldt niet of een antwoord uit de cache "
            "komt."
        ]
    if zonder_antwoord:
        betrouwbaarheid += [
            "",
            "ℹ️ "
            + opsomming([_bron(o)[1] for o in zonder_antwoord])
            + " gaf bij beide versies geen antwoord. Dat ligt aan de bron, niet aan "
            "deze PR; de tabel kan dat onderdeel daarom niet vergelijken.",
        ]

    n = (
        f"{min(aantallen, default=0)}"
        if len(aantallen) <= 1
        else f"{min(aantallen)} tot {max(aantallen)}"
    )
    oordeel_nieuw = (
        [
            f"  - {NIEUW}: alleen {kandidaat.naam} doet deze verzoeken, dus er is "
            "niets om mee te vergelijken."
        ]
        if NIEUW in per_oordeel
        else []
    )
    oordeel_niet_meer = (
        [f"  - {NIET_MEER}: alleen {basis.naam} doet deze verzoeken."]
        if NIET_MEER in per_oordeel
        else []
    )
    adressen = {
        set_: _getal(
            sum(
                r["adressen"]
                for r in resultaten
                if r["set"] == set_ and r["versie"] == basis.naam
            )
        )
        for set_ in SETS
    }
    verwerking = ", ".join(
        f"{v.naam} "
        + _getal(sum(r["totaal_s"] or 0 for r in resultaten if r["versie"] == v.naam))
        + " s"
        for v in versies
    )
    uit = [
        MARKER,
        f"## Benchmark: is {kandidaat.naam} trager dan {basis.naam}?",
        "",
        *(regel for zin in samenvatting for regel in (zin, "")),
        f"| Adressen | Onderdeel | {basis.naam} | {kandidaat.naam} | Verschil | Oordeel |",
        "|---|---|--:|--:|--:|---|",
        *regels,
        "",
        *betrouwbaarheid,
        "",
        "<details><summary>Hoe lees je dit?</summary>",
        "",
        f"- **{basis.naam} en {kandidaat.naam}:** hoe lang één verzoek aan de API typisch "
        f"duurt. Per versie en per onderdeel zijn {n} verzoeken gemeten; de tabel toont "
        "de middelste waarde, zodat losse uitschieters niet meetellen. Het is de tijd "
        "tot het hele antwoord binnen is, dus inclusief internetvertraging.",
        f"- **Verschil:** hoeveel langer (+) of korter (−) {kandidaat.naam} er typisch "
        "over doet. De API's zijn niet op elk moment even snel, dus een verschil kan "
        "toeval zijn. Klein eronder staat tussen welke waarden het echte verschil met "
        "90% zekerheid ligt.",
        "- **Oordeel:**",
        f"  - {TRAGER}: minstens {drempel} trager, en ook in het gunstigste geval nog "
        "trager.",
        f"  - {MOGELIJK_TRAGER}: minstens {drempel} trager gemeten, maar het kan toeval "
        "zijn. Bij twijfel meet de benchmark automatisch nog eens zoveel. Blijft het "
        f"{MOGELIJK_TRAGER}, start de benchmark dan opnieuw.",
        f"  - {GEEN_VERSCHIL}.",
        f"  - {SNELLER}: minstens {drempel} sneller, en ook in het ongunstigste geval "
        "nog sneller.",
        *oordeel_nieuw,
        *oordeel_niet_meer,
        f"- **Adressen:** per versie {adressen['willekeurig']} willekeurige adressen uit "
        f"heel Nederland en {adressen['monumentvlag']} adressen van monumenten. Bij "
        "monumenten doet het Kadaster het meeste werk. Elke versie krijgt eigen "
        "adressen, zodat geen van beide sneller lijkt doordat de API een antwoord nog "
        "in de cache had.",
        "- **Onderdelen:** " + " ".join(uitleg),
        "",
        "</details>",
        "",
        f"<sub>{basis.naam} `{basis.sha[:7]}` · {kandidaat.naam} `{kandidaat.sha[:7]}` · "
        f"totale verwerkingstijd: {verwerking} · meting duurde {int(duur_s // 60)} min "
        f"{int(duur_s % 60)} s · herhalen met `--seed {seed}`</sub>",
    ]
    return "\n".join(uit) + "\n"


def _meet(
    versies: Tuple[Versie, Versie],
    steekproeven: Dict[str, Tuple[List[str], List[str]]],
    sets: List[str],
    rondes: range,
    ronde_grootte: int,
    tmp: Path,
    resultaten: List[Dict[str, Any]],
) -> None:
    """Meet de rondes, om en om per set en per versie, en voeg ze toe aan de resultaten."""
    for ronde in rondes:
        for set_ in sets:
            # wissel per ronde en per set wie eerst gaat, zodat schommelingen in de
            # tijd beide versies even hard raken
            eerst_basis = (ronde + list(SETS).index(set_)) % 2 == 0
            for v in [0, 1] if eerst_basis else [1, 0]:
                ids = steekproeven[set_][v][
                    ronde * ronde_grootte : (ronde + 1) * ronde_grootte
                ]
                resultaat = _meet_ronde(versies[v], ids, tmp)
                resultaten.append(
                    {
                        "set": set_,
                        "ronde": ronde,
                        "versie": versies[v].naam,
                        "adressen": len(ids),
                        **resultaat,
                    }
                )
                totaal = resultaat["totaal_s"]
                print(
                    f"ronde {ronde + 1} · {set_} · {versies[v].naam}: "
                    f"{len(ids)} adressen in "
                    + (f"{totaal:.1f} s" if totaal is not None else "mislukt"),
                    file=sys.stderr,
                )


def main() -> None:
    """Installeer beide versies, meet ze om en om en schrijf het rapport."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--basis", default="origin/main", help="git-ref van de basis")
    parser.add_argument("--kandidaat", default="HEAD", help="git-ref van de kandidaat")
    parser.add_argument(
        "--namen", nargs=2, default=["main", "deze PR"], metavar=("BASIS", "KANDIDAAT")
    )
    parser.add_argument(
        "--adressen", type=int, default=25_000, help="per set per versie"
    )
    parser.add_argument("--rondes", type=int, default=5)
    parser.add_argument("--python", default="3.13")
    parser.add_argument(
        "--seed",
        type=int,
        help="alleen om een meting te herhalen; standaard willekeurig",
    )
    parser.add_argument("--uitvoer", type=Path, help="schrijf het rapport (markdown)")
    parser.add_argument("--ruwe-data", type=Path, help="schrijf alle metingen (JSON)")
    args = parser.parse_args()

    # Nooit afleiden uit commit of run: een herhaalde run zou dan exact dezelfde
    # queries sturen en antwoorden uit de cache krijgen.
    seed = args.seed if args.seed is not None else int.from_bytes(os.urandom(8), "big")
    rng = random.Random(seed)
    steekproeven = _trek_steekproeven(args.adressen, rng)
    ronde_grootte = -(-args.adressen // args.rondes)

    start = time.time()
    with tempfile.TemporaryDirectory() as tmp_str:
        tmp = Path(tmp_str)
        mappen = [tmp / "basis", tmp / "kandidaat"]
        try:
            versies = (
                _installeer(args.namen[0], args.basis, mappen[0], args.python),
                _installeer(args.namen[1], args.kandidaat, mappen[1], args.python),
            )
            resultaten: List[Dict[str, Any]] = []
            _meet(
                versies,
                steekproeven,
                list(SETS),
                range(args.rondes),
                ronde_grootte,
                tmp,
                resultaten,
            )
            # Bij twijfel nog eens zoveel meten, met nieuwe adressen
            twijfel = [
                set_
                for set_ in SETS
                if any(
                    u["set"] == set_ and u.get("oordeel") == MOGELIJK_TRAGER
                    for u in _beoordeel(versies, resultaten, seed)
                )
            ]
            if twijfel:
                print(f"twijfel bij {', '.join(twijfel)}: doormeten", file=sys.stderr)
                _meet(
                    versies,
                    steekproeven,
                    twijfel,
                    range(args.rondes, 2 * args.rondes),
                    ronde_grootte,
                    tmp,
                    resultaten,
                )
        finally:
            for map_ in mappen:
                if map_.exists():
                    _voer_uit(["git", "worktree", "remove", "--force", str(map_)])

    rapport = _rapport(versies, resultaten, args.rondes, seed, time.time() - start)
    print(rapport)
    if args.uitvoer:
        args.uitvoer.write_text(rapport)
    if args.ruwe_data:
        args.ruwe_data.write_text(
            json.dumps(
                {
                    "seed": seed,
                    "versies": [vars(v) | {"python": str(v.python)} for v in versies],
                    "rondes": resultaten,
                },
                indent=1,
            )
        )


if __name__ == "__main__":
    main()
