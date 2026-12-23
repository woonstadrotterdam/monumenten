# monumenten

- Checks: `uv run pytest -m "not live"` en `uv run pre-commit run --all-files`. Tests met de marker `live` bevragen de echte API's (Kadaster, RCE, PDOK en de provincies). Draai ze alleen als je een bron raakt: een 503 of `ClientConnectorError` in een live test is een bronstoring, geen bug. Geef een nieuwe test die het netwerk gebruikt de marker `@pytest.mark.live`.
- Commit met `uv run git commit`: de pre-commit-hook vindt `pre-commit` alleen in de venv.
- Schrijf PR-beschrijvingen, commits en GitHub-reacties in helder Nederlands. Commits en PR-titels volgen [Conventional Commits](https://www.conventionalcommits.org/nl/v1.0.0/), bijvoorbeeld `fix(kadaster): …`; het type in de PR-titel bepaalt het label en daarmee de rubriek in de release notes (`.github/workflows/labeler.yml`).
- Schrijf eigen tekst (issues, PR's, README, docs, codecommentaar) volgens ASD-STE100 Simplified Technical English. In Nederlandse tekst volg je de schrijfregels, niet de woordenlijst: korte zinnen, actieve vorm, één woord voor één betekenis. Pas bestaande tekst alleen aan als je hem toch wijzigt.
- Noem een branch `<type>/<korte-omschrijving>` met hetzelfde type, en hernoem een branch met een tool-prefix zoals `claude/` vóór de eerste push.

## Agent skills

### Issue tracker

GitHub Issues van woonstadrotterdam/monumenten, via `gh`. Zie `docs/agents/issue-tracker.md`.

### Triage labels

De vijf standaardlabels (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). Zie `docs/agents/triage-labels.md`.

### Domain docs

Eén context: `GLOSSARY.md` en `docs/adr/` in de root; gebruik de begrippen uit de woordenlijst. Zie `docs/agents/domain.md`.
