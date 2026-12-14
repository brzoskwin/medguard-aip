# MedGuard AIP

Drug-recall triage on Palantir Foundry, built as a hands-on learning project. A layered PySpark
pipeline loads public recall, clinical-trial and hospital data, links it to a watchlist of drugs,
scores every alert, and feeds an Ontology, an AIP Logic function and a Workshop app.

**Start here:** read `docs/MedGuard_AIP_Field_Manual_v4.4.pdf` (or the interactive `.html`, which
saves your progress in the browser) and follow the stages in order.

## What it does

- Loads recalls from openFDA, studies from ClinicalTrials.gov and hospitals from CMS.
- Matches each recall to a ten-drug watchlist. Doubtful matches stay `UNMAPPED` on purpose.
- Scores severity, counts recent alerts per drug and proposes QUARANTINE, ESCALATE or MONITOR.
- Shows the ranked alerts and exposed hospitals in a Workshop app, with scenarios to try actions.

## Architecture

    ref (watchlist CSV)  -->  raw  -->  clean  -->  transformed  -->  ontology  -->  app
                              API       typed,      matching,         objects,       Workshop,
                              JSON      unique      scoring           links          AIP Logic

Data moves in one direction. Every layer from `clean` upward has data checks. The business rules are
Python modules in `myproject/logic`, which the tests run without Spark.

## Repository map

| Path | Goes to |
|---|---|
| `data/monitored_ingredients.csv` | Uploaded by hand to the `ref` folder of the Foundry project |
| `transforms-python/src/myproject/` | The Python Transforms repository, same path |
| `functions/src/index.ts` | A separate TypeScript Functions repository |
| `tests/` | Local only. Not part of any Foundry repository |
| `docs/` | The field manual (PDF and HTML) |

Only `transforms-python/src/myproject/config.py` needs editing: one project path and three
source RIDs.

## Local checks

Python 3.10 or newer, with `pandas` and `pytest`:

    python -m pytest tests -q

The checks cover the pure Python logic and the wiring of the pipeline. Spark and Foundry libraries
are stubbed, so they do not prove Spark behaviour. The CMS and openFDA response shapes were compared with live responses on 14 December 2026; the
ClinicalTrials.gov calls follow its documentation. The pipeline has not been run on a live Foundry
build by the author of this package, which is why every stage of the manual ends with a gate.

## Data and limits

- Recalls, trials and hospitals come from public sources: openFDA, ClinicalTrials.gov and CMS.
- Hospital stock is synthetic and every row carries `is_synthetic = true`. Say so in every demo.
- This is training material. Do not use it for clinical or purchasing decisions.

## Version

Manual version 4.4, December 2026.
