"""Build reference/naf2025_to_nace_rev2.csv: which NACE Rev. 2 class each NAF 2025 code replaces.

Until 1 January 2027, the INSEE file gives both codes for each establishment. For each new code we
keep the most frequent old class among active establishments, and its share: 1.0 means that the
translation is exact. Only two columns of the remote Parquet file are read, with little memory.

    pip install duckdb
    python tools/naf2025_crosswalk.py <address of the StockEtablissement Parquet file>

The address is on https://www.data.gouv.fr/datasets/base-sirene-des-entreprises-et-de-leurs-etablissements-siren-siret
"""

from __future__ import annotations

import sys
from pathlib import Path

OUTPUT = Path(__file__).parents[1] / "src/registry_lakehouse/reference/naf2025_to_nace_rev2.csv"

QUERY = """
COPY (
    WITH pairs AS (
        SELECT activitePrincipaleNAF25Etablissement AS naf2025,
               left(activitePrincipaleEtablissement, 5) AS nace_rev2,
               count(*) AS establishments
        FROM read_parquet(?)
        WHERE etatAdministratifEtablissement = 'A'
          AND nomenclatureActivitePrincipaleEtablissement = 'NAFRev2'
          AND activitePrincipaleNAF25Etablissement IS NOT NULL
        GROUP BY ALL
    )
    SELECT naf2025, nace_rev2,
           round(establishments / sum(establishments) OVER same_code, 3) AS share
    FROM pairs
    WINDOW same_code AS (PARTITION BY naf2025)
    QUALIFY row_number() OVER (PARTITION BY naf2025 ORDER BY establishments DESC, nace_rev2) = 1
    ORDER BY naf2025
) TO '{output}' (HEADER)
"""


def main() -> None:
    import duckdb

    connection = duckdb.connect()
    connection.execute("SET threads = 1; SET memory_limit = '700MB'")
    connection.execute(QUERY.format(output=OUTPUT), [sys.argv[1]])


if __name__ == "__main__":
    main()
