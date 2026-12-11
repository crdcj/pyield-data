"""Falha se o último release não tiver todos os pregões da janela de atualização.

O pregão mais recente da janela é ignorado: o agendador do GitHub atrasa os jobs
em várias horas, e este check pode rodar antes de alguma atualização ter buscado
o dia. Só um atraso de mais de um pregão vira alarme.
"""

import sys

from update import DATASETS, dates_to_update, missing_dates


def main() -> None:
    dates = dates_to_update()[:-1]
    missing = [
        f"{dataset.name}@{date}"
        for dataset in DATASETS
        for date in missing_dates(dataset, dates)
    ]
    if missing:
        sys.exit(f"Missing data: {', '.join(missing)}")
    print(f"All datasets complete from {dates[0]} to {dates[-1]}.")


if __name__ == "__main__":
    main()
