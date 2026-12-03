from __future__ import annotations

from collections.abc import Sequence

#utility to print tables with aligned columns

def print_table(headers: Sequence[str], rows: Sequence[Sequence[object]]) -> None:
    values = [
        [str(value) for value in row]
        for row in rows
    ]
    widths = [
        max(
            [
                len(headers[index]),
                *(len(row[index]) for row in values),
            ]
        )
        for index in range(len(headers))
    ]

    print(
        "".join(
            header.ljust(widths[index] + 1)
            for index, header in enumerate(headers[:-1])
        )
        + headers[-1]
    )

    for row in values:
        print(
            "".join(
                value.ljust(widths[index] + 1)
                for index, value in enumerate(row[:-1])
            )
            + row[-1]
        )
