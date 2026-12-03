"""Read a sequence of Flink SQL batch SELECT results in tableau format."""
import re


def result_tables(output, headers):
    """Require one complete result per SELECT and keep every returned row."""
    names = iter(headers)
    table = next(names, None)
    tables = {name: [] for name in headers}
    in_table = False
    for line in output.splitlines():
        if re.fullmatch(r'Empty set(?: \([^)]+\))?', line):
            if table is None or in_table:
                raise ValueError('Unexpected empty SELECT result')
            table = next(names, None)
        elif line.startswith('|'):
            if table is None or not line.endswith('|'):
                raise ValueError(f'Unexpected or truncated SQL row: {line}')
            cells = [cell.strip() for cell in line[1:-1].split('|')]
            if not in_table:
                if cells != headers[table]:
                    raise ValueError(f'{table}: unexpected columns {cells}')
                in_table = True
            elif len(cells) == len(headers[table]):
                tables[table].append(cells)
            else:
                raise ValueError(f'{table}: incomplete or extra columns {cells}')
        else:
            footer = re.fullmatch(r'(\d+) rows? in set(?: \([^)]+\))?', line)
            if footer:
                if not in_table or int(footer[1]) != len(tables[table]):
                    raise ValueError(f'{table}: SQL row count differs from output')
                in_table = False
                table = next(names, None)
    if table is not None:
        raise ValueError(f'{table}: missing or incomplete SELECT result')
    return tables
