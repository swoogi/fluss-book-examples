"""Read all seven columns of the order-state batch query used in chapters 9–11."""
from flink_tableau import result_tables

COLUMNS = ('order_id', 'customer_id', 'order_status', 'amount', 'last_event_id',
           'order_version', 'last_event_time')


def order_rows(output):
    rows = result_tables(output, {'orders': list(COLUMNS)})['orders']
    result = []
    for fields in rows:
        timestamp = fields[-1].replace(' ', 'T').removesuffix('Z').removesuffix('.000')
        result.append('|'.join([*fields[:-1], timestamp + 'Z']))
    return sorted(result)
