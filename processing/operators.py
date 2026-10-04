"""Flink operators. Importing this module needs PyFlink."""

from pyflink.common import Row, Types
from pyflink.datastream import OutputTag, ProcessFunction

from processing.decoding import RejectedRow, decode_row

REJECTED_TAG = OutputTag("rejected-market-events", Types.PICKLED_BYTE_ARRAY())


class DecodeMarketEvents(ProcessFunction):
    """Emits a MarketEventEnvelope per row, and sends bad rows to REJECTED_TAG."""

    def process_element(self, value: Row, ctx: ProcessFunction.Context):
        result = decode_row(value.as_dict())
        if isinstance(result, RejectedRow):
            yield REJECTED_TAG, result
        else:
            yield result
