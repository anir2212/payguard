"""Unit tests for the dead-letter checker's pure evaluation.

    python3 -m unittest bench/dlq_broker/test_check.py
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import check  # noqa: E402

M1_AT = {"partition": 2, "offset": 11}
M2_AT = {"partition": 2, "offset": 12}


def copy(value: bytes, at: dict, consumer: str, **override) -> dict:
    headers = {"dlq.original.topic": check.SOURCE, "dlq.original.partition": str(at["partition"]),
               "dlq.original.offset": str(at["offset"]), "dlq.error.class": "JSONDecodeError",
               "dlq.consumer": consumer}
    headers.update(override)
    return {"key_hex": check.KEY.hex(), "value_hex": value.hex(), "headers": headers}


def four() -> list[dict]:
    return [copy(check.M1, M1_AT, "feature_stream"), copy(check.M1, M1_AT, "case_stream"),
            copy(check.M2, M2_AT, "feature_stream"), copy(check.M2, M2_AT, "case_stream")]


class D2(unittest.TestCase):
    def test_four_correct_copies_hold(self):
        self.assertTrue(check.d2_holds(four(), M1_AT, M2_AT)[0])

    def test_a_missing_consumer_copy_fails(self):
        self.assertFalse(check.d2_holds(four()[1:], M1_AT, M2_AT)[0])

    def test_altered_bytes_fail(self):
        records = four()
        records[0]["value_hex"] = b"{not json".hex()
        self.assertFalse(check.d2_holds(records, M1_AT, M2_AT)[0])

    def test_wrong_original_topic_fails(self):
        records = four()
        records[3] = copy(check.M2, M2_AT, "case_stream", **{"dlq.original.topic": "other"})
        self.assertFalse(check.d2_holds(records, M1_AT, M2_AT)[0])

    def test_empty_error_class_fails(self):
        records = four()
        records[2] = copy(check.M2, M2_AT, "feature_stream", **{"dlq.error.class": ""})
        self.assertFalse(check.d2_holds(records, M1_AT, M2_AT)[0])

    def test_an_extra_record_fails(self):
        records = four() + [copy(check.M1, M1_AT, "case_stream")]
        self.assertFalse(check.d2_holds(records, M1_AT, M2_AT)[0])


class Helpers(unittest.TestCase):
    def test_duplicate_copies_are_counted_not_rejected(self):
        records = [copy(check.M3, M1_AT, "case_stream")] * 2
        self.assertEqual(check.copies_of(records, M1_AT, check.M3)["case_stream"], 2)

    def test_metrics_parse(self):
        text = ('# HELP x\npayguard_dead_letter_records_total{consumer="case_stream"} 2\n'
                'payguard_dead_letter_write_failures_total{consumer="case_stream"} 0\n')
        self.assertEqual(check.parse_metrics(text), {
            "payguard_dead_letter_records_total": 2.0,
            "payguard_dead_letter_write_failures_total": 0.0})

    def test_halt_must_name_the_offset_exactly(self):
        line = ("case_stream: HALT: dead-letter write to payguard.authorization.dlq failed (x) "
                "for topic=payguard.authorization partition=2 offset=14 error=JSONDecodeError")
        self.assertTrue(check.halt_logged(line, 14))
        self.assertFalse(check.halt_logged(line, 1))
        self.assertFalse(check.halt_logged(line.replace("HALT", "ok"), 14))

    def test_sentinels_found(self):
        self.assertEqual(check.leaked("x SENTINEL-M3 y"), ["SENTINEL-M3"])
        self.assertEqual(check.leaked("offset=4 error=JSONDecodeError"), [])


if __name__ == "__main__":
    unittest.main()
