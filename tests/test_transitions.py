"""Подавление «роста реестра»: публикация — не забвение.

За сутки IANA и RFC-editor добавляют десятки записей. Музею нужен момент, когда
живое становится мёртвым (Historic/Obsoleted), а не лента новинок: иначе очередь
кандидатов растёт быстрее, чем триаж успевает её разбирать (так и вышло — 12
кандидатов за сутки, все «новая запись»).
"""
from __future__ import annotations

import os
import tempfile
import unittest

from hubd.scan import Watcher, has_status_transition, parse_rfc_index

NS = 'xmlns="https://www.rfc-editor.org/rfc-index"'


def index(rows):
    body = "".join(
        "<rfc-entry><doc-id>%s</doc-id><title>%s</title>"
        "<current-status>%s</current-status>"
        "<publication-status>%s</publication-status>"
        "<stream>%s</stream></rfc-entry>" % row for row in rows)
    return ("<rfc-index %s>%s</rfc-index>" % (NS, body)).encode()


URL = "https://example.test/rfc-index.xml"


class TransitionTest(unittest.TestCase):
    def test_pure_addition_is_not_a_transition(self):
        before = parse_rfc_index(index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF")]))
        after = parse_rfc_index(index([
            ("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF"),
            ("RFC2", "New", "INFORMATIONAL", "INFORMATIONAL", "IETF"),
        ]))
        self.assertFalse(has_status_transition(before, after))

    def test_status_change_is_a_transition(self):
        before = parse_rfc_index(index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF")]))
        after = parse_rfc_index(index([("RFC1", "Old", "HISTORIC", "HISTORIC", "IETF")]))
        self.assertTrue(has_status_transition(before, after))

    def test_removal_is_a_transition(self):
        before = parse_rfc_index(index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF")]))
        after = parse_rfc_index(index([]))
        self.assertTrue(has_status_transition(before, after))


class SuppressionTest(unittest.TestCase):
    def test_growth_is_suppressed_and_state_updated(self):
        before = index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF")])
        after = index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF"),
                       ("RFC2", "New", "INFORMATIONAL", "INFORMATIONAL", "IETF")])
        with tempfile.TemporaryDirectory() as tmp:
            payload = {"body": after}
            watcher = Watcher(os.path.join(tmp, "scan.json"),
                              fetcher=lambda u, h: (200, {}, payload["body"]), min_interval=0)
            watcher.write_projection(URL, parse_rfc_index(before))
            watcher.state[URL] = {"hash": "старый", "checks": 1, "changes": 0}
            result = watcher.check(URL, store_body=False, projection="rfc-index-status",
                                   only_transitions=True)
            self.assertFalse(result["changed"])
            self.assertIn("рост реестра", result.get("suppressed", ""))
            self.assertIn("RFC2", watcher.read_projection(URL),
                          "проекция обновилась: иначе то же изменение придёт снова")

    def test_status_change_still_passes(self):
        before = index([("RFC1", "Old", "PROPOSED STANDARD", "PROPOSED STANDARD", "IETF")])
        after = index([("RFC1", "Old", "HISTORIC", "HISTORIC", "IETF")])
        with tempfile.TemporaryDirectory() as tmp:
            payload = {"body": after}
            watcher = Watcher(os.path.join(tmp, "scan.json"),
                              fetcher=lambda u, h: (200, {}, payload["body"]), min_interval=0)
            watcher.write_projection(URL, parse_rfc_index(before))
            watcher.state[URL] = {"hash": "старый", "checks": 1, "changes": 0}
            result = watcher.check(URL, store_body=True, projection="rfc-index-status",
                                   only_transitions=True)
            self.assertTrue(result["changed"])
            self.assertIn("HISTORIC", result["diff"])


if __name__ == "__main__":
    unittest.main()
