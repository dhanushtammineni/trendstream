import unittest
from collections import Counter
from unittest.mock import Mock

from intelligence.anomalies import detect
from intelligence.distribution import distribution
from intelligence.sentiment import classify, preprocess
from intelligence.matching import decode_event


class SentimentTests(unittest.IsolatedAsyncioTestCase):
    async def test_batched_cache_status_and_failure(self):
        inputs = [dict(language="en", body="Hello @one"), dict(language="en", body="Hello @two"),
                  dict(language="other", body="Bonjour"), dict(language=None, body="ok"),
                  dict(language="en", body="  ")]
        classifier = Mock(return_value=[[.01, .09, .9]])
        cached = {}
        output = await classify(inputs, classifier, cached)
        self.assertEqual(output, await classify(inputs, classifier, cached))
        classifier.assert_called_once_with(["Hello @user"])
        self.assertEqual([row[2] for row in output], ["positive"] * 2 + ["unavailable"] * 3)
        self.assertEqual([row[1] for row in output[2:]], ["unsupported", "unknown_language", "empty"])
        for broken in (None, Mock(side_effect=RuntimeError()), Mock(return_value=[[0, 0, float("nan")]])):
            self.assertEqual((await classify(inputs[:1], broken, {}))[0][1:], ("failed", "unavailable", None))

    def test_preprocessing_and_language(self):
        self.assertEqual(preprocess("a   https://example.org @bob 😃"), "a http @user 😃")
        for langs, expected in [(["en-GB"], "en"), (["en", "fr"], "other"), ([], None), (["de"], "other")]:
            event = dict(time_us=1, did="did:plc:test", commit=dict(collection="app.bsky.feed.post",
                         operation="create", rkey="r", record=dict(text="Hi", langs=langs)))
            self.assertEqual(decode_event(event).language, expected)

    def test_distribution(self):
        d = distribution(Counter(positive=6, negative=2, neutral=2), 20)
        self.assertEqual((d["coverage"], d["net"], d["unavailable"]), (.5, .4, 10))
        self.assertEqual(d["shares"]["neutral"], .2)
        self.assertIsNone(distribution(Counter(), 3)["net"])


def point(n, negative=0, missing=0):
    return dict(total=n, **distribution(Counter(positive=n-negative-missing, negative=negative), n))


class AnomalyTests(unittest.TestCase):
    def test_zero_variance_sparse_missing_and_roles(self):
        history = [point(20)] * 12
        for role, kind in [("competitor", "competitor_surge"), ("focal", "mention_surge")]:
            self.assertEqual(next(detect(history, point(50), role))[0], kind)
        self.assertEqual(next(detect(history, point(0), "focal"))[0], "mention_drop")
        for past in (history[:5], history + [None], [point(1)] * 12):
            self.assertFalse(list(detect(past, point(100), "focal")))
        self.assertFalse(list(detect(history, None, "focal")))
        self.assertFalse(list(detect(history, point(24), "focal")))

    def test_negative_shift_with_robust_baseline(self):
        history = [point(20)] * 11 + [point(20, 20)]
        self.assertEqual([r[0] for r in detect(history, point(20, 12), "focal")],
                         ["negative_spike", "net_shift"])
        self.assertFalse(list(detect(history, point(20, 12, 6), "focal")))
