"""Small scoring arithmetic tests. No field labels or predictions involved."""
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
from m14 import human_review as review


class ReviewTest(unittest.TestCase):
    def test_metrics(self):
        data = review.classify(review.LABELS + ["exclude"], ["neutral","neutral","positive","negative"])
        self.assertEqual(data["matrix"], [[0,1,0],[0,1,0],[0,0,1]])
        self.assertAlmostEqual(data["accuracy"], 2/3)
        self.assertAlmostEqual(data["macro_f1"], 5/9)
        self.assertEqual(data["classes"]["neutral"]["precision"], .5)
        self.assertEqual(data["classes"]["neutral"]["recall"], 1)

    def test_rank_cutoff(self):
        order = [list(range(11)), list(range(12))] + [list(range(10)) for _ in range(48)]
        gold = ["irrelevant"]*sum(map(len,order))
        for i in (1,10,11+11):
            gold[i] = "relevant"
        result = review.retrieval(gold,order,{str(i):list(range(10)) for i in range(50)})
        self.assertEqual(result["hit_at_5"], .5)
        self.assertEqual(result["pooled_recall_at_10"], .25)
        self.assertEqual(result["mrr_at_10"], .25)
        self.assertEqual(result["empty"], 48)
        self.assertIsNone(result["full_mrr"])

    def test_pool(self):
        from m14.review_pool import pool
        raw = dict(documents=[dict(index=i,text="topic" if i in (0,11) else "other")
                              for i in range(410)],
                   queries=[dict(query=f"topic {i}") for i in range(50)])
        ranks = {str(i):list(range(10)) for i in range(50)}
        forms, order = pool(raw, ranks)
        self.assertEqual((forms,order),pool(raw,ranks))
        for row, ids in zip(forms,order):
            self.assertEqual(set(row),{"query","candidates"})
            self.assertEqual(set(ids),set(range(10)) | {11})
            self.assertEqual(len(ids),11)

    def test_partial_pool_rejected(self):
        ranks = {str(i):list(range(10)) for i in range(50)}
        with self.assertRaisesRegex(ValueError,"Unjudged"):
            review.retrieval([None]*500,list(ranks.values()),ranks)

    def test_missing(self):
        with TemporaryDirectory(dir="data/m14") as folder, patch.object(review,"ROOT",Path(folder)):
            with patch.object(review,"dataset",return_value=("test",[("","example")],review.LABELS)):
                with self.assertRaisesRegex(ValueError,"independent"):
                    review.run("sentiment","score",True)


if __name__ == "__main__":
    unittest.main()
