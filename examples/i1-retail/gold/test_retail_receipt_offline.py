"""Offline checks for the receipt helpers shipped with the Retail example."""
import unittest

import retail_receipt as receipt


class RetailReceiptOfflineTest(unittest.TestCase):
    def test_digest_is_stable_for_equivalent_mappings(self):
        self.assertEqual(receipt.digest({'a': 1, 'b': 2}), receipt.digest({'b': 2, 'a': 1}))
        self.assertNotEqual(receipt.digest({'a': 1}), receipt.digest({'a': 2}))

    def test_lsn_orders_numeric_parts(self):
        self.assertLess(receipt.lsn('0/FFFF'), receipt.lsn('1/0'))
        with self.assertRaises(ValueError):
            receipt.lsn('not-an-lsn')


if __name__ == '__main__':
    unittest.main()
