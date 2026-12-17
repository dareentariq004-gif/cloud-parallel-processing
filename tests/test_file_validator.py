import unittest

from application.file_validator import validate_file

class TestFileValidator(unittest.TestCase):

    def test_csv(self):
        valid, _ = validate_file("trips.csv", 100)
        self.assertTrue(valid)

    def test_json(self):
        valid, _ = validate_file("trips.json", 100)
        self.assertTrue(valid)

    def test_parquet(self):
        valid, _ = validate_file("trips.parquet", 100)
        self.assertTrue(valid)

    def test_unsupported(self):
        valid, _ = validate_file("trips.exe", 100)
        self.assertFalse(valid)

    def test_empty_file(self):
        valid, _ = validate_file("trips.csv", 0)
        self.assertFalse(valid)


if __name__ == "__main__":
    unittest.main()
