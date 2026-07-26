"""Tests for lightweight content postprocessing text repairs."""

import os
import sys
import unittest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.argv[0] = os.path.join(REPO_ROOT, "src", "main.py")
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))

from content.postprocess_text import repair_inline_escaped_footnote_defs  # noqa: E402


class ContentPostprocessTextTests(unittest.TestCase):
    def test_repair_inline_escaped_footnote_definition_between_split_paragraphs(self) -> None:
        text = (
            "тибындагы төрки телләр-\\[^58\\]: Тенишев Э. Р. Строй саларского языка. "
            "«Наука», М., 1976, 70 б.\n\n"
            "дәгечәрәк о — ө гә, аннан соң у — ү гә күчкәннәр.\n\n"
            "Соңрак шул чыганак кабат искә алына[^58].\n"
        )

        fixed, repaired = repair_inline_escaped_footnote_defs(text)

        self.assertEqual(1, repaired)
        self.assertEqual(
            (
                "тибындагы төрки телләрдәгечәрәк о — ө гә, аннан соң у — ү гә күчкәннәр.\n\n"
                "[^58]: Тенишев Э. Р. Строй саларского языка. «Наука», М., 1976, 70 б.\n\n"
                "Соңрак шул чыганак кабат искә алына[^58].\n"
            ),
            fixed,
        )

    def test_repair_inline_escaped_footnote_definition_skips_regular_footnote_block(self) -> None:
        text = "текст\n\n[^1]: дөрес искәрмә\n"

        fixed, repaired = repair_inline_escaped_footnote_defs(text)

        self.assertEqual(0, repaired)
        self.assertEqual(text, fixed)

    def test_repair_requires_reference_and_missing_definition(self) -> None:
        without_reference = "сүз-\\[^1\\]: искәрмә\n\nдәвам.\n"
        with_definition = (
            "сүз-\\[^1\\]: искәрмә\n\nдәвам [^1].\n\n[^1]: гамәлдәге искәрмә\n"
        )

        self.assertEqual((without_reference, 0), repair_inline_escaped_footnote_defs(without_reference))
        self.assertEqual((with_definition, 0), repair_inline_escaped_footnote_defs(with_definition))

    def test_repair_requires_lowercase_word_continuation(self) -> None:
        text = "сүз-\\[^1\\]: искәрмә\n\nДәвам [^1].\n"

        fixed, repaired = repair_inline_escaped_footnote_defs(text)

        self.assertEqual(0, repaired)
        self.assertEqual(text, fixed)

    def test_repair_is_idempotent_and_handles_multiple_definitions(self) -> None:
        text = (
            "беренче сүз-\\[^1\\]: беренче искәрмә\n\n"
            "дәвам итә [^1].\n\n"
            "икенче сүз-\\[^2\\]: икенче искәрмә\n\n"
            "дәвам итә [^2].\n"
        )

        fixed, repaired = repair_inline_escaped_footnote_defs(text)
        fixed_twice, repaired_twice = repair_inline_escaped_footnote_defs(fixed)

        self.assertEqual(2, repaired)
        self.assertEqual(0, repaired_twice)
        self.assertEqual(fixed, fixed_twice)
        self.assertIn("беренче сүздәвам итә [^1].\n\n[^1]: беренче искәрмә", fixed)
        self.assertIn("икенче сүздәвам итә [^2].\n\n[^2]: икенче искәрмә", fixed)

    def test_repair_skips_fenced_code(self) -> None:
        text = "```md\nсүз-\\[^1\\]: искәрмә\n\nдәвам [^1].\n```\n"

        fixed, repaired = repair_inline_escaped_footnote_defs(text)

        self.assertEqual(0, repaired)
        self.assertEqual(text, fixed)


if __name__ == "__main__":
    unittest.main()
