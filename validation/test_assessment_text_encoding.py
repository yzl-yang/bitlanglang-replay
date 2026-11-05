from __future__ import annotations

import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ASSESSMENT_ARTIFACTS = (
    ROOT / "validation" / "FULL_TRADE_ASSESSMENT_PIPELINE.md",
    ROOT / "validation" / "assess_full_trade_dataset.py",
    ROOT / "validation" / "test_assess_full_trade_dataset.py",
    ROOT / "validation" / "full_history_contract.py",
    ROOT / "validation" / "build_full_history_classification.py",
    ROOT / "validation" / "validate_full_trade_events.py",
    ROOT / "validation" / "validate_history_surface.py",
)


def _suspicious_unicode(text: str) -> list[str]:
    issues: list[str] = []
    if "\ufffd" in text:
        issues.append("contains Unicode replacement character U+FFFD")
    if any(0x80 <= ord(character) <= 0x9F for character in text):
        issues.append("contains a C1 control character typical of mojibake")
    if any(0xE000 <= ord(character) <= 0xF8FF for character in text):
        issues.append("contains a private-use character typical of broken console decoding")
    # Common results of interpreting UTF-8 as Latin-1 or repeatedly decoding
    # Chinese text with a legacy Windows code page. Construct them from code
    # points so this test does not contain the bad glyphs it is meant to catch.
    common_fragments = (
        chr(0x00C2),
        chr(0x00C3),
        "".join(chr(value) for value in (0x951F, 0x65A4, 0x62F7)),
    )
    if any(fragment in text for fragment in common_fragments):
        issues.append("contains a common mojibake fragment")
    return issues


class AssessmentTextEncodingTests(unittest.TestCase):
    def test_assessment_sources_are_strict_utf8_without_mojibake(self) -> None:
        for path in ASSESSMENT_ARTIFACTS:
            with self.subTest(path=path.name):
                raw = path.read_bytes()
                self.assertFalse(raw.startswith(b"\xef\xbb\xbf"), "UTF-8 BOM is not expected")
                text = raw.decode("utf-8", errors="strict")
                self.assertEqual(_suspicious_unicode(text), [])

    def test_chinese_document_has_known_good_text(self) -> None:
        path = ROOT / "validation" / "FULL_TRADE_ASSESSMENT_PIPELINE.md"
        text = path.read_text(encoding="utf-8", errors="strict")
        self.assertIn("# 全量交割单评估（assessment）流程", text)
        self.assertIn("原始 4,808 笔数据", text)
        self.assertIn("负持仓时长：不重排、不丢事件", text)
        self.assertIn("本文档使用不带 BOM 的 UTF-8 编码保存", text)


if __name__ == "__main__":
    unittest.main()
