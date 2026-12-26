"""The weekly check of the wheel's size (`scripts/wheel_size.py`)."""

from collections import Counter

import pytest
import wheel_size

NM = """\
0000000000001000 0000000000000010 t sqlparser::parser::Parser::parse_expr
0000000000001000 0000000000000010 T <sqlparser::ast::Expr as core::clone::Clone>::clone
0000000000002000 0000000000000020 t core::ptr::drop_glue::<alloc::vec::Vec<sqlparser::ast::Expr>>
0000000000003000 0000000000000040 t <core::iter::adapters::map::Map<I, F> as core::iter::Iterator>::next
0000000000004000 0000000000000100 t <timelake[1f2e3d]::table::Table>::append::{closure#0}
0000000000005000 0000000000000200 T ZSTD_compressBlock_fast
0000000000006000 0000000000000400 r timelake::TABLE
                 U memcpy
"""


def test_code_counts_for_the_crate_it_was_made_for() -> None:
    """Drop glue for a parser's types is in `core`, but it's there because of the parser."""
    assert wheel_size.by_crate(NM.splitlines()) == {
        "sqlparser": 0x30,
        "core": 0x40,
        "timelake": 0x100,
        "C and others": 0x200,
    }


@pytest.mark.parametrize(("size", "code", "said"), [(149.9, 0, ""), (150.1, 0, "::warning::"), (160.1, 1, "::error::")])
def test_a_wheel_is_reported_before_it_stops_a_release(
    size: float, code: int, said: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    crates = Counter({f"crate{i}": 1_000_000 for i in range(wheel_size.SHOWN + 5)})
    monkeypatch.setattr(wheel_size, "measure", lambda _: (size, crates))
    assert wheel_size.main(["dist/timelake.whl"]) == code
    out, err = capsys.readouterr()
    assert err.startswith(said)
    assert bool(err) == bool(said)
    assert f"**timelake.whl: {size} MB installed**" in out
    assert "| `5 others` | 5.00 |\n| `all code` | 30.00 |" in out
