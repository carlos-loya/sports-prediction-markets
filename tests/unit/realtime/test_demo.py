"""The offline demo in the README does what it says."""

import runpy
from pathlib import Path

DEMO = Path(__file__).parents[3] / "scripts" / "demo_paper.py"


async def test_demo_runs(capsys):
    await runpy.run_path(str(DEMO))["main"]()
    lines = capsys.readouterr().out.splitlines()
    assert "paper order" in lines[0]
    assert "refused" in lines[2]
    assert "triggered" in lines[4]
    assert "refused" in lines[5]
