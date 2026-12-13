"""telemetry-dashboard — launches the Streamlit app (uv run telemetry-dashboard)."""
from __future__ import annotations

import sys
from pathlib import Path


def main():
    from streamlit.web import cli as stcli
    app = Path(__file__).resolve().parent / "app.py"
    sys.argv = ["streamlit", "run", str(app)] + sys.argv[1:]
    sys.exit(stcli.main())


if __name__ == "__main__":
    main()
