from pathlib import Path


def env():
    lines = Path(__file__).with_name(".env").read_text(encoding="utf-8").splitlines()
    return dict(l.strip().split("=", 1) for l in lines if "=" in l and not l.startswith("#"))
