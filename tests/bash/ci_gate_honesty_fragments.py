from pathlib import Path


def read_required_fragments(path: Path) -> tuple[str, ...]:
    fragments = tuple(
        line
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    )
    if not fragments:
        raise ValueError(
            f"{path}: required runner fragment list must contain at least one nonblank fragment"
        )
    return fragments
