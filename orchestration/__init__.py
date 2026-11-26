from dagster import Definitions, asset


@asset
def lakehouse_health_check() -> str:
    """Placeholder asset for Phase 1 foundation verification."""
    return "Lakehouse foundation healthy"


defs = Definitions(assets=[lakehouse_health_check])
