from dataclasses import dataclass


@dataclass(frozen=True)
class ProjectConfig:
    catalog: str
    schema: str

    @property
    def landing_root(self) -> str:
        return (
            f"/Volumes/{self.catalog}/"
            f"{self.schema}/landing"
        )

    @property
    def schema_root(self) -> str:
        return (
            f"/Volumes/{self.catalog}/"
            f"{self.schema}/system/schemas"
        )

    @property
    def checkpoint_root(self) -> str:
        return (
            f"/Volumes/{self.catalog}/"
            f"{self.schema}/system/checkpoints"
        )

    def table(self, table_name: str) -> str:
        return (
            f"{self.catalog}."
            f"{self.schema}."
            f"{table_name}"
        )