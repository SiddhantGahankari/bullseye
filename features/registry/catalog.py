"""Lightweight registry of feature definitions, types, descriptions and versions."""

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Literal

DataType = Literal["int", "float", "decimal", "string", "timestamp"]


@dataclass(frozen=True, slots=True)
class FeatureDefinition:
    """Definition and schema metadata for an individual feature.

    Attributes:
        name: Name of the feature (must be unique within a group).
        data_type: Logical data type of the feature.
        description: Human-readable documentation of what the feature computes.
        nullable: Whether None is a valid value (e.g. spread when quote is one-sided).
    """

    name: str
    data_type: DataType
    description: str
    nullable: bool = True

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("FeatureDefinition name must not be empty")
        valid_types = {"int", "float", "decimal", "string", "timestamp"}
        if self.data_type not in valid_types:
            raise ValueError(
                f"Invalid data_type {self.data_type!r}, expected one of {valid_types}"
            )


@dataclass(frozen=True, slots=True)
class FeatureGroupDefinition:
    """Group schema defining a set of features computed and versioned together.

    Attributes:
        name: Feature group identifier (e.g. 'market_microstructure').
        version: Integer version (bumped whenever calculation logic or schema changes).
        description: Description of the feature group's purpose.
        features: Mapping of feature name to FeatureDefinition.
    """

    name: str
    version: int
    description: str
    features: dict[str, FeatureDefinition]

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            raise ValueError("FeatureGroupDefinition name must not be empty")
        if self.version < 1:
            raise ValueError("version must be a positive integer")
        # Ensure mapping is clean dict copy
        object.__setattr__(self, "features", dict(self.features))

    def get_feature(self, name: str) -> FeatureDefinition | None:
        """Get a feature definition by name."""
        return self.features.get(name)

    def feature_names(self) -> list[str]:
        """List of feature names defined in this group."""
        return list(self.features.keys())


class FeatureRegistry:
    """Registry maintaining active and historical feature group definitions."""

    def __init__(self) -> None:
        self._groups: dict[tuple[str, int], FeatureGroupDefinition] = {}

    def register(self, group: FeatureGroupDefinition) -> None:
        """Register a feature group definition for a specific version.

        Raises:
            ValueError: If the (group_name, version) is already registered.
        """
        key = (group.name, group.version)
        if key in self._groups:
            raise ValueError(
                f"Feature group {group.name!r} version {group.version} "
                "already registered"
            )
        self._groups[key] = group

    def get(self, name: str, version: int) -> FeatureGroupDefinition | None:
        """Retrieve a specific version of a feature group."""
        return self._groups.get((name, version))

    def get_latest(self, name: str) -> FeatureGroupDefinition | None:
        """Retrieve the highest registered version of a feature group."""
        matching = [g for (g_name, _), g in self._groups.items() if g_name == name]
        if not matching:
            return None
        return max(matching, key=lambda g: g.version)

    def list_groups(self) -> list[FeatureGroupDefinition]:
        """List all registered feature group definitions."""
        return list(self._groups.values())

    def __contains__(self, item: tuple[str, int]) -> bool:
        return item in self._groups

    def __len__(self) -> int:
        return len(self._groups)

    def __iter__(self) -> Iterator[FeatureGroupDefinition]:
        return iter(self._groups.values())


# Standard Market Microstructure v1 definitions
MARKET_MICROSTRUCTURE_V1 = FeatureGroupDefinition(
    name="market_microstructure",
    version=1,
    description="Real-time order book and trade flow microstructure features",
    features={
        "vwap": FeatureDefinition(
            name="vwap",
            data_type="decimal",
            description="Volume-Weighted Average Price (notional / volume)",
            nullable=True,
        ),
        "open_price": FeatureDefinition(
            name="open_price",
            data_type="decimal",
            description="First trade price in the window",
            nullable=True,
        ),
        "high_price": FeatureDefinition(
            name="high_price",
            data_type="decimal",
            description="Highest trade price in the window",
            nullable=True,
        ),
        "low_price": FeatureDefinition(
            name="low_price",
            data_type="decimal",
            description="Lowest trade price in the window",
            nullable=True,
        ),
        "close_price": FeatureDefinition(
            name="close_price",
            data_type="decimal",
            description="Latest trade price in the window",
            nullable=True,
        ),
        "volume": FeatureDefinition(
            name="volume",
            data_type="int",
            description="Total units traded in the window",
            nullable=False,
        ),
        "trade_count": FeatureDefinition(
            name="trade_count",
            data_type="int",
            description="Number of trades executed in the window",
            nullable=False,
        ),
        "quote_count": FeatureDefinition(
            name="quote_count",
            data_type="int",
            description="Number of quotes observed in the window",
            nullable=False,
        ),
        "mid_price": FeatureDefinition(
            name="mid_price",
            data_type="decimal",
            description="Quote midpoint (bid_price + ask_price) / 2",
            nullable=True,
        ),
        "spread": FeatureDefinition(
            name="spread",
            data_type="decimal",
            description="Quoted bid-ask spread (ask_price - bid_price)",
            nullable=True,
        ),
        "trade_intensity": FeatureDefinition(
            name="trade_intensity",
            data_type="float",
            description="Trades per second across window duration",
            nullable=True,
        ),
        "volume_intensity": FeatureDefinition(
            name="volume_intensity",
            data_type="float",
            description="Volume per second across window duration",
            nullable=True,
        ),
    },
)

# Global default registry pre-loaded with standard groups
default_registry = FeatureRegistry()
default_registry.register(MARKET_MICROSTRUCTURE_V1)
