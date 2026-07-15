from typing import Type

from fs_core.products.data_product.data_product import DataProduct


class DataProductRegistry:
    """
    Registry of all available DataProducts.
    """

    def __init__(self):
        self._products: dict[str, Type[DataProduct]] = {}

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register(self, product_cls: Type[DataProduct]) -> None:
        """
        Register a DataProduct class.
        """

        name = product_cls.NAME

        if name in self._products:
            raise ValueError(f"DataProduct '{name}' is already registered.")

        self._products[name] = product_cls

    def unregister(self, name: str) -> None:
        self._products.pop(name, None)

    # ------------------------------------------------------------------
    # Lookup
    # ------------------------------------------------------------------

    def exists(self, name: str) -> bool:
        return name in self._products

    def get(self, name: str) -> Type[DataProduct]:
        return self._products[name]

    def get_all(self) -> list[Type[DataProduct]]:
        return list(self._products.values())

    def get_products(
        self,
        names: list[str] | None = None,
    ) -> list[type[DataProduct]]:

        if names is None:
            return list(self._products.values())

        missing = set(names) - self._products.keys()

        if missing:
            raise ValueError(f"Unknown DataProducts: {sorted(missing)}")

        return [self._products[name] for name in names]

    def list_features(
        self,
        product: str | None = None,
    ) -> list[str]:

        if product:

            instance = self.get(product)()

            return sorted(feature.name for feature in instance.features())

        features = []

        for product_cls in self._products.values():

            instance = product_cls()

            features.extend(feature.name for feature in instance.features())

        return sorted(features)

    # ------------------------------------------------------------------
    # Metadata
    # ------------------------------------------------------------------

    def product_names(self) -> list[str]:
        return sorted(self._products.keys())
