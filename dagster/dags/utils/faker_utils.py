# utils/faker_utils.py
from faker import Faker
from faker.providers import BaseProvider
import random
import os
from .config import FAKER_LOCALE


def get_faker(seed: int = None):
    """Retourne un Faker initialisé (stateless)."""
    fake = Faker(FAKER_LOCALE)
    if seed is not None:
        Faker.seed(seed)
        random.seed(seed)
    return fake


class RetailProvider(BaseProvider):
    def product_category(self):
        return random.choices(
            ["Épicerie", "Électronique", "Textile", "Maison", "Beauté"],
            weights=[30, 20, 20, 15, 15]
        )[0]

    def brand(self, category):
        brands = {
            "Épicerie": ["Carrefour", "Monoprix", "BioCoop", "Lidl"],
            "Électronique": ["Apple", "Samsung", "Sony", "Logitech"],
            "Textile": ["Zara", "H&M", "Nike", "Adidas"],
        }
        return random.choice(brands.get(category, ["Generic"]))