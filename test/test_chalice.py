from azul.chalice import (
    ReauthorizationRequiredError,
    UnusableBearerAccessTokenError,
    UnusableBearerPersonalAccessTokenError,
)
from azul.logging import (
    configure_test_logging,
)
from azul_test_case import (
    AzulUnitTestCase,
)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging()


class TestBearerTokenErrors(AzulUnitTestCase):

    def test_messages(self):
        """
        The classes that group unusable bearer tokens don't supply a message,
        so every leaf must supply one of its own. A leaf that doesn't would only
        fail once a request triggers it.
        """
        groups = [
            UnusableBearerAccessTokenError,
            UnusableBearerPersonalAccessTokenError,
            ReauthorizationRequiredError
        ]

        def leaves(cls: type) -> list[type]:
            subclasses: list[type] = cls.__subclasses__()
            if subclasses:
                return [leaf for subclass in subclasses for leaf in leaves(subclass)]
            else:
                return [cls]

        for cls in {leaf for group in groups for leaf in leaves(group)}:
            with self.subTest(cls=cls.__name__):
                error = cls(cause=Exception())
                self.assertNotEqual('', str(error))
