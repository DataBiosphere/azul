from azul.auth import (
    APITokenAuthentication,
    AccessTokenAuthentication,
    ExchangedAccessTokenAuthentication,
    UnverifiedAPITokenAuthentication,
    UnverifiedAccessTokenAuthentication,
)
from azul.lib.attrs import (
    devolve,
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


class TestAuthenticationStr(AzulUnitTestCase):
    access_token = 'ya29.' + 'x' * 20
    redacted_access_token = 'ya29.xREDACTEDx'

    apit = 'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl'
    redacted_apit = 'eyJhbGciOiJIUzI1NiJ9.eREDACTED.cREDACTED'

    def _at_auth(self) -> AccessTokenAuthentication:
        return AccessTokenAuthentication(token=self.access_token,
                                         identity='123',
                                         expiration=42,
                                         service_account=False)

    def _apit_auth(self) -> APITokenAuthentication:
        return APITokenAuthentication(token=self.apit,
                                      identity='123',
                                      jti='7',
                                      iat=41)

    def test_unverified(self):
        for cls, token, redacted_token in [
            (UnverifiedAccessTokenAuthentication, self.access_token, self.redacted_access_token),
            (UnverifiedAPITokenAuthentication, self.apit, self.redacted_apit)
        ]:
            with self.subTest(cls=cls.__name__):
                auth = cls(token)
                self.assertEqual(f'{cls.__name__}(token={redacted_token!r})', str(auth))
                # Only the string representation is redacted
                self.assertEqual(f'{cls.__name__}(token={token!r})', repr(auth))

    def test_access_token(self):
        # A private field is rendered under the name of its parameter
        self.assertEqual(
            f'AccessTokenAuthentication('
            f'token={self.redacted_access_token!r}, '
            f'identity={"123"!r}, '
            f'expiration=42, '
            f'service_account=False)',
            str(self._at_auth())
        )

    def test_api_token(self):
        self.assertEqual(
            f'APITokenAuthentication('
            f'token={self.redacted_apit!r}, '
            f'identity={"123"!r}, '
            f'jti={"7"!r}, '
            f'iat=41)',
            str(self._apit_auth())
        )

    def test_exchanged_access_token(self):
        # A nested authentication is redacted, too
        auth = devolve(ExchangedAccessTokenAuthentication,
                       self._at_auth(),
                       apit=self._apit_auth())
        self.assertEqual(
            f'ExchangedAccessTokenAuthentication('
            f'token={self.redacted_access_token!r}, '
            f'identity={"123"!r}, '
            f'expiration=42, '
            f'service_account=False, '
            f'apit={self._apit_auth()})',
            str(auth)
        )
        self.assertNotIn(self.access_token, str(auth))
        self.assertNotIn(self.apit, str(auth))
