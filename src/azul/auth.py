from abc import (
    ABCMeta,
    abstractmethod,
)
from typing import (
    Final,
)
import unicodedata

import attr

from azul import (
    config,
)
from azul.lib.strings import (
    looks_like_access_token,
    looks_like_redactable_jwt,
    redact,
)


class UnverifiedAuthentication(metaclass=ABCMeta):
    """
    An authentication claim that hasn't been verified yet, such as a bearer
    token in an HTTP request.
    """

    @abstractmethod
    def identity(self) -> str:
        """
        A string uniquely identifying the authenticated entity, for at least
        some period of time.
        """
        raise NotImplementedError

    @abstractmethod
    def as_http_header(self) -> str:
        """
        A string representing the authenticated entity as an HTTP header
        name/value pair. Raises NotImplementedError if the authentication format
        does not support such a representation.
        """
        raise NotImplementedError

    @abstractmethod
    def __str__(self) -> str:
        """
        A redacted string representation that's safe to use in logs. Clients
        shouldn't call this method directly but use ``str()`` instead. To obtain
        an unredacted string representation, clients should use ``repr()``.
        Concrete subclasses must implement this method.
        """
        raise NotImplementedError


class UnexpectedTokenSyntaxError(Exception):
    """
    A bearer token is neither a JWT nor an OAuth 2.0 access token.
    """


@attr.s(auto_attribs=True, frozen=True)
class UnverifiedBearerTokenAuthentication(UnverifiedAuthentication,
                                          metaclass=ABCMeta):
    token: str

    @classmethod
    def for_token(cls, token: str) -> UnverifiedBearerTokenAuthentication:
        """
        :raise UnexpectedTokenSyntaxError: if the given token has the syntax of
                                           neither kind of bearer token
        """
        if looks_like_redactable_jwt(token):
            return UnverifiedPersonalAccessTokenAuthentication(token)
        elif looks_like_access_token(token):
            return UnverifiedAccessTokenAuthentication(token)
        else:
            # Omitting the token because it can't be redacted
            raise UnexpectedTokenSyntaxError

    def identity(self) -> str:
        return self.token

    def as_http_header(self) -> str:
        return f'Authorization: Bearer {self.token}'

    def __str__(self) -> str:
        return f'{type(self).__name__}(token={redact(self.token, fullmatch=True)!r})'


class UnverifiedAccessTokenAuthentication(UnverifiedBearerTokenAuthentication):
    pass


class UnverifiedPersonalAccessTokenAuthentication(UnverifiedBearerTokenAuthentication):
    pass


class Authentication(UnverifiedAuthentication, metaclass=ABCMeta):
    """
    A verified authentication claim. Using separate types to represent verified
    and unverified claims lets us enlist the help of the type checker to ensure
    that unverified claims don't penetrate the lower layers of the application.
    """
    pass


@attr.s(auto_attribs=True, frozen=True, kw_only=True)
class AccessTokenAuthentication(Authentication, UnverifiedAccessTokenAuthentication):
    """
    A verified access token, along with the identity of the user or service
    account it was issued to, and its expiration.
    """
    _identity: str

    #: The Unix timestamp after which the token expires
    expiration: int

    #: True if the token was issued to a service account, False if it was
    #: issued to a user
    service_account: bool

    def identity(self) -> str:
        return self._identity

    def __str__(self) -> str:
        return (f'{type(self).__name__}('
                f'token={redact(self.token, fullmatch=True)!r}, '
                f'identity={self._identity!r}, '
                f'expiration={self.expiration!r}, '
                f'service_account={self.service_account!r})')


@attr.s(auto_attribs=True, frozen=True, kw_only=True)
class PersonalAccessTokenAuthentication(Authentication, UnverifiedPersonalAccessTokenAuthentication):
    """
    A verified APAT, along with the identity of the user it was minted for and
    its JWT ID.
    """
    _identity: str

    #: The APAT's `jti` claim, if present
    jti: str | None

    def identity(self) -> str:
        return self._identity

    def __str__(self) -> str:
        return (f'{type(self).__name__}('
                f'token={redact(self.token, fullmatch=True)!r}, '
                f'identity={self._identity!r}, '
                f'jti={self.jti!r})')


@attr.s(auto_attribs=True, frozen=True, kw_only=True)
class ExchangedAccessTokenAuthentication(AccessTokenAuthentication):
    """
    A verified access token that this application obtained in exchange for a
    verified APAT.
    """
    #: The APAT the access token was obtained in exchange for
    apat: PersonalAccessTokenAuthentication

    def __str__(self) -> str:
        return (f'{type(self).__name__}('
                f'token={redact(self.token, fullmatch=True)!r}, '
                f'identity={self.identity()!r}, '
                f'expiration={self.expiration!r}, '
                f'service_account={self.service_account!r}, '
                f'apat_jti={self.apat.jti!r})')


@attr.s(auto_attribs=True, frozen=True)
class HMACAuthentication(Authentication):
    key_id: str

    def identity(self) -> str:
        return self.key_id

    def as_http_header(self) -> str:
        raise NotImplementedError

    def __str__(self) -> str:
        # Nothing to redact
        return repr(self)


class _IndexerAuthentication(Authentication):

    def identity(self) -> str:
        return config.ServiceAccount.indexer.id(config)

    def as_http_header(self) -> str:
        raise NotImplementedError

    def __repr__(self) -> str:
        return f'{type(self).__name__}(identity={self.identity()!r})'

    def __str__(self) -> str:
        # Nothing to redact
        return repr(self)


indexer_authentication: Final = _IndexerAuthentication()

del _IndexerAuthentication


def rfc6749_nqschar(value: str) -> str:
    """
    Make the given string consist only of the characters in the NQSCHAR
    production of RFC 6749, Appendix A, i.e., printable ASCII other than double
    quote and backslash, by transliterating it to ASCII, substituting double
    quotes, backslashes and whitespace, and dropping any remaining characters
    that aren't permitted. RFC 6749 uses that production for the `error` and
    `error_description` parameters. RFC 6750, section 3 restricts the attributes
    of the same name in a `WWW-Authenticate` header to the same characters.

    https://www.rfc-editor.org/rfc/rfc6749#appendix-A

    >>> rfc6749_nqschar('Zoë said "C:\\\\x"\\n¿ok?')
    "Zoe said 'C:/x' ok?"
    """
    ascii_value = unicodedata.normalize('NFKD', value).encode('ascii', 'ignore')
    return ascii_value.translate(_nqschar_table, _nqschar_delete).decode('ascii')


#: Substitutes the ASCII characters outside of NQSCHAR that have a permitted
#: counterpart
#:
_nqschar_table = bytes.maketrans(b'"\\\t\n\r', b"'/   ")

#: The remaining ASCII characters outside of NQSCHAR, i.e., the control
#: characters. Since `bytes.translate` deletes before it substitutes, this must
#: exclude the whitespace substituted by the above table.
#:
_nqschar_delete = bytes(b for b in range(0x20) if b not in b'\t\n\r') + b'\x7f'
