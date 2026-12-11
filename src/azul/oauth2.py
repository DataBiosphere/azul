from abc import (
    ABCMeta,
    abstractmethod,
)
from collections.abc import (
    Sequence,
)
import json
import logging
from typing import (
    NotRequired,
    TypedDict,
)

import attr
from furl import (
    furl,
)
from google.auth.transport.urllib3 import (
    AuthorizedHttp,
)
import google.oauth2.credentials
import google.oauth2.service_account

from azul.http import (
    HasCachedHttpClient,
    HttpClient,
    HttpClientDecorator,
)
from azul.lib import (
    R,
)
from azul.lib.strings import (
    assert_redactable,
)
from azul.lib.types import (
    JSONTypedDict,
    is_of_type,
)

log = logging.getLogger(__name__)


class Authorization(JSONTypedDict):
    """
    The response from the authorization server's authorization endpoint
    (https://accounts.google.com/o/oauth2/v2/auth) in case the user has
    granted the authorization request. In a traditional authorization code
    flow, this information is encoded in the redirect URL as query
    parameters. With the Google Sign-In Javascript library, the callback is
    invoked with a JSON object of this shape, as documented in

    https://developers.google.com/identity/oauth2/web/reference/js-reference#CodeResponse
    """
    #: The authorization code, a temporary secret that indicates the user's
    #: consent, authorizing the application represented by the client ID to
    #: access resources owned by the user
    code: str
    #: Space-separated list of scopes granted by the user, which may be a subset
    #: of those requested by the application
    scope: str
    #: Optional, application-defined state that the authorization server passes
    #: through to from the request to the response
    state: NotRequired[str]


class TokenResponse(JSONTypedDict):
    access_token: str
    expires_in: int
    #: See `:attr:Authorization.scope`
    scope: str
    #: Should always be 'Bearer'
    token_type: str
    #: A JWT token identifying the user, only present if the authorization code
    #: was requested for the `openid` scope, and if the user granted that scope
    id_token: NotRequired[str]


class TokenForCodeResponse(TokenResponse):
    #: A long term secret that can be used to obtain more access tokens. Only
    #: present if the authorization code was requested with `prompt=consent` and
    #: `access_type=offline`.
    refresh_token: NotRequired[str]
    #: Only present when the user grants time-based access
    refresh_token_expires_in: NotRequired[int]


class TokenInfoResponse(TypedDict):
    """
    https://docs.cloud.google.com/docs/authentication/token-types

    Google documents `sub` only for user access tokens, and `email` only for
    tokens with the `https://www.googleapis.com/auth/userinfo.email` scope.
    """
    azp: str  # "713613812354-aelk662bncv14d319dk8juce9p11um00.apps.googleusercontent.com",
    aud: str  # "713613812354-aelk662bncv14d319dk8juce9p11um00.apps.googleusercontent.com",
    sub: NotRequired[str]  # "105096702580025601450",
    scope: NotRequired[str]  # "https://www.googleapis.com/auth/userinfo.email openid",
    exp: str  # "1689645319",
    expires_in: str  # "3511",
    email: NotRequired[str]  # "hannes@ucsc.edu",
    email_verified: NotRequired[str]  # "true",
    access_type: NotRequired[str]  # "online"


class InvalidAccessTokenError(Exception):
    """
    The authorization server rejected the OAuth 2.0 access token. It may be
    expired, revoked or forged.
    """


class InvalidAuthorizationCodeError(Exception):
    """
    The authorization server rejected the authorization code. It may be expired
    or already used, or the redirect URI may differ from the one used when the
    code was requested.
    """


class InvalidRefreshTokenError(Exception):
    """
    The authorization server rejected the refresh token. It may be expired or
    revoked.
    """


class OAuth2Client(HasCachedHttpClient):
    """
    A client for Google's implementation of the OAuth 2.0 authorization server
    API.
    """

    def token_for_code(self,
                       *,
                       authorization_code: str,
                       client_id: str,
                       client_secret: str,
                       redirect_uri: str | None = None
                       ) -> TokenForCodeResponse:
        """
        Obtain OAuth 2.0 tokens in exchange for an authorization code. This
        interaction is part of the authorization code flow.

        :param authorization_code: a temporary secret that indicates the user's
                                   consent, authorizing the application
                                   represented by the client ID to access
                                   resources owned by the user

        :param client_id: identifies the application authorized by the user

        :param client_secret: proof that the requestor is part of the application

        :param redirect_uri: the redirect URI that was used when the
                             ``authorization code`` was requested or None, if
                             the authorization code was requested without
                             specifying a redirect URI, e.g., when using the
                             Google Sign-In (GSI) library's authorizationCode
                             flow.
        """
        assert_redactable(authorization_code)
        assert_redactable(client_secret)
        if redirect_uri is None:
            # Undocumented but crucial (https://stackoverflow.com/a/48121098/4171119)
            redirect_uri = 'postmessage'
        fields = {
            'grant_type': 'authorization_code',
            'code': authorization_code,
            'client_id': client_id,
            'client_secret': client_secret,
            'redirect_uri': redirect_uri
        }
        url = furl('https://oauth2.googleapis.com/token')
        response = self._http_client.request('POST', str(url), fields=fields)
        # https://datatracker.ietf.org/doc/html/rfc6749#section-5.2
        if response.status == 400:
            response = json.loads(response.data)
            if response.get('error') == 'invalid_grant':
                raise InvalidAuthorizationCodeError
            else:
                assert False, ('Unexpected or absent error code', response)
        elif response.status == 200:
            response = json.loads(response.data)
            assert is_of_type(response, TokenForCodeResponse)
            assert response['token_type'] == 'Bearer'
            assert_redactable(response['access_token'])
            if 'refresh_token' in response:
                assert_redactable(response['refresh_token'])
            return response
        else:
            assert False, ('Unexpected status', response.status)

    def token_for_refresh(self,
                          *,
                          refresh_token: str,
                          client_id: str,
                          client_secret: str
                          ) -> TokenResponse:
        assert_redactable(refresh_token)
        assert_redactable(client_secret)
        fields = {
            'grant_type': 'refresh_token',
            'refresh_token': refresh_token,
            'client_id': client_id,
            'client_secret': client_secret,
        }
        url = furl('https://oauth2.googleapis.com/token')
        response = self._http_client.request('POST', str(url), fields=fields)
        # https://datatracker.ietf.org/doc/html/rfc6749#section-5.2
        if response.status == 400 and json.loads(response.data).get('error') == 'invalid_grant':
            raise InvalidRefreshTokenError
        else:
            assert response.status == 200, R(
                'Unexpected status of response from authorization server', response.status)
            response = json.loads(response.data)
            assert is_of_type(response, TokenResponse)
            assert response['token_type'] == 'Bearer'
            assert_redactable(response['access_token'])
            return response

    def token_info(self, access_token: str) -> TokenInfoResponse:
        assert_redactable(access_token)
        url = furl(url='https://www.googleapis.com/oauth2/v3/tokeninfo',
                   args=dict(access_token=access_token))
        response = self._http_client.request('GET', str(url))
        if response.status == 400:
            raise InvalidAccessTokenError('The authorization server rejected the access token')
        else:
            assert response.status == 200, R('Unexpected response status',
                                             response.status)
            response = json.loads(response.data)
            assert is_of_type(response, TokenInfoResponse)
            return response


TokenCredentials = google.oauth2.credentials.Credentials
ServiceAccountCredentials = google.oauth2.service_account.Credentials
ScopedCredentials = ServiceAccountCredentials | TokenCredentials


class CredentialsProvider(metaclass=ABCMeta):

    @abstractmethod
    def scoped_credentials(self) -> ScopedCredentials:
        raise NotImplementedError

    @abstractmethod
    def oauth2_scopes(self) -> Sequence[str]:
        raise NotImplementedError


@attr.s(auto_attribs=True, kw_only=True, frozen=True)
class CredentialedClient(HasCachedHttpClient):
    """
    Instances of this class have a cached, authenticating HTTP client.
    """

    credentials_provider: CredentialsProvider

    @property
    def credentials(self) -> ScopedCredentials:
        return self.credentials_provider.scoped_credentials()

    @property
    def service_account_credentials(self) -> ServiceAccountCredentials:
        credentials = self.credentials
        assert isinstance(credentials, ServiceAccountCredentials), R(
            'Expecting service account credentials', type(credentials)
        )
        return credentials

    # The AuthorizedHttp class declares the second constructor argument to be a
    # PoolManager instance but, except for __del__, doesn't actually use methods
    # from the latter, only those from RequestMethods, at least in the scenarios
    # we use AuthorizedHttp in. The AuthorizedHttp.__del__ method calls `clear`
    # on the wrapped instance, so this adapter only provides that.
    #
    class _PoolManagerAdapter(HttpClientDecorator):

        def clear(self):
            pass

    def _create_http_client(self) -> HttpClient:
        """
        A urllib3 HTTP client with OAuth 2.0 credentials
        """
        # By default, AuthorizedHTTP attempts to refresh the credentials on a
        # 401 response, which is never helpful. When using service account
        # credentials, a fresh token is obtained for every lambda invocation,
        # which will never persist long enough for the token to expire. User
        # tokens can expire, but attempting to refresh them raises
        # `google.auth.exceptions.RefreshError` due to the credentials not being
        # configured with (among other fields) the client secret.
        #
        return AuthorizedHttp(self.credentials,
                              self._PoolManagerAdapter(super()._create_http_client()),
                              refresh_status_codes=())
