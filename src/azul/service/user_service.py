from collections.abc import (
    Callable,
    Mapping,
)
from copy import (
    deepcopy,
)
from datetime import (
    datetime,
    timezone,
)
import hashlib
import json
import logging
from time import (
    time,
)
from typing import (
    NotRequired,
    TYPE_CHECKING,
)
from uuid import (
    uuid4,
)

from cryptography.exceptions import (
    InvalidSignature,
)
from cryptography.hazmat.primitives.asymmetric.ec import (
    ECDSA,
    EllipticCurvePublicKey,
    SECP256R1,
)
from cryptography.hazmat.primitives.asymmetric.utils import (
    decode_dss_signature,
    encode_dss_signature,
)
from cryptography.hazmat.primitives.hashes import (
    SHA256,
)
from cryptography.hazmat.primitives.serialization import (
    load_der_public_key,
)
import jwt.algorithms
from jwt.algorithms import (
    ECAlgorithm,
)
from jwt.api_jwt import (
    PyJWT,
)
import jwt.exceptions
import jwt.types

from azul import (
    config,
)
from azul.auth import (
    AccessTokenAuthentication,
    ExchangedAccessTokenAuthentication,
    PersonalAccessTokenAuthentication,
    UnverifiedAccessTokenAuthentication,
    UnverifiedPersonalAccessTokenAuthentication,
)
from azul.deployment import (
    aws,
)
from azul.lib import (
    R,
    cached_property,
)
from azul.lib.attrs import (
    devolve,
)
from azul.lib.json import (
    redact_json,
)
from azul.lib.strings import (
    assert_redactable,
)
from azul.lib.time import (
    format_dcp2_datetime,
)
from azul.lib.types import (
    JSON,
    JSONTypedDict,
    json_untyped_dict,
)
from azul.oauth2 import (
    Authorization,
    InvalidAccessTokenError,
    InvalidRefreshTokenError,
    OAuth2Client,
    TokenForCodeResponse,
    TokenInfoResponse,
    TokenResponse,
)
from azul.resources import (
    NotInLambdaContextException,
    open_resource,
)

if TYPE_CHECKING:
    from mypy_boto3_dynamodb.type_defs import (
        AttributeValueTypeDef,
        PutItemInputTypeDef,
    )

log = logging.getLogger(__name__)


class ContractAcceptance(JSONTypedDict):
    #: The version of the contract the user accepted
    version: int
    #: The SHA-256 digest of the text of that version, in hexadecimal
    sha256: str


class AcceptedContract(ContractAcceptance):
    #: When the user accepted the contract, as formatted by
    #: :func:`format_dcp2_datetime`
    time: str


class StoredAccessToken(JSONTypedDict):
    #: An OAuth 2.0 access token this application obtained for the user
    access_token: str
    #: The Unix timestamp after which the access token expires
    expiration: int


class Session(JSONTypedDict):
    """
    The access tokens that descend from one authorization of this application by
    a user, i.e., from one completion of the authorization code flow, or, for
    the user's APAT session, those obtained in exchange for the user's APATs. A
    token never crosses from one session to another. This prevents a thief from
    using a stolen access token to perpetuate their access past the
    reauthorization limit.

    A client continues a session by presenting one of its access tokens to
    :meth:`UserService.refresh`. The APAT session is started or continued by
    :meth:`UserService.exchange_token`. A session ends when

    - its last access token expires

    - it exceeds the reauthorization limit, unless it is the APAT session,
      which is merely suspended

    - it is the APAT session and the user authorizes this application again

    - it is the earliest started of :attr:`UserService.max_sessions` non-APAT
      sessions when the user starts another one

    - the user revokes their APATs

    - the item representing the user expires

    Except in the last case, the session's access tokens that haven't expired
    are unregistered once the session ends, so that this application rejects
    them from then on. A session that exceeds the reauthorization limit is
    only dropped at the user's next authorization, so its access tokens remain
    usable until then.
    """
    #: The Unix timestamp of the authorization that started the session. For
    #: the APAT session, that of the user's most recent authorization.
    authorization_time: int
    #: The session's access tokens that haven't expired, oldest first
    access_tokens: list[StoredAccessToken]


class User(JSONTypedDict):
    """
    A user of this application, as represented by an item in the table named
    by :attr:`UserService._user_table_name`. The item expires at the time given
    by `expiration`.
    """

    #: The issuer of the user's identity. Together with `sub`, it forms the key
    #: of the item representing the user, rather than an attribute of its own.
    iss: str

    #: The user's identity, unique within the issuer
    sub: str

    #: The OAuth 2.0 refresh token used to obtain new access tokens. It stems
    #: from the user's most recent authorization of this application and is
    #: used for all of the user's sessions, not just the one started by that
    #: authorization.
    refresh_token: str

    #: The user's email address from the ID token
    email: str

    #: Whether the email address has been verified by the identity provider
    email_verified: bool

    #: The Unix timestamp after which the refresh token expires
    expiration: int

    #: The Unix timestamp of the user's most recent authorization of this
    #: application
    authorization_time: int

    #: The user's sessions, by ID. The APAT session is the one under
    #: :attr:`UserService.apat_session_id`, the ID of every other session is a
    #: random UUID. The item holds the sessions in a single attribute, as a JSON
    #: string.
    sessions: dict[str, Session]

    #: APATs with a jti below this value are considered revoked
    min_jti: int

    #: The jti to assign to the APAT requested next
    max_jti: int

    #: The Unix timestamp at which the item representing the user was created.
    #: Absent from items written before the introduction of this attribute.
    creation_time: NotRequired[int]

    #: The contracts the user accepted, by name
    accepted_contracts: dict[str, AcceptedContract]

    #: The version of the item the user was loaded from, 0 if that item was
    #: written before the introduction of versions, or absent if the user
    #: wasn't loaded from an item. Every write increments the item's version.
    #: An item is only written if its version is still the one it had when it
    #: was read, so that concurrent requests can't undo each other's changes.
    version: NotRequired[int]


def format_authorized_until(user: User) -> str:
    """
    When the given user's authorization lapses, as formatted by
    :func:`format_dcp2_datetime`. This is when the user's refresh token
    expires. The user's acceptance of contracts lapses along with it.
    """
    return format_dcp2_datetime(datetime.fromtimestamp(user['expiration'], timezone.utc))


class UnknownUserException(Exception):
    """
    This application has no record of the user, for example because the user
    never authorized this application or because the record expired.
    """


class ServiceAccountException(UnknownUserException):
    """
    The OAuth 2.0 access token belongs to a service account. A service account
    can't invoke the authorization code flow, so it is never a user of this
    application.
    """


class InvalidPersonalAccessTokenError(Exception):
    """
    The token is a JWT but not a usable APAT. Subclasses represent the specific
    reasons.
    """


class InauthenticPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The APAT is malformed or wasn't signed by this application.
    """


class ExpiredPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The APAT has expired.
    """


class OrphanedPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The item for the APAT's owner in the user table no longer exists, typically
    because it expired.
    """


class RevokedPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The APAT's JWT ID is absent or outside the range of JWT IDs that are valid
    for its user, typically because the user revoked the APAT.
    """


class SuspendedPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The most recent authorization of this application by the user the APAT was
    minted for is too long ago. The APAT becomes usable again once the user
    authorizes this application again.
    """


class DeauthorizedPersonalAccessTokenError(InvalidPersonalAccessTokenError):
    """
    The authorization server rejected the refresh token or the stored access
    token of the user the APAT was minted for, typically because the user's
    authorization of this application was revoked or has expired.
    """


class RejectedAccessTokenError(Exception):
    """
    The authorization server accepted the OAuth 2.0 access token but this
    application doesn't, because it was issued to a party this application
    doesn't accept tokens from, or because it is a user's access token that
    this application didn't obtain.
    """


class ReauthorizationLimitError(Exception):
    """
    The authorization of this application that started the session of the
    OAuth 2.0 access token is too long ago for the token to be refreshed or for
    an APAT to be minted with it.
    """


class UnknownSessionError(Exception):
    """
    The OAuth 2.0 access token doesn't belong to any of its user's non-APAT
    sessions. This can happen in the following rare or transitional
    situations:

    1) The token was obtained less than one hour before the introduction of
       sessions is deployed. This is transitional.

    2) The token makes it past verification in one request right after a second,
       concurrent request ends the session, but before that second request
       unregisters the token. This race is rare.
    """


class UserService:
    """
    Manages the users of this application and their credentials. A user is a
    person who authorized this application via the OAuth 2.0 authorization
    code flow, which yields a refresh token and an access token for the user.
    This class persists both, along with other information about the user. It
    verifies the access tokens presented to this application, including those
    of service accounts, obtains fresh access tokens for users, and mints,
    exchanges and revokes their personal access tokens (APATs).
    """

    #: The OAuth 2.0 scopes a user must grant when authorizing this
    #: application. The ``openid`` scope yields the ID token that identifies
    #: the user, the ``email`` scope the user's email address.
    #:
    required_oauth_scopes = {'openid', 'email'}

    #: The name of the DynamoDB table holding one item per user, keyed by the
    #: user's identity, a combination of the issuer and subject of the user's
    #: ID token.
    #:
    _user_table_name = config.dynamo_user_table_name
    user_key_attribute = 'identity'
    _user_key_separator = '#'
    user_ttl_attribute = 'expiration'
    assert user_ttl_attribute in User.__annotations__
    _user_version_attribute = 'version'
    _user_update_attempts = 3

    #: The name of the DynamoDB table serving as a registry of every access
    #: token this application obtained or accepted, along with the identity of
    #: the user or service account to which that token belongs. The registry
    #: lets the application verify an access token and look up the user owning
    #: it, both without a round trip to the authorization server. Note that
    #: service accounts have access tokens but no user.
    #:
    _access_token_table_name = config.dynamo_access_token_table_name
    access_token_key_attribute = 'token_hash'
    access_token_ttl_attribute = 'expiration'

    #: The number of seconds after the user authorizes this application that
    #: the user's item expires, if the authorization server doesn't report when
    #: the refresh token in that item expires
    #:
    _default_expiration = 180 * 24 * 60 * 60

    #: The number of seconds after it is minted that an APAT expires. A revoked
    #: or suspended APAT is unusable before then.
    #:
    apat_expiration = 7 * 24 * 60 * 60

    #: A registered access token is verified again with the authorization
    #: server once this many seconds have passed since it was last verified
    #: there, so that a revoked token is rejected within that interval.
    #:
    reverification_interval = 5 * 60

    #: An access token that expires within this many seconds can be refreshed
    #:
    refresh_window = 15 * 60

    #: The maximum number of sessions a user can have, not counting the APAT
    #: session. Authorizing this application once more evicts the session
    #: that started earliest.
    #:
    max_sessions = 10

    #: The ID of the session of the access tokens obtained in exchange for a
    #: user's APATs. The user's APATs share that session.
    #:
    apat_session_id = 'apat'

    @cached_property
    def _oauth_client(self) -> OAuth2Client:
        return OAuth2Client()

    @property
    def _client_secret(self) -> str:
        path = config.oauth2_client_secret_path()
        response = aws.secretsmanager.get_secret_value(SecretId=path)
        return response['SecretString']

    @property
    def _client_id(self) -> str:
        return config.google_oauth2_client_id

    @cached_property
    def _apat_public_key(self) -> EllipticCurvePublicKey:
        try:
            with open_resource('apat_public_key.json') as f:
                jwk = json.load(f)
        except NotInLambdaContextException:
            response = aws.kms.get_public_key(KeyId=config.apat_kms_key.alias)
            public_key = load_der_public_key(response['PublicKey'])
            assert isinstance(public_key, EllipticCurvePublicKey), type(public_key)
            return public_key
        else:
            public_key = ECAlgorithm.from_jwk(jwk)
            assert isinstance(public_key, EllipticCurvePublicKey), type(public_key)
            return public_key

    @property
    def apat_public_key_for_outsourcing(self) -> JSON:
        return json.loads(ECAlgorithm.to_jwk(self._apat_public_key))

    @property
    def _dynamodb(self):
        return aws.dynamodb

    def _now(self) -> int:
        return int(time())

    def authorize(self,
                  authorization: Authorization,
                  *,
                  redirect_uri: str | None = None
                  ) -> TokenForCodeResponse:
        """
        Use the given authorization by a user to request an access and a refresh
        token from the authorization server. Persist information about the user,
        including the refresh token, under the user's identity so that it can be
        retrieved later. Start a new session for the user, holding the access
        token. Return the response from the authorization server. The
        authorization must have been requested by the client, and that request
        must have included the ``openid`` scope, ``access_type=offline`` and
        ``prompt=consent``. The return value will contain all three tokens: ID,
        refresh and access.
        """
        log.info("Authorizing app, using code %r", redact_json(authorization['code']))
        scopes = set(authorization['scope'].split())
        assert self.required_oauth_scopes.issubset(scopes), R(
            'Be sure to include the required scopes when requesting the '
            'authorization code:', sorted(self.required_oauth_scopes))
        response = self._oauth_client.token_for_code(
            authorization_code=authorization['code'],
            client_id=self._client_id,
            client_secret=self._client_secret,
            redirect_uri=redirect_uri
        )
        assert 'refresh_token' in response, R(
            'Be sure to specify `access_type=offline` and `prompt=consent`, '
            'when requesting the authorization code')
        assert 'id_token' in response, redact_json(json_untyped_dict(response))
        # Signature verification is unnecessary per OIDC 3.1.3.7 since the
        # token was received directly from the token endpoint over TLS.
        options = jwt.types.Options(verify_signature=False)
        id_claims = self._jwt.decode(response['id_token'], options=options)
        iss, sub = id_claims['iss'], id_claims['sub']
        assert iss == self._google_issuer, R('Unexpected issuer', iss)
        now = self._now()
        expiration = response.get('refresh_token_expires_in', self._default_expiration)
        session_id = str(uuid4())

        def callback(user: User | None) -> User:
            authorized_user = User(
                iss=iss,
                sub=sub,
                refresh_token=response['refresh_token'],
                email=id_claims['email'],
                email_verified=id_claims['email_verified'],
                expiration=now + expiration,
                authorization_time=now,
                sessions={} if user is None else user['sessions'],
                min_jti=0 if user is None else user['min_jti'],
                max_jti=0 if user is None else user['max_jti'],
                accepted_contracts={} if user is None else user['accepted_contracts']
            )
            if user is None:
                authorized_user['creation_time'] = now
            elif 'creation_time' in user:
                authorized_user['creation_time'] = user['creation_time']
            access_token = StoredAccessToken(access_token=response['access_token'],
                                             expiration=now + response['expires_in'])
            self._start_session(authorized_user, session_id, access_token)
            return authorized_user

        user = self._upsert_user(self._encode_identity(iss, sub), callback)
        log.info('Started session %r of user %r from %r', session_id, sub, iss)
        [access_token] = user['sessions'][session_id]['access_tokens']
        at_auth = AccessTokenAuthentication(
            token=access_token['access_token'],
            identity=self._identity(user),
            expiration=access_token['expiration'],
            service_account=False
        )
        self._register_access_token(at_auth)
        return response

    def _start_session(self,
                       user: User,
                       session_id: str,
                       access_token: StoredAccessToken
                       ) -> None:
        """
        Add a session of the given ID to the sessions of the given user, holding
        the given access token, which the user just obtained by authorizing this
        application. End the APAT session, drop the sessions that can't be
        continued and, if necessary, evict the sessions that started earliest.
        """
        self._prune_sessions(user)
        sessions = user['sessions']
        authorization_time = user['authorization_time']
        # The access tokens in the APAT session descend from an earlier
        # authorization, which may have been revoked since. The next exchange of
        # an APAT starts a new APAT session with the user's new refresh token.
        sessions.pop(self.apat_session_id, None)
        for id, session in list(sessions.items()):
            # Sessions past the limit can't be continued
            if self._is_past_limit(session):
                del sessions[id]
        ids = sorted(sessions, key=lambda id: sessions[id]['authorization_time'])
        for id in ids[:max(0, len(ids) + 1 - self.max_sessions)]:
            log.info('Evicting session %r of user %r from %r', id, user['sub'], user['iss'])
            del sessions[id]
        sessions[session_id] = Session(authorization_time=authorization_time,
                                       access_tokens=[access_token])

    _google_issuer = 'https://accounts.google.com'

    def _encode_identity(self, iss: str, sub: str) -> str:
        assert iss, iss
        if iss == self._google_issuer:
            iss = ''
        return self._user_key_separator.join([iss, sub])

    def _decode_identity(self, identity: str) -> tuple[str, str]:
        iss, sub = identity.split(self._user_key_separator, 1)
        if iss == '':
            iss = self._google_issuer
        return iss, sub

    def _identity(self, user: User) -> str:
        return self._encode_identity(user['iss'], user['sub'])

    _apat_algorithm = 'ES256'

    @cached_property
    def _jwt(self) -> PyJWT:
        jwt = PyJWT()
        jwt._jws.unregister_algorithm(self._apat_algorithm)
        jwt._jws.register_algorithm(self._apat_algorithm, KMSSigningAlgorithm())
        return jwt

    def verify_access_token(self,
                            uat_auth: UnverifiedAccessTokenAuthentication
                            ) -> AccessTokenAuthentication:
        """
        Verify the given access token, unless it is already verified.

        :raise InvalidAccessTokenError: if the authorization server rejects the
                                        token

        :raise RejectedAccessTokenError: if this application rejects the token

        :raise Exception: if the validity of the token cannot be determined
        """
        if isinstance(uat_auth, AccessTokenAuthentication):
            at_auth = uat_auth
        else:
            at_auth = self._registered_access_token(uat_auth)
            if at_auth is None:
                #
                # We expect to encounter unregistered tokens in these cases:
                #
                # 1) The access token belongs to a service account. This is the
                #    only token we accept, and we register it here. In the
                #    remaining cases below, we reject the token.
                #
                # 2) The access token wasn't obtained from this application,
                #    using, say, the implicit flow with just the client ID and a
                #    redirect to http://localhost:8088. This works because the
                #    implicit flow doesn't require a client secret and that
                #    specific redirect URL is registered in the client
                #
                # 3) The access token was obtained from this application, but
                #    before it registered every user's access token
                #
                # 4) The application attempted to register the token, but
                #    failed due to a transient problem
                #
                # 5) The contents of the registry were lost, for example because
                #    its table was recreated.
                #
                try:
                    token_info = self._token_info(uat_auth.token)
                except InvalidAccessTokenError as e:
                    log.warning('Invalid access token %s', uat_auth, exc_info=e)
                    raise
                except RejectedAccessTokenError as e:
                    log.warning('Rejected access token %s', uat_auth, exc_info=e)
                    raise
                else:
                    if self._is_user_token(token_info):
                        # A user's access token, cases 2) through 5) above
                        log.warning('Rejected access token %s, a user token '
                                    'this application has not registered', uat_auth)
                        raise RejectedAccessTokenError('OAuth 2.0 access token was '
                                                       'not obtained by this application')
                    else:
                        # A service account's access token, case 1) above
                        at_auth = AccessTokenAuthentication(
                            token=uat_auth.token,
                            identity=self._token_identity(token_info),
                            expiration=self._now() + int(token_info['expires_in']),
                            service_account=True
                        )
                        self._register_access_token(at_auth)
        return at_auth

    def _reject_service_accounts(self, at_auth: AccessTokenAuthentication) -> None:
        """
        :raise ServiceAccountException: if the given access token belongs to a
                                        service account
        """
        if at_auth.service_account:
            log.warning('Rejected access token %s, it belongs to a service account', at_auth)
            raise ServiceAccountException(*self._decode_identity(at_auth.identity()))

    def _is_user_token(self, token_info: TokenInfoResponse) -> bool:
        """
        True if the given information describes a user's access token, False
        if it describes a service account's.
        """
        # A user's token originates from an OAuth 2.0 client, a service
        # account's from the service account itself.
        return token_info['azp'].endswith('.apps.googleusercontent.com')

    def _token_identity(self, token_info: TokenInfoResponse) -> str:
        sub = token_info['sub' if self._is_user_token(token_info) else 'azp']
        return self._encode_identity(self._google_issuer, sub)

    def _access_token_key(self, access_token: str) -> str:
        return hashlib.sha256(access_token.encode()).hexdigest()

    def _registered_access_token(self,
                                 uat_auth: UnverifiedAccessTokenAuthentication
                                 ) -> AccessTokenAuthentication | None:
        """
        Return the given access token, verified by the registry, or None if the
        token isn't registered, or has expired. A registered token that is due
        for reverification is verified with the authorization server first.

        :raise InvalidAccessTokenError: if the authorization server rejects the
                                        token

        :raise RejectedAccessTokenError: if this application rejects the token

        :raise Exception: if the validity of the token cannot be determined
        """
        response = self._dynamodb.get_item(
            TableName=self._access_token_table_name,
            Key={self.access_token_key_attribute: {'S': self._access_token_key(uat_auth.token)}},
            ConsistentRead=True
        )
        item = response.get('Item')
        if item is None:
            return None
        else:
            expiration = int(item[self.access_token_ttl_attribute]['N'])
            # Items can persist in DynamoDB after they are marked as expired
            # https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/howitworks-ttl.html
            if expiration <= self._now():
                return None
            else:
                at_auth = AccessTokenAuthentication(
                    token=uat_auth.token,
                    identity=item['identity']['S'],
                    expiration=expiration,
                    # Items registered before the introduction of this attribute
                    # lack it. They are treated as user tokens until they expire.
                    service_account='service_account' in item and item['service_account']['BOOL']
                )
                verification_time = int(item['verification_time']['N'])
                if verification_time + self.reverification_interval <= self._now():
                    self._reverify_access_token(at_auth)
                return at_auth

    def _reverify_access_token(self, at_auth: AccessTokenAuthentication) -> None:
        try:
            token_info = self._token_info(at_auth.token)
        except InvalidAccessTokenError as e:
            log.warning('Registered access token %s is no longer valid', at_auth, exc_info=e)
            raise
        except RejectedAccessTokenError as e:
            log.warning('Rejected registered access token %s', at_auth, exc_info=e)
            raise
        else:
            if self._token_identity(token_info) == at_auth.identity():
                log.info('Reverified access token %s', at_auth)
                self._register_access_token(at_auth)
            else:
                log.warning('Rejected registered access token %s, '
                            'its identity has changed', at_auth)
                # The message intentionally lacks detail, for confidentiality
                raise RejectedAccessTokenError('OAuth 2.0 subject does not match')

    def _register_access_token(self, at_auth: AccessTokenAuthentication) -> None:
        """
        Register the given access token, recording that it was verified with
        the authorization server just now. A token this application just
        obtained from that server counts as verified.
        """
        self._dynamodb.put_item(
            TableName=self._access_token_table_name,
            Item={
                self.access_token_key_attribute: {'S': self._access_token_key(at_auth.token)},
                'identity': {'S': at_auth.identity()},
                self.access_token_ttl_attribute: {'N': str(at_auth.expiration)},
                'verification_time': {'N': str(self._now())},
                'service_account': {'BOOL': at_auth.service_account}
            }
        )

    def _unregister_access_token(self, access_token: str) -> None:
        """
        Unregister the given access token, so that this application rejects it
        from now on, unless it belongs to a service account.
        """
        self._dynamodb.delete_item(
            TableName=self._access_token_table_name,
            Key={self.access_token_key_attribute: {'S': self._access_token_key(access_token)}}
        )

    def _token_info(self, access_token: str) -> TokenInfoResponse:
        """
        Retrieve information about the given token from the authorization server
        and ensure that it is suitable for this application.

        :raise InvalidAccessTokenError: if the authorization server rejects the
                                        token

        :raise RejectedAccessTokenError: if this application rejects the token

        :raise Exception: if the validity of the token cannot be determined
        """

        def require(condition: bool, message: str) -> None:
            if not condition:
                raise RejectedAccessTokenError(message)

        token_info = self._oauth_client.token_info(access_token)
        # The error messages here intentionally lack detail, for confidentiality
        authorized_party, audience = token_info['azp'], token_info['aud']
        email = token_info.get('email')
        if self._is_user_token(token_info):
            # A user's access token originating from an OAuth 2.0 client
            require(authorized_party == self._client_id,
                    'OAuth 2.0 client does not match')
            require(audience == self._client_id,
                    'OAuth 2.0 audience does not match')
            require('sub' in token_info,
                    'OAuth 2.0 subject is missing')
        elif email is not None and email.endswith('.iam.gserviceaccount.com'):
            # A service account's bare access token
            require(token_info.get('email_verified') == 'true',
                    'Service account email is not verified')
            require(audience == authorized_party,
                    'Service account audience does not match')
            # The `sub` (subject) is present it must match `azp`
            require(token_info.get('sub', authorized_party) == authorized_party,
                    'Service account subject does not match')
            local_part, _, host = email.partition('@')
            host, _, domain = host.partition('.')
            require(host == config.google_project(),
                    'Service account project does not match')
        else:
            require(False, 'Unexpected type of authorized party')
        return token_info

    def get_user(self, at_auth: AccessTokenAuthentication) -> User:
        """
        Return the stored information about the user identified by the given
        access token.
        """
        self._reject_service_accounts(at_auth)
        user = self._load_user(at_auth.identity())
        if user is None:
            raise UnknownUserException(*self._decode_identity(at_auth.identity()))
        else:
            return user

    def update_accepted_contracts(self,
                                  at_auth: AccessTokenAuthentication,
                                  accepted_contracts: Mapping[str, ContractAcceptance | None] | None
                                  ) -> User:
        """
        Record that the user identified by the given access token accepted, or
        retracted the acceptance of, the given contracts, and return the updated
        information about that user.

        :param at_auth: The access token of the user

        :param accepted_contracts: Maps the name of each contract to the version
                                   the user accepted and its SHA-256 digest, or
                                   to None if the user retracts the acceptance
                                   of that contract. Contracts absent from this
                                   mapping are left alone. None retracts the
                                   acceptance of every contract.
        """
        self._reject_service_accounts(at_auth)
        now = format_dcp2_datetime(datetime.now(timezone.utc))

        def callback(user: User) -> None:
            contracts = user['accepted_contracts']
            if accepted_contracts is None:
                contracts.clear()
            else:
                for name, acceptance in accepted_contracts.items():
                    if acceptance is None:
                        contracts.pop(name, None)
                    else:
                        contracts[name] = AcceptedContract(version=acceptance['version'],
                                                           sha256=acceptance['sha256'],
                                                           time=now)

        user, result = self._update_user(at_auth.identity(), callback)
        # These messages are the audit trail of the acceptance of contracts, so
        # they are only logged once the update succeeded
        if accepted_contracts is None:
            log.info('User %r from %r retracted the acceptance of all contracts',
                     user['sub'], user['iss'])
        else:
            authorized_until = format_authorized_until(user)
            for name, acceptance in accepted_contracts.items():
                if acceptance is None:
                    log.info('User %r from %r retracted the acceptance of contract %r',
                             user['sub'], user['iss'], name)
                else:
                    accepted = user['accepted_contracts'][name]
                    log.info('User %r from %r accepted version %r with SHA-256 %r '
                             'of contract %r at %r, authorized until %r',
                             user['sub'], user['iss'],
                             accepted['version'], accepted['sha256'], name,
                             accepted['time'], authorized_until)
        return user

    def mint_personal_access_token(self,
                                   at_auth: AccessTokenAuthentication
                                   ) -> PersonalAccessTokenAuthentication:
        """
        Given a valid access token for a user, issue a long-lived,
        application-specific, personal access token (APAT) for the same user.
        The token must be kept confidential, not because it contains secrets,
        but because it can be used to authenticate a request to the application,
        thereby providing access to any operation the user is permitted to
        perform. The APAT can be thought of as a proxy secret for the user's
        refresh token.

        :raise UnknownSessionError: if the access token doesn't belong to one
                                    of its user's sessions, other than the APAT
                                    session

        :raise ReauthorizationLimitError: if the authorization that started the
                                          token's session is longer than
                                          :attr:`Config.reauthorization_limit`
                                          seconds ago
        """
        log.info('Minting APAT for %s', at_auth)
        self._reject_service_accounts(at_auth)

        def callback(user: User) -> int:
            self._session(user, at_auth)
            jti = user['max_jti']
            user['max_jti'] = jti + 1
            return jti

        user, jti = self._update_user(at_auth.identity(), callback)
        now = self._now()
        payload = {
            'sub': at_auth.identity(),
            'exp': now + self.apat_expiration,
            'iat': now,
            'jti': str(jti)
        }
        apat = self._jwt.encode(payload,
                                key=config.apat_kms_key.alias,
                                algorithm=self._apat_algorithm)
        uapat_auth = UnverifiedPersonalAccessTokenAuthentication(token=apat)
        apat_auth = self.verify_personal_access_token(uapat_auth)
        log.info('Minted %s for %s', apat_auth, at_auth)
        return apat_auth

    def verify_personal_access_token(self,
                                     uapat_auth: UnverifiedPersonalAccessTokenAuthentication
                                     ) -> PersonalAccessTokenAuthentication:
        """
        Verify the signature and expiration of the given APAT. Determining
        whether the APAT was revoked is not part of verification.

        :raise InvalidPersonalAccessTokenError: if the APAT is malformed, its
                                                signature is invalid or it has
                                                expired
        """
        try:
            claims = self._jwt.decode(uapat_auth.token,
                                      key=self._apat_public_key,
                                      algorithms=[self._apat_algorithm])
        except jwt.exceptions.ExpiredSignatureError as e:
            log.warning('Expired APAT %s', uapat_auth, exc_info=e)
            raise ExpiredPersonalAccessTokenError from e
        except jwt.exceptions.PyJWTError as e:
            log.warning('Invalid APAT %s', uapat_auth, exc_info=e)
            raise InauthenticPersonalAccessTokenError from e
        else:
            assert_redactable(uapat_auth.token)
            return PersonalAccessTokenAuthentication(token=uapat_auth.token,
                                                     identity=claims['sub'],
                                                     jti=claims.get('jti'),
                                                     iat=claims['iat'])

    def exchange_token(self,
                       uapat_auth: UnverifiedPersonalAccessTokenAuthentication
                       ) -> ExchangedAccessTokenAuthentication:
        """
        Return an access token in exchange for a valid APAT. For an APAT to be
        considered valid, it must be signed, it must not be expired, it must
        not have been revoked, and the user owning the APAT must have logged in
        within the last :attr:`Config.reauthorization_limit` seconds.

        The returned access token is not necessarily obtained fresh from the
        authorization server; it may be a cached one. As such, it may have been
        revoked, for example along with the user's authorization of this
        application, up to :attr:`reverification_interval` seconds ago, without
        this method noticing.

        :raise InvalidPersonalAccessTokenError: The APAT cannot be used to
                                                obtain an access token, either
                                                permanently or temporarily. See
                                                the specific subclasses of
                                                the exception for details.
        """
        log.info('Getting access token for APAT %s', uapat_auth)
        apat_auth = self.verify_personal_access_token(uapat_auth)

        def callback(user: User) -> AccessTokenAuthentication:
            at_auth = self._stored_access_token(user, apat_auth)
            if at_auth is None:
                at_auth = self._refreshed_access_token(user, apat_auth)
            return at_auth

        try:
            user, at_auth = self._update_user(apat_auth.identity(), callback)
        except UnknownUserException as e:
            log.warning('Unknown user of %s', apat_auth, exc_info=e)
            raise OrphanedPersonalAccessTokenError from e
        exchanged_auth = devolve(ExchangedAccessTokenAuthentication, at_auth, apat=apat_auth)
        log.info('Exchanged %s for %s', exchanged_auth, apat_auth)
        return exchanged_auth

    def _refreshed_access_token(self,
                                user: User,
                                apat_auth: PersonalAccessTokenAuthentication
                                ) -> AccessTokenAuthentication:
        """
        Obtain a fresh access token for the given user, in exchange for the
        given APAT, register it and add it to the user's APAT session.

        :raise DeauthorizedPersonalAccessTokenError: if the authorization server
                                                     rejects the user's refresh
                                                     token
        """
        try:
            response = self._oauth_client.token_for_refresh(
                refresh_token=user['refresh_token'],
                client_id=self._client_id,
                client_secret=self._client_secret
            )
        except InvalidRefreshTokenError as e:
            log.warning('Unable to exchange %s for an access token. '
                        "The user's refresh token is invalid or has been revoked",
                        apat_auth, exc_info=e)
            raise DeauthorizedPersonalAccessTokenError from e
        else:
            at_auth = AccessTokenAuthentication(
                token=response['access_token'],
                identity=self._identity(user),
                expiration=self._now() + response['expires_in'],
                service_account=False
            )
            # Otherwise, a concurrent exchange could find the token in the
            # session but not in the registry, and refresh needlessly. If this
            # update is discarded, the token remains registered but joins no
            # session, so it can't be used to continue one.
            self._register_access_token(at_auth)
            access_token = StoredAccessToken(access_token=at_auth.token,
                                             expiration=at_auth.expiration)
            user['sessions'][self.apat_session_id]['access_tokens'].append(access_token)
            return at_auth

    def _stored_access_token(self,
                             user: User,
                             apat_auth: PersonalAccessTokenAuthentication
                             ) -> AccessTokenAuthentication | None:
        """
        Return the newest access token in the APAT session of the given user if
        it can be exchanged for the given APAT, or None if a fresh one is
        needed. Start the APAT session if necessary.

        :raise InvalidPersonalAccessTokenError: See :meth:`exchange_token`
        """
        # An APAT issued before the user's item was created was minted for an
        # earlier item, one that expired. Without this check, it would become
        # valid again as the user mints new APATs, since the jti range of the
        # new item starts over at 0.
        if apat_auth.iat < user.get('creation_time', 0):
            log.warning('%s was minted before the user item was created at %d',
                        apat_auth, user['creation_time'])
            raise OrphanedPersonalAccessTokenError
        jti = apat_auth.jti
        if jti is None or not (user['min_jti'] <= int(jti) < user['max_jti']):
            log.warning('The jti of %s is out of range [%d, %d)',
                        apat_auth, user['min_jti'], user['max_jti'])
            raise RevokedPersonalAccessTokenError
        self._prune_sessions(user)
        session = user['sessions'].setdefault(self.apat_session_id, Session(
            authorization_time=user['authorization_time'],
            access_tokens=[]
        ))
        if self._is_past_limit(session):
            log.warning('Unable to exchange %s for an access token. '
                        'The user needs to log in again', apat_auth)
            raise SuspendedPersonalAccessTokenError
        at_auth: AccessTokenAuthentication | None
        access_tokens = session['access_tokens']
        # The access token must remain valid for the rest of the request. Only
        # the REST API Lambda handles requests authenticated with an APAT.
        min_expiration = self._now() + 2 * config.api_gateway_lambda_timeout
        if not access_tokens or access_tokens[-1]['expiration'] < min_expiration:
            at_auth = None
        else:
            uat_auth = UnverifiedAccessTokenAuthentication(token=access_tokens[-1]['access_token'])
            try:
                at_auth = self._registered_access_token(uat_auth)
            except InvalidAccessTokenError as e:
                log.warning("Unable to exchange %s for an access token. "
                            "The access token from the user's APAT session is no longer valid",
                            apat_auth, exc_info=e)
                raise DeauthorizedPersonalAccessTokenError from e
            else:
                if at_auth is None:
                    # A refresh confirms that the user's authorization of this
                    # application is still in effect
                    log.warning('Stored %s is not registered, refreshing it', uat_auth)
                else:
                    assert at_auth.identity() == self._identity(user)
        return at_auth

    def refresh(self,
                at_auth: AccessTokenAuthentication
                ) -> TokenResponse:
        """
        Return the given access token if it remains valid for longer than
        :attr:`refresh_window`. Otherwise, return the newest access
        token in the given token's session if that remains valid for longer than
        the window, or a fresh access token for the user, obtained with the
        user's refresh token, if it doesn't. The fresh token joins the session.
        The scopes of a returned access token other than a fresh one are
        unknown, so they are reported as None.

        :raise UnknownSessionError: A fresh access token is needed but the
                                    given token doesn't belong to one of its
                                    user's sessions, other than the APAT
                                    session

        :raise ReauthorizationLimitError: A fresh access token is needed but
                                          the authorization that started the
                                          given token's session is longer than
                                          :attr:`Config.reauthorization_limit`
                                          seconds ago

        :raise InvalidRefreshTokenError: if the authorization server rejects
                                         the user's refresh token
        """
        self._reject_service_accounts(at_auth)

        expires_in = at_auth.expiration - self._now()
        if expires_in > self.refresh_window:
            log.info('No need to refresh %s, it is still fresh', at_auth)
            # The registry lacks the token's scopes. Google always reports them,
            # hence the type, but here they are unknown.
            response = TokenResponse(
                access_token=at_auth.token,
                expires_in=expires_in,
                scope=None,  # type: ignore[typeddict-item]
                token_type='Bearer'
            )
        else:
            def callback(user: User) -> TokenResponse:
                session = self._session(user, at_auth)
                response = self._reused_access_token(session, at_auth)
                if response is None:
                    response = self._refreshed_session_token(user, session, at_auth)
                return response

            user, response = self._update_user(at_auth.identity(), callback)
        return response

    def _session(self, user: User, at_auth: AccessTokenAuthentication) -> Session:
        """
        Return the session of the given user that the given access token belongs
        to, excluding the APAT session, after dropping expired access tokens and
        sessions from the user.

        :raise UnknownSessionError: if there is no such session

        :raise ReauthorizationLimitError: if the authorization that started the
                                          session is longer than
                                          :attr:`Config.reauthorization_limit`
                                          seconds ago
        """
        self._prune_sessions(user)
        session = user['sessions'][self._session_id(user, at_auth)]
        if self._is_past_limit(session):
            log.warning('The session of %s is past the reauthorization limit, '
                        'the user needs to log in again', at_auth)
            raise ReauthorizationLimitError
        else:
            return session

    def _reused_access_token(self,
                             session: Session,
                             at_auth: AccessTokenAuthentication
                             ) -> TokenResponse | None:
        """
        Return the newest access token in the given session, in place of the
        given one, if it remains valid for longer than :attr:`refresh_window`,
        or None otherwise.
        """
        newest = session['access_tokens'][-1]
        expires_in = newest['expiration'] - self._now()
        if expires_in > self.refresh_window:
            # Another request has already obtained a fresh access token in the
            # same session
            log.info('No need to refresh %s, reusing access token %r',
                     at_auth, redact_json(newest['access_token']))
            return TokenResponse(
                access_token=newest['access_token'],
                expires_in=expires_in,
                scope=None,  # type: ignore[typeddict-item]
                token_type='Bearer'
            )
        else:
            return None

    def _refreshed_session_token(self,
                                 user: User,
                                 session: Session,
                                 at_auth: AccessTokenAuthentication
                                 ) -> TokenResponse:
        """
        Obtain a fresh access token for the given user, in place of the given
        one, register it and add it to the given session of the user.

        :raise InvalidRefreshTokenError: if the authorization server rejects
                                         the user's refresh token
        """
        response = self._oauth_client.token_for_refresh(
            refresh_token=user['refresh_token'],
            client_id=self._client_id,
            client_secret=self._client_secret
        )
        fresh_at_auth = AccessTokenAuthentication(
            token=response['access_token'],
            identity=self._identity(user),
            expiration=self._now() + response['expires_in'],
            service_account=False
        )
        assert fresh_at_auth.identity() == at_auth.identity()
        log.info('Refreshed %s as %s', at_auth, fresh_at_auth)
        self._register_access_token(fresh_at_auth)
        access_token = StoredAccessToken(access_token=fresh_at_auth.token,
                                         expiration=fresh_at_auth.expiration)
        session['access_tokens'].append(access_token)
        return response

    def revoke_personal_access_tokens(self,
                                      at_auth: AccessTokenAuthentication
                                      ) -> None:
        """
        Revoke all APATs for the user identified by the given access token, and
        end all of the user's sessions.
        """
        log.info('Revoking all APATs for %s', at_auth)
        self._reject_service_accounts(at_auth)

        def callback(user: User) -> None:
            user['min_jti'] = user['max_jti']
            user['sessions'].clear()

        user, result = self._update_user(at_auth.identity(), callback)
        log.info('Set min_jti for user %r from %r to %r and ended all sessions',
                 user['sub'], user['iss'], user['min_jti'])

    def _is_past_limit(self, session: Session) -> bool:
        return session['authorization_time'] + config.reauthorization_limit <= self._now()

    def _prune_sessions(self, user: User) -> None:
        """
        Drop expired access tokens from the sessions of the given user, and
        then the sessions that no longer have an access token.
        """
        now = self._now()
        sessions = user['sessions']
        for id, session in list(sessions.items()):
            access_tokens = session['access_tokens']
            access_tokens[:] = [t for t in access_tokens if t['expiration'] > now]
            if not access_tokens:
                del sessions[id]

    def _session_id(self, user: User, at_auth: AccessTokenAuthentication) -> str:
        """
        The ID of the session of the given user that the given access token
        belongs to, excluding the APAT session.

        :raise UnknownSessionError: if there is no such session
        """
        sessions = user['sessions']
        ids = [
            id
            for id, session in sessions.items()
            if id != self.apat_session_id
            if any(t['access_token'] == at_auth.token for t in session['access_tokens'])
        ]
        if ids:
            assert len(ids) == 1, R('Access token belongs to more than one session', ids)
            return ids[0]
        else:
            log.warning('%s belongs to none of the sessions %r', at_auth, list(sessions))
            raise UnknownSessionError

    def _load_user(self, identity: str) -> User | None:
        """
        Retrieve previously stored information about the user of the given
        identity, as encoded by :meth:`_encode_identity`, or None if there is
        none. A verified access token carries the identity of its user, and so
        does the ``sub`` claim of an APAT.
        """
        iss, sub = self._decode_identity(identity)
        log.info('Retrieving user %r from %r', sub, iss)
        response = self._dynamodb.get_item(
            TableName=self._user_table_name,
            Key={self.user_key_attribute: {'S': identity}}
        )
        item = response.get('Item')
        if item is None:
            log.warning('No user %r from %r', sub, iss)
            return None
        else:
            user = self._user_from_item(item)
            log.info('Retrieved user %r', redact_json(json_untyped_dict(user)))
            return user

    def _upsert_user(self,
                     identity: str,
                     callback: Callable[[User | None], User]
                     ) -> User:
        """
        Load the user of the given identity and pass a copy of it, or None if
        there is no such user, to the given callable. The callable returns the
        updated user, which may be the copy, modified in place. Unless the
        updated user equals the loaded one, write it, and unregister the access
        tokens of the sessions the write dropped. Return the user as stored
        afterwards. If another request wrote the user after it was loaded, the
        updated user is discarded and this method starts over by loading the
        user again, up to :attr:`_user_update_attempts` times in total. Any
        effect the callable has other than on the user it returns must therefore
        be harmless when that user is discarded.
        """
        attempts = self._user_update_attempts
        while True:
            user = self._load_user(identity)
            updated_user = callback(deepcopy(user))
            if updated_user == user:
                return updated_user
            else:
                # The update could have dropped or altered the version
                version = None if user is None else user.get('version')
                written_user = self._store_user(updated_user, version)
                if written_user is None:
                    attempts -= 1
                    if attempts > 0:
                        log.info('User %r from %r was written concurrently, '
                                 'retrying, %d attempts left',
                                 updated_user['sub'], updated_user['iss'], attempts)
                    else:
                        raise RuntimeError('Too many concurrent writes of user',
                                           updated_user['iss'], updated_user['sub'])
                else:
                    if user is not None:
                        self._unregister_dropped_access_tokens(user, written_user)
                    return written_user

    def _unregister_dropped_access_tokens(self, old_user: User, new_user: User) -> None:
        """
        Unregister the access tokens in the sessions of the given old user that
        are absent from the sessions of the given new user, unless they expired.
        """

        def access_tokens(user: User) -> list[StoredAccessToken]:
            return [
                access_token
                for session in user['sessions'].values()
                for access_token in session['access_tokens']
            ]

        now = self._now()
        kept = {access_token['access_token'] for access_token in access_tokens(new_user)}
        dropped = [
            access_token['access_token']
            for access_token in access_tokens(old_user)
            if access_token['expiration'] > now and access_token['access_token'] not in kept
        ]
        for access_token in dropped:
            self._unregister_access_token(access_token)
        if dropped:
            log.info('Unregistered %d access token(s) of user %r from %r',
                     len(dropped), new_user['sub'], new_user['iss'])

    def _update_user[T](self,
                        identity: str,
                        update: Callable[[User], T]
                        ) -> tuple[User, T]:
        """
        Like :meth:`_upsert_user`, but raise :class:`UnknownUserException`
        instead of invoking the given callable if there is no such user. The
        callable modifies the user passed to it in place and returns a result
        that this method returns along with the user as stored afterwards.
        """
        result: T

        def callback(user: User | None) -> User:
            nonlocal result
            if user is None:
                raise UnknownUserException(*self._decode_identity(identity))
            else:
                result = update(user)
                return user

        return self._upsert_user(identity, callback), result

    def _store_user(self, user: User, version: int | None) -> User | None:
        """
        Write the given user, unless the version of the item representing the
        user is no longer the given one, or, if the given version is None, the
        item exists. Return a copy of the given user with the version of the
        written item, or None if the user wasn't written.
        """
        key_attribute, version_attribute = self.user_key_attribute, self._user_version_attribute
        values: dict[str, AttributeValueTypeDef] = {}
        if version is None:
            condition = 'attribute_not_exists(#key)'
            names = {'#key': key_attribute}
        elif version == 0:
            # Without the first part, the write would recreate the item of a
            # user that expired after it was loaded
            condition = 'attribute_exists(#key) AND attribute_not_exists(#version)'
            names = {'#key': key_attribute, '#version': version_attribute}
        else:
            condition = '#version = :version'
            names = {'#version': version_attribute}
            values[':version'] = {'N': str(version)}
        written_user = user.copy()
        written_user['version'] = (version or 0) + 1
        item = self._item_from_user(written_user)
        item[self._user_version_attribute] = {'N': str(written_user['version'])}
        request: PutItemInputTypeDef = dict(
            TableName=self._user_table_name,
            Item=item,
            ConditionExpression=condition,
            ExpressionAttributeNames=names
        )
        # DynamoDB rejects an empty mapping of values
        if values:
            request['ExpressionAttributeValues'] = values
        try:
            self._dynamodb.put_item(**request)
        except self._dynamodb.exceptions.ConditionalCheckFailedException:
            return None
        else:
            log.info('Wrote user %r', redact_json(json_untyped_dict(written_user)))
            return written_user

    def _item_from_user(self, user: User) -> dict[str, AttributeValueTypeDef]:
        accepted_contracts: dict[str, AttributeValueTypeDef] = {
            name: {
                'M': {
                    'version': {'N': str(contract['version'])},
                    'sha256': {'S': contract['sha256']},
                    'time': {'S': contract['time']}
                }
            }
            for name, contract in user['accepted_contracts'].items()
        }
        item: dict[str, AttributeValueTypeDef] = {
            self.user_key_attribute: {'S': self._identity(user)},
            'refresh_token': {'S': user['refresh_token']},
            'email': {'S': user['email']},
            'email_verified': {'BOOL': user['email_verified']},
            self.user_ttl_attribute: {'N': str(user['expiration'])},
            'authorization_time': {'N': str(user['authorization_time'])},
            'sessions': {'S': json.dumps(user['sessions'])},
            'min_jti': {'N': str(user['min_jti'])},
            'max_jti': {'N': str(user['max_jti'])},
            'accepted_contracts': {'M': accepted_contracts}
        }
        if 'creation_time' in user:
            item['creation_time'] = {'N': str(user['creation_time'])}
        return item

    def _user_from_item(self, item: Mapping[str, AttributeValueTypeDef]) -> User:
        iss, sub = self._decode_identity(item[self.user_key_attribute]['S'])
        accepted_contracts = item.get('accepted_contracts', {'M': {}})['M']
        # Items written before the introduction of sessions lack them, and
        # instead hold the user's most recent access token, which is dropped
        # when the item is next written
        sessions = item.get('sessions', {'S': '{}'})['S']
        user = User(
            iss=iss,
            sub=sub,
            refresh_token=item['refresh_token']['S'],
            email=item['email']['S'],
            email_verified=item['email_verified']['BOOL'],
            expiration=int(item[self.user_ttl_attribute]['N']),
            authorization_time=int(item.get('authorization_time', {'N': '0'})['N']),
            sessions=json.loads(sessions),
            min_jti=int(item['min_jti']['N']),
            max_jti=int(item['max_jti']['N']),
            version=int(item.get(self._user_version_attribute, {'N': '0'})['N']),
            accepted_contracts={
                name: AcceptedContract(
                    version=int(contract['M']['version']['N']),
                    sha256=contract['M']['sha256']['S'],
                    time=contract['M']['time']['S']
                )
                for name, contract in accepted_contracts.items()
            }
        )
        if 'creation_time' in item:
            user['creation_time'] = int(item['creation_time']['N'])
        return user


class KMSSigningAlgorithm(jwt.algorithms.Algorithm):

    def prepare_key(self, key: str | EllipticCurvePublicKey) -> str | EllipticCurvePublicKey:
        return key

    @staticmethod
    def from_jwk(jwk):
        raise NotImplementedError

    @staticmethod
    def to_jwk(key, as_dict=False):
        raise NotImplementedError

    # ES256 uses the P-256 curve (RFC 7518 Section 3.4), a.k.a. SECP256R1
    _sig_component_size = SECP256R1.key_size // 8

    def sign(self, msg: bytes, key: str) -> bytes:
        log.debug('Signing %d bytes with key %r', len(msg), key)
        response = aws.kms.sign(KeyId=key,
                                Message=msg,
                                MessageType='RAW',
                                SigningAlgorithm='ECDSA_SHA_256')
        # KMS returns DER-encoded signatures, but JWS requires raw r||s
        return self._der_to_raw(response['Signature'])

    def verify(self, msg: bytes, key: EllipticCurvePublicKey, sig: bytes) -> bool:
        log.debug('Verifying %d bytes', len(msg))
        try:
            key.verify(self._raw_to_der(sig), msg, ECDSA(SHA256()))
        except InvalidSignature:
            return False
        else:
            return True

    def _der_to_raw(self, der_sig: bytes) -> bytes:
        r, s = decode_dss_signature(der_sig)
        return r.to_bytes(self._sig_component_size, 'big') + s.to_bytes(self._sig_component_size, 'big')

    def _raw_to_der(self, raw_sig: bytes) -> bytes:
        r = int.from_bytes(raw_sig[:self._sig_component_size], 'big')
        s = int.from_bytes(raw_sig[self._sig_component_size:], 'big')
        return encode_dss_signature(r, s)
