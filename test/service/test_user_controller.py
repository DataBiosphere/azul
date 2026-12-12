from abc import (
    ABCMeta,
)
from collections import (
    defaultdict,
)
from collections.abc import (
    Mapping,
)
from contextlib import (
    contextmanager,
)
from datetime import (
    datetime,
    timezone,
)
import json
from typing import (
    Any,
    ContextManager,
)
from unittest.mock import (
    Mock,
    PropertyMock,
    patch,
)
import urllib.parse

from chalice.app import (
    UnauthorizedError,
)
import jwt
from more_itertools import (
    one,
)
from mypy_boto3_dynamodb.literals import (
    ScalarAttributeTypeType,
)

from app_test_case import (
    LocalAppTestCase,
)
from azul import (
    Config,
    config,
)
from azul.auth import (
    AccessTokenAuthentication,
    ExchangedAccessTokenAuthentication,
    PersonalAccessTokenAuthentication,
    UnverifiedAccessTokenAuthentication,
    UnverifiedPersonalAccessTokenAuthentication,
)
import azul.chalice
from azul.chalice import (
    InvalidBearerAccessTokenError,
    InvalidBearerTokenError,
    UnusableBearerAccessTokenError,
)
from azul.deployment import (
    aws,
)
from azul.http import (
    HasCachedHttpClient,
)
from azul.lib import (
    R,
    cached_property,
)
from azul.lib.attrs import (
    devolve,
)
from azul.lib.time import (
    dcp2_datetime_pattern,
    format_dcp2_datetime,
)
from azul.lib.types import (
    AnyJSON,
    JSON,
    not_none,
)
from azul.logging import (
    configure_test_logging,
    get_test_logger,
)
import azul.oauth2
from azul.oauth2 import (
    InvalidAccessTokenError,
    InvalidRefreshTokenError,
    OAuth2Client,
    TokenForCodeResponse,
    TokenInfoResponse,
    TokenResponse,
)
from azul.plugins import (
    MetadataPlugin,
    RepositoryAuthenticationError,
    RepositoryAuthorizationError,
)
from azul.service.index_service import (
    IndexService,
)
from azul.service.source_service import (
    SourceService,
)
from azul.service.user_controller import (
    UserController,
)
import azul.service.user_service
from azul.service.user_service import (
    DeauthorizedPersonalAccessTokenError,
    ExpiredPersonalAccessTokenError,
    InauthenticPersonalAccessTokenError,
    InvalidPersonalAccessTokenError,
    OrphanedPersonalAccessTokenError,
    RejectedAccessTokenError,
    RevokedPersonalAccessTokenError,
    ServiceAccountException,
    Session,
    StoredAccessToken,
    SuspendedPersonalAccessTokenError,
    User,
    UserService,
)
from azul_test_case import (
    AnvilTestCase,
    DCP2TestCase,
)
from dynamodb_test_case import (
    DynamoDBTestCase,
)
from service.contract_test_case import (
    ContractTestCase,
)

log = get_test_logger(__name__)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging(log)


class UserControllerTestCase(LocalAppTestCase,
                             DynamoDBTestCase,
                             HasCachedHttpClient,
                             metaclass=ABCMeta):

    @classmethod
    def app_name(cls) -> str:
        return 'service'

    def _dynamodb_table_name(self) -> str:
        return UserService._user_table_name

    def _dynamodb_attributes(self) -> Mapping[str, ScalarAttributeTypeType]:
        return {UserService.user_key_attribute: 'S'}

    def _dynamodb_hash_key(self) -> str:
        return UserService.user_key_attribute

    _mock_iss = 'https://accounts.google.com'
    _mock_sub = '105096702580025601450'
    _mock_client_id = '123-mock_client_id.apps.googleusercontent.com'

    @property
    def _mock_identity(self) -> str:
        return self._service._encode_identity(self._mock_iss, self._mock_sub)

    _mock_email = 'user@example.com'
    _mock_access_token = 'ya29.mock_access_token'

    # An authorization code consists of '4/', a digit and a variable, but much
    # larger number of base64url characters. A mock code has to reproduce that
    # shape, or it won't be redactable.
    _mock_auth_code = '4/0mock_auth_code'.ljust(73, '0')

    @classmethod
    def _mock_refresh_token(cls, variable_part: str = 'mock_refresh_token') -> str:
        """
        A refresh token consists of '1//', two digits and a variable, but much
        larger number of base64url characters. A mock token has to reproduce
        that shape, or it won't be redactable.
        """
        return f'1//01{variable_part}'.ljust(102, '0')

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.addClassPatch(patch.object(Config, 'google_oauth2_client_id',
                                       new_callable=PropertyMock,
                                       return_value=cls._mock_client_id))
        cls.addClassPatch(patch.object(Config, 'registered_access_limited_to',
                                       new_callable=PropertyMock,
                                       return_value=None))
        cls.addClassPatch(patch.object(UserService, '_client_secret',
                                       new_callable=PropertyMock,
                                       return_value='mock_client_secret'))

    def setUp(self):
        super().setUp()
        self.dynamodb.create_table(
            TableName=UserService._access_token_table_name,
            BillingMode='PAY_PER_REQUEST',
            AttributeDefinitions=[
                dict(AttributeName=UserService.access_token_key_attribute,
                     AttributeType='S')
            ],
            KeySchema=[
                dict(AttributeName=UserService.access_token_key_attribute,
                     KeyType='HASH')
            ]
        )
        key = aws.kms.create_key(KeyUsage='SIGN_VERIFY',
                                 CustomerMasterKeySpec='ECC_NIST_P256')
        aws.kms.create_alias(AliasName=config.apat_kms_key.alias,
                             TargetKeyId=key['KeyMetadata']['KeyId'])
        # Each test creates a new KMS key, but the UserService instance
        # persists across tests (as part of the class-level app fixture),
        # so we must invalidate the cached public key material.
        UserService._apat_public_key.fdel(self._service)

    def tearDown(self):
        self.dynamodb.delete_table(TableName=UserService._access_token_table_name)
        super().tearDown()

    @contextmanager
    def _mock_token_info(self, aud: str | None = None, expires_in: int = 3600):
        if aud is None:
            aud = self._mock_client_id
        with patch.object(OAuth2Client, 'token_info') as mock:
            mock.return_value = TokenInfoResponse(
                azp=aud,
                aud=aud,
                sub=self._mock_sub,
                scope='https://www.googleapis.com/auth/userinfo.email openid',
                exp='9999999999',
                expires_in=str(expires_in),
                email=self._mock_email,
                email_verified='true',
                access_type='online'
            )
            yield mock

    def _mock_token_response(self,
                             *,
                             access_token: str | None = None,
                             refresh_token: str | None = None,
                             refresh_token_expires_in: int | None = None
                             ) -> TokenForCodeResponse:
        id_token = {
            'iss': self._mock_iss,
            'sub': self._mock_sub,
            'email': self._mock_email,
            'email_verified': True,
        }
        id_token = jwt.encode(payload=id_token, key='a' * 32, algorithm='HS256')
        response: TokenForCodeResponse = {
            'access_token': access_token or self._mock_access_token,
            'refresh_token': refresh_token or self._mock_refresh_token(),
            'expires_in': 3600,
            'scope': 'openid email',
            'token_type': 'Bearer',
            'id_token': id_token,
        }
        if refresh_token_expires_in is not None:
            response['refresh_token_expires_in'] = refresh_token_expires_in
        return response

    _mock_project = 'mock-project'
    _mock_service_account_id = '123456789012345678901'
    _mock_service_account_token = 'ya29.mock_service_account_token'

    @contextmanager
    def _mock_service_account_token_info(self):
        with (
            patch.object(config, 'google_project', return_value=self._mock_project),
            self._mock_token_info(aud=self._mock_service_account_id) as token_info
        ):
            token_info.return_value.update(
                sub=self._mock_service_account_id,
                email=f'indexer@{self._mock_project}.iam.gserviceaccount.com',
                email_verified='true'
            )
            yield token_info

    @contextmanager
    def _mock_token_for_code(self, **kwargs):
        with patch.object(OAuth2Client, 'token_for_code') as mock:
            mock.return_value = self._mock_token_response(**kwargs)
            yield mock

    def _authorize(self, *, scope='openid email'):
        client = self._http_client
        url = str(self.base_url.set(path='/user/authorize'))
        body = json.dumps({
            'code': self._mock_auth_code,
            'scope': scope
        }).encode()
        return client.request('POST', url,
                              body=body,
                              headers={'Content-Type': 'application/json'})

    def _authorize_form(self, **params: str):
        client = self._http_client
        url = str(self.base_url.set(path='/user/authorize'))
        body = urllib.parse.urlencode(params).encode()
        headers = {'Content-Type': 'application/x-www-form-urlencoded'}
        return client.request('POST', url, body=body, headers=headers)

    def _get_token(self, access_token: str | None = None):
        client = self._http_client
        url = str(self.base_url.set(path='/user/token', args={'type': 'api_token'}))
        headers = {}
        if access_token is not None:
            headers['Authorization'] = f'Bearer {access_token}'
        return client.request('GET', url, headers=headers)

    def _revoke(self, access_token: str | None = None):
        client = self._http_client
        url = str(self.base_url.set(path='/user/revoke'))
        headers = {}
        if access_token is not None:
            headers['Authorization'] = f'Bearer {access_token}'
        return client.request('POST', url, headers=headers)

    @cached_property
    def _service(self) -> UserService:
        return self._app.user_controller._user_service  # type: ignore[attr-defined]

    def _load_user(self) -> User:
        return not_none(self._service._load_user(self._mock_identity))

    def _delete_user(self) -> None:
        aws.dynamodb.delete_item(TableName=UserService._user_table_name,
                                 Key={UserService.user_key_attribute: {'S': self._mock_identity}})

    def _session_tokens(self) -> dict[str, list[str]]:
        """
        The access tokens in each of the stored user's sessions, by session ID
        """
        return {
            id: [t['access_token'] for t in session['access_tokens']]
            for id, session in self._load_user()['sessions'].items()
        }

    def _user_session_tokens(self) -> list[list[str]]:
        """
        The access tokens in each of the stored user's sessions other than the
        APAT session
        """
        return [
            tokens
            for id, tokens in self._session_tokens().items()
            if id != UserService.apat_session_id
        ]

    def _store_sessions(self, sessions: dict[str, Session]) -> None:
        """
        Replace the sessions of the stored user, like another request would
        """

        def callback(user: User) -> None:
            user['sessions'] = sessions

        self._service._update_user(self._mock_identity, callback)

    def _set_session_authorization_time(self, authorization_time: int) -> None:
        """
        Set the authorization time of every session of the stored user
        """
        sessions = self._load_user()['sessions']
        for session in sessions.values():
            session['authorization_time'] = authorization_time
        self._store_sessions(sessions)

    _refreshed_access_token = 'ya29.refreshed_access_token'

    def _mock_refresh_response(self, access_token: str | None = None) -> TokenResponse:
        return TokenResponse(
            access_token=self._refreshed_access_token if access_token is None else access_token,
            expires_in=3600,
            scope='openid email',
            token_type='Bearer'
        )

    @contextmanager
    def _mock_token_for_refresh(self, *access_tokens: str):
        """
        Mock the refreshing of access tokens, yielding the given access tokens
        in order, or :attr:`_refreshed_access_token` if none are given
        """
        with patch.object(OAuth2Client, 'token_for_refresh') as mock:
            if access_tokens:
                mock.side_effect = list(map(self._mock_refresh_response, access_tokens))
            else:
                mock.return_value = self._mock_refresh_response()
            yield mock

    def _authorized_until(self) -> str:
        """
        When the stored user's authorization lapses, as it should appear in a
        response
        """
        expiration = datetime.fromtimestamp(self._load_user()['expiration'], timezone.utc)
        return format_dcp2_datetime(expiration)

    def _authorize_and_mint(self) -> PersonalAccessTokenAuthentication:
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                uat_auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
                auth = self._service.verify_access_token(uat_auth)
                return self._service.mint_personal_access_token(auth)

    def _get_user(self, access_token: str | None = None):
        return self._request('GET', '/user', access_token)

    def _refresh(self, access_token: str | None = None):
        return self._request('GET', '/user/token', access_token, args={'type': 'access_token'})

    def _patch_user(self, body: AnyJSON, access_token: str | None = None):
        return self._request('PATCH', '/user', access_token, body)

    def _registered_access_summary(self,
                                   access_token: str | None = None,
                                   registered_access: str = '1'):
        args = dict(registered_access=registered_access)
        return self._request('GET', '/index/summary', access_token, args=args)

    def _request(self,
                 method: str,
                 path: str,
                 access_token: str | None = None,
                 body: AnyJSON | None = None,
                 *,
                 args: Mapping[str, str] | None = None):
        url = str(self.base_url.set(path=path, args={} if args is None else args))
        headers = {}
        if access_token is not None:
            headers['Authorization'] = f'Bearer {access_token}'
        if body is not None:
            headers['Content-Type'] = 'application/json'
        return self._http_client.request(method,
                                         url,
                                         headers=headers,
                                         body=None if body is None else json.dumps(body),
                                         redirect=False)


class TestUserController(DCP2TestCase, UserControllerTestCase):

    def test_authorize(self):
        with self._mock_token_for_code() as token_for_code:
            response = self._authorize()
            self.assertEqual(200, response.status)
            token_for_code.assert_called_once_with(
                authorization_code=self._mock_auth_code,
                client_id=self._mock_client_id,
                client_secret='mock_client_secret',
                redirect_uri=None
            )
            body = json.loads(response.data)
            self.assertEqual(self._mock_access_token, body['access_token'])
            self.assertNotIn('refresh_token', body)
            self.assertIn('id_token', body)
            user = self._load_user()
            self.assertEqual([[self._mock_access_token]], self._user_session_tokens())
            self.assertEqual(self._mock_refresh_token(), user['refresh_token'])
            self.assertEqual(self._mock_email, user['email'])
            self.assertTrue(user['email_verified'])

    def test_authorize_with_refresh_token_expiration(self):
        with self._mock_token_for_code(refresh_token_expires_in=86400):
            response = self._authorize()
            self.assertEqual(200, response.status)
            body = json.loads(response.data)
            self.assertNotIn('refresh_token', body)
            self.assertNotIn('refresh_token_expires_in', body)
            user = self._load_user()
            now = self._service._now()
            self.assertAlmostEqual(86400, user['expiration'] - now, delta=5)

    def test_authorize_default_expiration(self):
        with self._mock_token_for_code():
            response = self._authorize()
            self.assertEqual(200, response.status)
            user = self._load_user()
            now = self._service._now()
            self.assertAlmostEqual(UserService._default_expiration,
                                   user['expiration'] - now,
                                   delta=5)

    def test_authorize_updates_existing_user(self):
        with self._mock_token_for_code() as token_for_code:
            self._authorize()
            new_access_token = 'ya29.new_access_token'
            new_refresh_token = self._mock_refresh_token('new_refresh_token')
            token_for_code.return_value = self._mock_token_response(
                access_token=new_access_token,
                refresh_token=new_refresh_token
            )
            response = self._authorize()
            self.assertEqual(200, response.status)
            user = self._load_user()
            # Each authorization starts a session of its own
            self.assertEqual([[self._mock_access_token], [new_access_token]],
                             self._user_session_tokens())
            self.assertEqual(new_refresh_token, user['refresh_token'])

    def test_authorize_missing_required_scope(self):
        for scope in ('email', 'openid', 'profile'):
            with self.subTest(scope=scope):
                response = self._authorize(scope=scope)
                self.assertEqual(400, response.status)

    def test_authorize_missing_refresh_token(self):
        # The authorization server returns no refresh token unless the client
        # requested offline access
        token_response = self._mock_token_response()
        del token_response['refresh_token']
        with patch.object(OAuth2Client, 'token_for_code', return_value=token_response):
            response = self._authorize()
        self.assertEqual(400, response.status)
        self.assertEqual({
            'Code': 'BadRequestError',
            'Message': 'Be sure to specify `access_type=offline` and `prompt=consent`, '
                       'when requesting the authorization code'
        }, json.loads(response.data))
        self.assertIsNone(self._service._load_user(self._mock_identity))

    def test_authorize_rejected_by_authorization_server(self):
        # Only a rejected authorization code is the client's fault
        message = 'The authorization server rejected the authorization code'
        for status, error, expected_status, expected_message in [
            (400, 'invalid_grant', 400, message),
            (400, 'unauthorized_client', 500, None),
            (401, 'invalid_client', 500, None),
            (500, 'internal_failure', 500, None),
            (503, 'temporarily_unavailable', 500, None)
        ]:
            with self.subTest(status=status, error=error):
                response = Mock(status=status, data=json.dumps({'error': error}).encode())
                http_client = Mock(request=Mock(return_value=response))
                # The class-wide mock secret doesn't match the redaction regex
                # that `token_for_code` enforces
                with (
                    patch.object(UserService, '_client_secret',
                                 new_callable=PropertyMock,
                                 return_value='GOCSPX-mock_client_secret'),
                    patch.object(OAuth2Client, '_http_client',
                                 new_callable=PropertyMock,
                                 return_value=http_client)
                ):
                    response = self._authorize()
                http_client.request.assert_called_once()
                self.assertEqual(expected_status, response.status)
                if expected_message is not None:
                    self.assertEqual({
                        'Code': 'BadRequestError',
                        'Message': expected_message
                    }, json.loads(response.data))
                self.assertIsNone(self._service._load_user(self._mock_identity))

    def test_authorize_form(self):
        redirect_uri = 'https://example.org/oauth2-redirect.html'
        params = dict(code=self._mock_auth_code, redirect_uri=redirect_uri)
        with self._mock_token_for_code() as token_for_code:
            response = self._authorize_form(**params)
            self.assertEqual(200, response.status)
            token_for_code.assert_called_once_with(
                authorization_code=self._mock_auth_code,
                client_id=self._mock_client_id,
                client_secret='mock_client_secret',
                redirect_uri=redirect_uri
            )
            body = json.loads(response.data)
            self.assertEqual(self._mock_access_token, body['access_token'])
            self.assertNotIn('refresh_token', body)

    def test_authorize_form_missing_parameter(self):
        params = dict(code=self._mock_auth_code,
                      redirect_uri='https://example.org/oauth2-redirect.html')
        with self._mock_token_for_code() as token_for_code:
            for name in params:
                with self.subTest(name=name):
                    other_params = {k: v for k, v in params.items() if k != name}
                    response = self._authorize_form(**other_params)
                    self.assertEqual(400, response.status)
                    message = json.loads(response.data)['Message']
                    self.assertEqual(f'Missing form parameter `{name}`', message)
            with self.subTest('unrelated parameter'):
                response = self._authorize_form(foo='bar')
                self.assertEqual(400, response.status)
            token_for_code.assert_not_called()

    def test_authorize_malformed_body(self):
        url = str(self.base_url.set(path='/user/authorize'))
        json_type, form_type = 'application/json', 'application/x-www-form-urlencoded'
        params = urllib.parse.urlencode(dict(code=self._mock_auth_code,
                                             redirect_uri='https://example.org/oauth2-redirect.html'))
        with self._mock_token_for_code() as token_for_code:
            for description, content_type, body in [
                ('JSON array', json_type, b'[]'),
                ('JSON null', json_type, b'null'),
                ('JSON string', json_type, b'"foo"'),
                ('unknown charset', form_type + '; charset=nonsense', params.encode()),
                ('invalid UTF-8', form_type, b'\xff' + params.encode())
            ]:
                with self.subTest(description):
                    headers = {'Content-Type': content_type}
                    response = self._http_client.request('POST', url, body=body, headers=headers)
                    self.assertEqual(400, response.status)
            token_for_code.assert_not_called()

    def test_authorize_rejects_authorization_header(self):
        url = str(self.base_url.set(path='/user/authorize'))
        body = json.dumps({'code': self._mock_auth_code, 'scope': 'openid email'})
        apat = self._authorize_and_mint()
        with self._mock_token_for_code() as token_for_code:
            # The header is rejected without being parsed, so a malformed one
            # is rejected the same way as a well-formed one
            for description, header in [
                ('access token', f'Bearer {self._mock_access_token}'),
                ('personal access token', f'Bearer {apat.token}'),
                ('no scheme', self._mock_access_token),
                ('other scheme', 'Basic dXNlcjpwYXNz'),
                ('unredactable token', 'Bearer not_a_token')
            ]:
                with self.subTest(description):
                    headers = {'Content-Type': 'application/json', 'Authorization': header}
                    response = self._http_client.request('POST', url, body=body, headers=headers)
                    self.assertEqual(400, response.status)
                    message = 'This endpoint does not accept an Authorization header'
                    self.assertEqual(message, json.loads(response.data)['Message'])
            token_for_code.assert_not_called()

    def test_mint_personal_access_token(self):
        with self._mock_token_for_code():
            with self._mock_token_info() as token_info:
                self._authorize()
                uat_auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
                auth = self._service.verify_access_token(uat_auth)
                apat_auth = self._service.mint_personal_access_token(auth)
                # Authorizing registered the access token, so it was verified
                # without asking the authorization server.
                token_info.assert_not_called()
                header = jwt.get_unverified_header(apat_auth.token)
                self.assertEqual('ES256', header['alg'])
                claims = jwt.decode(apat_auth.token,
                                    options={'verify_signature': False})
                self.assertNotIn('iss', claims)
                self.assertEqual('#' + self._mock_sub, claims['sub'])
                self.assertEqual('0', claims['jti'])
                now = self._service._now()
                self.assertAlmostEqual(UserService.apat_expiration,
                                       claims['exp'] - now,
                                       delta=5)

    def test_mint_personal_access_token_unknown_user(self):
        # A service account never authorizes this application
        with self._mock_service_account_token_info():
            uat_auth = UnverifiedAccessTokenAuthentication(self._mock_service_account_token)
            auth = self._service.verify_access_token(uat_auth)
            with self.assertRaises(ServiceAccountException):
                self._service.mint_personal_access_token(auth)

    def test_verify_access_token(self):
        client_id = self._mock_client_id
        project = self._mock_project
        user = {
            'azp': client_id,
            'aud': client_id,
            'email': self._mock_email,
            'email_verified': 'true'
        }
        service_account_id = self._mock_service_account_id
        service_account = {
            'azp': service_account_id,
            'aud': service_account_id,
            'sub': service_account_id,
            'email': f'indexer@{project}.iam.gserviceaccount.com',
            'email_verified': 'true'
        }
        # Maps each case to the fields to set, or to remove if None, and the
        # expected subject, or None if the token should be rejected
        cases: list[tuple[str, Mapping[str, str | None], str | None]] = [
            # A user's token is only accepted if this application registered
            # it, which it does with every token it obtains
            ('user', user, None),
            ('foreign client', {
                **user,
                'azp': '456-other.apps.googleusercontent.com',
                'aud': '456-other.apps.googleusercontent.com'
            }, None),
            ('service account', service_account, service_account_id),
            ('service account without subject', {
                **service_account,
                'sub': None
            }, service_account_id),
            ('service account with another subject', {
                **service_account,
                'sub': '210987654321098765432'
            }, None),
            ('service account token for another audience', {
                **service_account,
                'aud': '210987654321098765432'
            }, None),
            ('unverified service account', {
                **service_account,
                'email_verified': 'false'
            }, None),
            ('service account without verification status', {
                **service_account,
                'email_verified': None
            }, None),
            ('foreign project', {
                **service_account,
                'email': 'indexer@other-project.iam.gserviceaccount.com'
            }, None),
            ('service account without email', {
                **service_account,
                'email': None,
                'email_verified': None
            }, None),
            ('unexpected party', {
                **user,
                'azp': service_account_id
            }, None)
        ]
        # Each case uses a different token because valid tokens are registered
        for i, (case, token_info_fields, subject) in enumerate(cases):
            auth = UnverifiedAccessTokenAuthentication(f'{self._mock_access_token}_{i}')
            with self.subTest(case):
                with (
                    patch.object(config, 'google_project', return_value=project),
                    self._mock_token_info() as token_info
                ):
                    for field, value in token_info_fields.items():
                        if value is None:
                            del token_info.return_value[field]
                        else:
                            token_info.return_value[field] = value
                    if subject is None:
                        with self.assertRaises(RejectedAccessTokenError):
                            self._service.verify_access_token(auth)
                    else:
                        verified_auth = self._service.verify_access_token(auth)
                        self.assertIsInstance(verified_auth, AccessTokenAuthentication)
                        self.assertEqual(auth.token, verified_auth.token)
                        identity = self._service._encode_identity(self._mock_iss, subject)
                        self.assertEqual(identity, verified_auth.identity())
        with self.subTest('rejected by authorization server'):
            auth = UnverifiedAccessTokenAuthentication(f'{self._mock_access_token}_rejected')
            with self._mock_token_info() as token_info:
                token_info.side_effect = InvalidAccessTokenError
                with self.assertRaises(InvalidAccessTokenError):
                    self._service.verify_access_token(auth)

    def test_verify_registered_access_token(self):
        auth = UnverifiedAccessTokenAuthentication(self._mock_service_account_token)
        with self._mock_service_account_token_info() as token_info:
            first, second = (self._service.verify_access_token(auth) for _ in range(2))
            token_info.assert_called_once_with(auth.token)
        self.assertEqual(first, second)
        identity = self._service._encode_identity(self._mock_iss, self._mock_service_account_id)
        self.assertEqual(identity, second.identity())
        self.assertTrue(second.service_account)

    def test_verify_expired_registered_access_token(self):
        auth = UnverifiedAccessTokenAuthentication(self._mock_service_account_token)
        now = self._service._now()
        with self._mock_service_account_token_info() as token_info:
            self._service.verify_access_token(auth)
            # The mock reports that the token expires in an hour
            with patch.object(UserService, '_now', return_value=now + 3600):
                self._service.verify_access_token(auth)
            self.assertEqual(2, token_info.call_count)

    def test_reverify_access_token(self):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_code()
        ):
            self._authorize()
        auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
        interval = UserService.reverification_interval
        for elapsed, verified in [
            (interval - 1, False),
            (interval, True),
            # Reverification restarts the interval
            (2 * interval - 1, False),
            (2 * interval, True)
        ]:
            with self.subTest(elapsed=elapsed):
                with (
                    patch.object(UserService, '_now', return_value=now + elapsed),
                    self._mock_token_info() as token_info
                ):
                    verified_auth = self._service.verify_access_token(auth)
                if verified:
                    token_info.assert_called_once_with(auth.token)
                else:
                    token_info.assert_not_called()
                self.assertEqual(self._mock_identity, verified_auth.identity())

    def test_reverify_unusable_access_token(self):
        interval = UserService.reverification_interval
        foreign_user_token_info = TokenInfoResponse(azp=self._mock_client_id,
                                                    aud=self._mock_client_id,
                                                    sub='210987654321098765432',
                                                    exp='9999999999',
                                                    expires_in='3600')
        cases: list[tuple[str, ContextManager, int, str | None]] = [
            (
                'revoked',
                patch.object(OAuth2Client, 'token_info', side_effect=InvalidAccessTokenError),
                401,
                'InvalidBearerAccessTokenError'
            ),
            (
                'issued to another client',
                self._mock_token_info(aud='456-other_client_id.apps.googleusercontent.com'),
                401,
                'RejectedBearerAccessTokenError'
            ),
            (
                'issued to another user',
                patch.object(OAuth2Client, 'token_info', return_value=foreign_user_token_info),
                401,
                'RejectedBearerAccessTokenError'
            ),
            (
                # A failure to reverify the token fails closed. The resulting
                # 5xx trips an alarm.
                'unexpected response',
                patch.object(OAuth2Client, 'token_info',
                             side_effect=AssertionError(R('Unexpected response status', 503))),
                500,
                None
            )
        ]
        for description, context, status, code in cases:
            with self.subTest(description):
                now = self._service._now()
                with (
                    patch.object(UserService, '_now', return_value=now),
                    self._mock_token_for_code()
                ):
                    self._authorize()
                with (
                    patch.object(UserService, '_now', return_value=now + interval),
                    context
                ):
                    for response in self._token_responses(self._mock_access_token):
                        self.assertEqual(status, response.status)
                        if status == 401:
                            expected_body = {
                                'Code': code,
                                'Message': self._access_token_messages[not_none(code)]
                            }
                            self.assertEqual(expected_body, json.loads(response.data))

    def test_authorize_registers_access_token(self):
        with self._mock_token_for_code():
            self._authorize()
        auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
        with self._mock_token_info() as token_info:
            verified_auth = self._service.verify_access_token(auth)
            token_info.assert_not_called()
        self.assertEqual(self._mock_identity, verified_auth.identity())
        self.assertFalse(verified_auth.service_account)

    def test_exchange_token(self):
        apat = self._authorize_and_mint()
        with self._mock_token_for_refresh() as token_for_refresh:
            results = [self._service.exchange_token(apat) for _ in range(2)]
        # The access token obtained by authorizing belongs to the session that
        # authorization started, so the APAT session needs one of its own,
        # which it then reuses
        token_for_refresh.assert_called_once_with(
            refresh_token=self._mock_refresh_token(),
            client_id=self._mock_client_id,
            client_secret='mock_client_secret'
        )
        for result in results:
            self.assertIsInstance(result, ExchangedAccessTokenAuthentication)
            self.assertEqual(self._refreshed_access_token, result.token)
            self.assertEqual(apat.token, result.apat.token)
        self.assertEqual([self._refreshed_access_token],
                         self._session_tokens()[UserService.apat_session_id])
        self.assertEqual([[self._mock_access_token]], self._user_session_tokens())

    def test_exchange_token_refreshes_expired(self):
        apat = self._authorize_and_mint()
        first_token, second_token = 'ya29.first_access_token', 'ya29.second_access_token'
        now = self._service._now()
        with self._mock_token_for_refresh(first_token, second_token) as token_for_refresh:
            with patch.object(UserService, '_now', return_value=now):
                result = self._service.exchange_token(apat)
            self.assertEqual(first_token, result.token)
            with patch.object(UserService, '_now', return_value=now + 3600):
                result = self._service.exchange_token(apat)
                self.assertEqual(second_token, result.token)
                self.assertEqual(2, token_for_refresh.call_count)
                # The expired access token was pruned from the session
                self.assertEqual([second_token],
                                 self._session_tokens()[UserService.apat_session_id])
                auth = UnverifiedAccessTokenAuthentication(second_token)
                with self._mock_token_info() as token_info:
                    verified_auth = self._service.verify_access_token(auth)
                    token_info.assert_not_called()
        self.assertEqual(self._mock_identity, verified_auth.identity())

    def test_exchange_token_rejected_refresh_token(self):
        apat = self._authorize_and_mint()
        with patch.object(OAuth2Client, 'token_for_refresh', side_effect=InvalidRefreshTokenError):
            with self.assertRaises(DeauthorizedPersonalAccessTokenError):
                self._service.exchange_token(apat)
        self.assertNotIn(UserService.apat_session_id, self._session_tokens())

    @patch.object(Config, 'reauthorization_limit', new_callable=PropertyMock, return_value=1800)
    def test_exchange_token_suspended(self, _reauthorization_limit):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_refresh()
        ):
            apat = self._authorize_and_mint()
            self._service.exchange_token(apat)
        with (
            patch.object(UserService, '_now', return_value=now + 1800),
            self._mock_token_for_refresh() as token_for_refresh,
            self._mock_token_info()
        ):
            # Even an access token in the APAT session that remains valid isn't
            # returned
            with self.assertRaises(SuspendedPersonalAccessTokenError):
                self._service.exchange_token(apat)
            # Logging in again makes the APAT usable again. The login ended
            # the APAT session, so the exchange starts a new one.
            with self._mock_token_for_code():
                self._authorize()
            result = self._service.exchange_token(apat)
            token_for_refresh.assert_called_once()
        self.assertEqual(self._refreshed_access_token, result.token)

    def test_exchange_token_reverifies_stored_token(self):
        # The time of verification recorded while exchanging must be the same
        # as the time the elapsed times below are relative to
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_refresh() as token_for_refresh
        ):
            apat = self._authorize_and_mint()
            self._service.exchange_token(apat)
            token_for_refresh.reset_mock()
            interval = UserService.reverification_interval
            for elapsed, verified in [(interval - 1, False), (interval, True)]:
                with self.subTest(elapsed=elapsed):
                    with (
                        patch.object(UserService, '_now', return_value=now + elapsed),
                        self._mock_token_info() as token_info
                    ):
                        result = self._service.exchange_token(apat)
                    if verified:
                        token_info.assert_called_once_with(self._refreshed_access_token)
                    else:
                        token_info.assert_not_called()
                    self.assertEqual(self._refreshed_access_token, result.token)
            token_for_refresh.assert_not_called()

    def test_exchange_token_revoked_stored_token(self):
        apat = self._authorize_and_mint()
        now = self._service._now()
        with self._mock_token_for_refresh() as token_for_refresh:
            self._service.exchange_token(apat)
            token_for_refresh.reset_mock()
            with (
                patch.object(UserService, '_now', return_value=now + UserService.reverification_interval),
                patch.object(OAuth2Client, 'token_info', side_effect=InvalidAccessTokenError)
            ):
                with self.assertRaises(DeauthorizedPersonalAccessTokenError):
                    self._service.exchange_token(apat)
            token_for_refresh.assert_not_called()
        # Logging in again makes the APAT usable again right away, even though
        # the revoked access token in the APAT session hasn't expired yet
        new_refresh_token = '1//new_refresh_token'
        with self._mock_token_for_code(refresh_token=new_refresh_token):
            self._authorize()
        with self._mock_token_for_refresh() as token_for_refresh:
            result = self._service.exchange_token(apat)
        token_for_refresh.assert_called_once_with(
            refresh_token=new_refresh_token,
            client_id=self._mock_client_id,
            client_secret='mock_client_secret'
        )
        self.assertEqual(self._refreshed_access_token, result.token)

    def test_exchange_token_unregistered_stored_token(self):
        apat = self._authorize_and_mint()
        first_token, second_token = 'ya29.first_access_token', 'ya29.second_access_token'
        with self._mock_token_for_refresh(first_token, second_token) as token_for_refresh:
            self._service.exchange_token(apat)
            key = self._service._access_token_key(first_token)
            aws.dynamodb.delete_item(TableName=UserService._access_token_table_name,
                                     Key={UserService.access_token_key_attribute: {'S': key}})
            result = self._service.exchange_token(apat)
        self.assertEqual(second_token, result.token)
        self.assertEqual(2, token_for_refresh.call_count)
        self.assertEqual([first_token, second_token],
                         self._session_tokens()[UserService.apat_session_id])

    def test_exchange_token_expired_user(self):
        apat = self._authorize_and_mint()
        key = self._mock_identity
        aws.dynamodb.delete_item(TableName=UserService._user_table_name,
                                 Key={UserService.user_key_attribute: {'S': key}})
        with self.assertRaises(OrphanedPersonalAccessTokenError):
            self._service.exchange_token(apat)

    def test_exchange_token_recreated_user(self):
        now = self._service._now()
        with patch.object(UserService, '_now', return_value=now - 60):
            old_apat = self._authorize_and_mint()
        with self._mock_token_info():
            response = self._revoke(self._mock_access_token)
            self.assertEqual(204, response.status)
        self._delete_user()
        # The new item's range of valid jtis starts over at 0, so it includes
        # the jti of the old APAT
        new_apat = self._authorize_and_mint()
        self.assertEqual(old_apat.jti, new_apat.jti)
        with self._mock_token_for_refresh():
            self._service.exchange_token(new_apat)
            with self.assertRaises(OrphanedPersonalAccessTokenError):
                self._service.exchange_token(old_apat)

    def test_authorize_keeps_creation_time(self):
        now = self._service._now()
        for authorization_time in [now, now + 60]:
            with (
                patch.object(UserService, '_now', return_value=authorization_time),
                self._mock_token_for_code()
            ):
                self._authorize()
            self.assertEqual(now, self._load_user()['creation_time'])

    def test_token_for_refresh(self):
        for status, error, expected in [
            (400, 'invalid_grant', InvalidRefreshTokenError),
            (400, 'invalid_client', AssertionError),
            (500, 'invalid_grant', AssertionError)
        ]:
            with self.subTest(status=status, error=error):
                response = Mock(status=status, data=json.dumps({'error': error}).encode())
                http_client = Mock(request=Mock(return_value=response))
                with patch.object(OAuth2Client, '_http_client',
                                  new_callable=PropertyMock,
                                  return_value=http_client):
                    with self.assertRaises(expected):
                        OAuth2Client().token_for_refresh(refresh_token=self._mock_refresh_token(),
                                                         client_id=self._mock_client_id,
                                                         client_secret='GOCSPX-mock_client_secret')
                http_client.request.assert_called_once()

    def test_exchange_token_invalid_jwt(self):
        auth = UnverifiedPersonalAccessTokenAuthentication(token='eyJ.not.a.jwt')
        with self.assertRaises(InauthenticPersonalAccessTokenError):
            self._service.exchange_token(auth)

    def test_exchange_token_expired_jwt(self):
        apat = self._authorize_and_mint()
        with patch.object(jwt.PyJWT, 'decode', side_effect=jwt.exceptions.ExpiredSignatureError):
            with self.assertRaises(ExpiredPersonalAccessTokenError):
                self._service.exchange_token(apat)

    def test_exchange_token_forged_jwt(self):
        from cryptography.hazmat.primitives.asymmetric import (
            ec,
        )
        private_key = ec.generate_private_key(ec.SECP256R1())
        token = jwt.encode(
            {'sub': '#y'},
            key=private_key,
            algorithm='ES256'
        )
        auth = UnverifiedPersonalAccessTokenAuthentication(token=token)
        with self.assertRaises(InauthenticPersonalAccessTokenError):
            self._service.exchange_token(auth)

    def test_apat_survives_reauthorization(self):
        apat = self._authorize_and_mint()
        with self._mock_token_for_refresh():
            self._service.exchange_token(apat)
        new_refresh_token = '1//new_refresh_token'
        with self._mock_token_for_code(refresh_token=new_refresh_token):
            self._authorize()
        with self._mock_token_for_refresh() as token_for_refresh:
            result = self._service.exchange_token(apat)
        # The login ended the APAT session, so the exchange starts a new one
        # with the new refresh token
        token_for_refresh.assert_called_once_with(
            refresh_token=new_refresh_token,
            client_id=self._mock_client_id,
            client_secret='mock_client_secret'
        )
        self.assertEqual(self._refreshed_access_token, result.token)

    def test_exchange_token_revoked(self):
        apat = self._authorize_and_mint()
        with self._mock_token_info():
            uat_auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
            auth = self._service.verify_access_token(uat_auth)
            self._service.revoke_personal_access_tokens(auth)
        with self.assertRaises(RevokedPersonalAccessTokenError):
            self._service.exchange_token(apat)

    def test_multiple_apats(self):
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                uat_auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
                auth = self._service.verify_access_token(uat_auth)
                apat1 = self._service.mint_personal_access_token(auth)
                apat2 = self._service.mint_personal_access_token(auth)
        # All of a user's APATs share one session
        with self._mock_token_for_refresh() as token_for_refresh:
            result1 = self._service.exchange_token(apat1)
            result2 = self._service.exchange_token(apat2)
        token_for_refresh.assert_called_once()
        self.assertEqual(self._refreshed_access_token, result1.token)
        self.assertEqual(self._refreshed_access_token, result2.token)

    def test_authorize_stores_access_token_expiration(self):
        with self._mock_token_for_code():
            self._authorize()
            [session] = self._load_user()['sessions'].values()
            [access_token] = session['access_tokens']
            now = self._service._now()
            self.assertAlmostEqual(3600, access_token['expiration'] - now, delta=5)

    def test_authorize_stores_authorization_time(self):
        now = self._service._now()
        for authorization_time in [now, now + 60]:
            with self.subTest(authorization_time=authorization_time):
                with (
                    patch.object(UserService, '_now', return_value=authorization_time),
                    self._mock_token_for_code()
                ):
                    self._authorize()
                self.assertEqual(authorization_time, self._load_user()['authorization_time'])

    def test_token(self):
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                response = self._get_token(self._mock_access_token)
                self.assertEqual(200, response.status)
                body = json.loads(response.data)
                self.assertIn('token', body)
                header = jwt.get_unverified_header(body['token'])
                self.assertEqual('ES256', header['alg'])

    def test_token_rejects_pat(self):
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                uat_auth = UnverifiedAccessTokenAuthentication(self._mock_access_token)
                auth = self._service.verify_access_token(uat_auth)
                apat = self._service.mint_personal_access_token(auth)
                response = self._get_token(apat.token)
                self.assertEqual(400, response.status)

    def test_token_unauthenticated(self):
        response = self._get_token()
        self.assertEqual(401, response.status)

    def test_token_type(self):
        for args, message in [
            ({}, 'Missing required query parameter `type`'),
            ({'type': 'refresh_token'}, 'Invalid value for `type`'),
            ({'type': 'api_token', 'foo': 'bar'}, 'Unknown query parameter `foo`')
        ]:
            with self.subTest(args=args):
                response = self._request('GET', '/user/token', self._mock_access_token, args=args)
                self.assertEqual(400, response.status)
                self.assertEqual(message, json.loads(response.data)['Message'])

    def test_revoke(self):
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                response = self._revoke(self._mock_access_token)
                self.assertEqual(204, response.status)

    def test_revoke_invalidates_apat(self):
        apat = self._authorize_and_mint()
        with self._mock_token_info():
            response = self._revoke(self._mock_access_token)
            self.assertEqual(204, response.status)
        with self.assertRaises(RevokedPersonalAccessTokenError):
            self._service.exchange_token(apat)

    def test_too_many_concurrent_writes(self):
        with self._mock_token_for_code():
            self._authorize()
        with (
            self._mock_token_info(),
            patch.object(UserService, '_store_user', return_value=None) as store_user
        ):
            response = self._get_token(self._mock_access_token)
        self.assertEqual(500, response.status)
        self.assertEqual(UserService._user_update_attempts, store_user.call_count)

    def test_revoke_rejects_pat(self):
        apat = self._authorize_and_mint()
        response = self._revoke(apat.token)
        self.assertEqual(400, response.status)

    def test_revoke_unauthenticated(self):
        response = self._revoke()
        self.assertEqual(401, response.status)

    def test_user_endpoints_reject_service_account(self):
        # Only the first request verifies the token with the authorization
        # server, the others find it in the registry. The token is fresh, so
        # refreshing it wouldn't even load the user.
        with self._mock_service_account_token_info() as token_info:
            responses = self._token_responses(self._mock_service_account_token)
            token_info.assert_called_once()
        expected_body = {
            'Code': 'ServiceAccountAccessTokensNotSupportedError',
            'Message': 'Service account access tokens not supported by this endpoint'
        }
        for response in responses:
            self.assertEqual(403, response.status)
            self.assertEqual(expected_body, json.loads(response.data))

    def test_interior_case_class(self):
        cause = InvalidAccessTokenError()
        with self.assertRaises(AssertionError):
            UnusableBearerAccessTokenError('Unusable access token', cause=cause)
        InvalidBearerAccessTokenError(cause=cause)

    def test_unauthorized_cases(self):
        """
        Every exception that an endpoint translates into a 401 should be
        translated into an exception whose class represents a documented case
        of that response, a different one for each translated exception.
        """
        controller = self._app.user_controller  # type: ignore[attr-defined]
        exceptions = {
            cls
            for module in [azul.oauth2, azul.service.user_service]
            for cls in vars(module).values()
            if (
                isinstance(cls, type)
                and issubclass(cls, Exception)
                and cls.__module__ == module.__name__
                # Only its subclasses are raised
                and cls is not InvalidPersonalAccessTokenError
            )
        }
        translations: dict[type[Exception], set[str]] = defaultdict(set)
        # The endpoints of the user controller
        for cls in exceptions:
            for context in [controller._rejecting_unusable_token,
                            controller._rejecting_unusable_session]:
                try:
                    with context():
                        raise cls()
                except UnauthorizedError as e:
                    self.assertIsInstance(e, InvalidBearerTokenError)
                    translations[cls].add(type(e).__name__)
                except Exception:
                    pass
        # The endpoints of the other controllers, which verify the token in
        # `ServiceController._authentication`. A JWT-shaped token passes the
        # syntax check as a personal access token.
        apat = 'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl'
        for cls in exceptions:
            for method, token in [
                ('verify_access_token', self._mock_access_token),
                ('exchange_token', apat)
            ]:
                with patch.object(UserService, method, side_effect=cls()):
                    response = self._request('GET', '/repository/sources', token)
                if response.status == 401:
                    challenge = response.headers['WWW-Authenticate']
                    self.assertTrue(challenge.startswith('Bearer error="invalid_token", '))
                    translations[cls].add(json.loads(response.data)['Code'])
        for cls, codes in translations.items():
            with self.subTest(exception=cls.__name__):
                self.assertEqual(1, len(codes))
                code = one(codes)
                # Classes that merely group cases have subclasses
                self.assertEqual([], getattr(azul.chalice, code).__subclasses__())
        codes = [one(codes) for codes in translations.values()]
        self.assertEqual(len(codes), len(set(codes)))

    def test_repository_unauthorized(self):
        # A repository that rejects the access token causes a 401, which
        # distinguishes an access token in the request from one obtained in
        # exchange for an APAT in the request
        error = RepositoryAuthenticationError('Not authorized')
        apat = 'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl'
        at_auth = AccessTokenAuthentication(token=self._mock_access_token,
                                            identity='123',
                                            expiration=self._service._now() + 3600,
                                            service_account=False)
        apat_auth = PersonalAccessTokenAuthentication(token=apat,
                                                      identity='123',
                                                      jti='0',
                                                      iat=self._service._now())
        exchanged_auth = devolve(ExchangedAccessTokenAuthentication, at_auth, apat=apat_auth)
        cases = [
            (
                self._mock_access_token,
                'verify_access_token',
                at_auth,
                'RepositoryRejectedBearerAccessTokenError'
            ),
            (
                apat,
                'exchange_token',
                exchanged_auth,
                'RepositoryRejectedExchangedAccessTokenError'
            )
        ]
        for token, method, authentication, code in cases:
            with self.subTest(code=code):
                with (
                    patch.object(UserService, method, return_value=authentication),
                    patch.object(SourceService, 'list_sources', side_effect=error)
                ):
                    response = self._request('GET', '/repository/sources', token)
                self.assertEqual(401, response.status)
                self.assertEqual({
                    'Code': code,
                    'Message': 'Authentication rejected by repository. '
                               'This may be fixed after the user authorizes this application again.'
                }, json.loads(response.data))
                self.assertEqual(
                    'Bearer error="invalid_token", '
                    'error_description="RepositoryAuthenticationError: Not authorized"',
                    response.headers['WWW-Authenticate']
                )

    def test_repository_deauthorized_apat(self):
        # A request authenticated with an APAT of a user whose authorization
        # was revoked or has expired causes a 401 that names the remedy,
        # whether Google rejects the access token stored for the APAT session
        # when it is verified again, or the refresh token once that access
        # token has expired
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_refresh()
        ):
            apat = self._authorize_and_mint()
            self._service.exchange_token(apat)
        cases = [
            (now + UserService.reverification_interval, 'token_info', InvalidAccessTokenError),
            (now + 3600, 'token_for_refresh', InvalidRefreshTokenError)
        ]
        for later, method, error in cases:
            with self.subTest(method=method):
                with (
                    patch.object(UserService, '_now', return_value=later),
                    patch.object(OAuth2Client, method, side_effect=error) as mock
                ):
                    response = self._request('GET', '/repository/sources', apat.token)
                    mock.assert_called_once()
                self.assertEqual(401, response.status)
                self.assertEqual({
                    'Code': 'DeauthorizedBearerPersonalAccessTokenError',
                    'Message': 'Authorization was revoked or has expired. '
                               'The user must authorize this application again.'
                }, json.loads(response.data))
                self.assertEqual(
                    'Bearer error="invalid_token", '
                    'error_description="DeauthorizedPersonalAccessTokenError"',
                    response.headers['WWW-Authenticate']
                )

    def test_repository_forbidden(self):
        # A repository that accepts the authentication but refuses access
        # causes a 403
        error = RepositoryAuthorizationError('Not registered')
        with patch.object(SourceService, 'list_sources', side_effect=error):
            response = self._request('GET', '/repository/sources')
        self.assertEqual(403, response.status)
        self.assertEqual({
            'Code': 'RepositoryRefusedAccessError',
            'Message': 'Access forbidden by repository'
        }, json.loads(response.data))

    @patch.object(OAuth2Client, 'token_for_refresh')
    def test_refresh(self, token_for_refresh):
        refreshed_token = 'ya29.refreshed_access_token'
        # The authorization server may rotate the refresh token, which must not
        # reach the client
        token_for_refresh.return_value = TokenForCodeResponse(
            access_token=refreshed_token,
            expires_in=3599,
            scope='openid email',
            token_type='Bearer',
            id_token='mock_id_token',
            refresh_token=self._mock_refresh_token('mock_rotated_refresh_token'),
            refresh_token_expires_in=86400
        )
        window = UserService.refresh_window
        now = self._service._now()
        for expires_in, expected_token in [
            (3600, self._mock_access_token),
            (window + 1, self._mock_access_token),
            (window, refreshed_token),
            (1, refreshed_token)
        ]:
            with self.subTest(expires_in=expires_in):
                self._delete_user()
                # The mock token response reports that the token expires in an
                # hour, and authorization registers it as such
                with (
                    patch.object(UserService, '_now', return_value=now),
                    self._mock_token_for_code()
                ):
                    self._authorize()
                with (
                    patch.object(UserService, '_now', return_value=now + 3600 - expires_in),
                    self._mock_token_info() as token_info
                ):
                    response = self._refresh(self._mock_access_token)
                    if 3600 - expires_in < UserService.reverification_interval:
                        token_info.assert_not_called()
                    else:
                        token_info.assert_called_once_with(self._mock_access_token)
                self.assertEqual(200, response.status)
                body = json.loads(response.data)
                self.assertEqual(expected_token, body['access_token'])
                self.assertEqual('Bearer', body['token_type'])
                if expected_token == refreshed_token:
                    expected_body = {
                        'access_token': refreshed_token,
                        'expires_in': 3599,
                        'scope': 'openid email',
                        'token_type': 'Bearer',
                        'id_token': 'mock_id_token'
                    }
                    self.assertEqual(expected_body, body)
                    token_for_refresh.assert_called_once_with(
                        refresh_token=self._mock_refresh_token(),
                        client_id=self._mock_client_id,
                        client_secret='mock_client_secret'
                    )
                    # The fresh token is registered and doesn't require
                    # verification with the authorization server
                    with self._mock_token_info() as token_info:
                        uat_auth = UnverifiedAccessTokenAuthentication(refreshed_token)
                        at_auth = self._service.verify_access_token(uat_auth)
                        token_info.assert_not_called()
                    self.assertEqual(self._mock_identity, at_auth.identity())
                else:
                    self.assertEqual(expires_in, body['expires_in'])
                    self.assertIsNone(body['scope'])
                    token_for_refresh.assert_not_called()
                # The fresh token joined the session of the token it replaces
                [session_tokens] = self._user_session_tokens()
                self.assertEqual(expected_token, session_tokens[-1])
                token_for_refresh.reset_mock()

    @patch.object(OAuth2Client, 'token_for_refresh')
    def test_refresh_foreign_token(self, token_for_refresh):
        with self._mock_token_for_code():
            self._authorize()
        # A token of the same user that this application didn't obtain
        foreign_token = 'ya29.foreign_access_token'
        window = UserService.refresh_window
        for expires_in in [window + 1, window]:
            with self.subTest(expires_in=expires_in):
                with self._mock_token_info(expires_in=expires_in) as token_info:
                    response = self._refresh(foreign_token)
                    token_info.assert_called_once_with(foreign_token)
                self.assertEqual(401, response.status)
                expected_body = {
                    'Code': 'RejectedBearerAccessTokenError',
                    'Message': 'Access token rejected by this application'
                }
                self.assertEqual(expected_body, json.loads(response.data))
                token_for_refresh.assert_not_called()

    def test_refresh_rejected_refresh_token(self):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_code()
        ):
            self._authorize()
        window = UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=now + 3600 - window),
            self._mock_token_info(),
            patch.object(OAuth2Client, 'token_for_refresh', side_effect=InvalidRefreshTokenError)
        ):
            response = self._refresh(self._mock_access_token)
        self.assertEqual(401, response.status)
        expected_body = {
            'Code': 'DeauthorizedBearerAccessTokenError',
            'Message': 'Authorization was revoked or has expired. '
                       'The user must authorize this application again.'
        }
        self.assertEqual(expected_body, json.loads(response.data))
        self.assertEqual([[self._mock_access_token]], self._user_session_tokens())

    _unknown_session_body = {
        'Code': 'UnassociatedBearerAccessTokenError',
        'Message': 'Access token not associated with an authorization. '
                   'The user must authorize this application again.'
    }

    _access_token_messages = {
        'InvalidBearerAccessTokenError': 'Access token rejected by authorization server',
        'RejectedBearerAccessTokenError': 'Access token rejected by this application'
    }

    _unregistered_body = {
        'Code': 'RejectedBearerAccessTokenError',
        'Message': 'Access token rejected by this application'
    }

    _past_limit_body = {
        'Code': 'LapsedBearerAccessTokenError',
        'Message': 'Authorization lapsed. '
                   'The user must authorize this application again.'
    }

    def test_refresh_limit(self):
        limit = config.reauthorization_limit
        now = self._service._now()
        # When the access token obtained by authorization is due for a refresh
        due = now + 3600 - UserService.refresh_window
        for authorization_time, expected_token in [
            (due - limit + 1, self._refreshed_access_token),
            (due - limit, None)
        ]:
            with self.subTest(authorization_time=authorization_time):
                self._delete_user()
                with (
                    patch.object(UserService, '_now', return_value=now),
                    self._mock_token_for_code()
                ):
                    self._authorize()
                self._set_session_authorization_time(authorization_time)
                with (
                    patch.object(UserService, '_now', return_value=due),
                    self._mock_token_info(),
                    self._mock_token_for_refresh() as token_for_refresh
                ):
                    response = self._refresh(self._mock_access_token)
                body = json.loads(response.data)
                if expected_token is None:
                    self.assertEqual(401, response.status)
                    self.assertEqual(self._past_limit_body, body)
                    token_for_refresh.assert_not_called()
                    self.assertEqual([[self._mock_access_token]], self._user_session_tokens())
                else:
                    self.assertEqual(200, response.status)
                    self.assertEqual(expected_token, body['access_token'])
                    token_for_refresh.assert_called_once()
                    self.assertEqual([[self._mock_access_token, expected_token]],
                                     self._user_session_tokens())
                # A refresh doesn't count as an authorization
                user = self._load_user()
                self.assertEqual(now, user['authorization_time'])
                [session] = user['sessions'].values()
                self.assertEqual(authorization_time, session['authorization_time'])

    @patch.object(OAuth2Client, 'token_for_refresh')
    def test_refresh_past_limit_unchanged(self, token_for_refresh):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_code()
        ):
            self._authorize()
        # An access token that isn't due for a refresh is returned unchanged,
        # even past the limit
        self._set_session_authorization_time(now - 2 * config.reauthorization_limit)
        with patch.object(UserService, '_now', return_value=now):
            response = self._refresh(self._mock_access_token)
        self.assertEqual(200, response.status)
        self.assertEqual(self._mock_access_token, json.loads(response.data)['access_token'])
        token_for_refresh.assert_not_called()

    def test_refresh_stored_token(self):
        stored_token = 'ya29.stored_access_token'
        window = UserService.refresh_window
        now = self._service._now()
        # When the access token obtained by authorization is due for a refresh
        due = now + 3600 - window
        for stored_expires_in, past_limit, expected_token in [
            (window + 1, False, stored_token),
            (window, False, self._refreshed_access_token),
            # The stored access token is returned only within the limit
            (window + 1, True, None)
        ]:
            with self.subTest(stored_expires_in=stored_expires_in, past_limit=past_limit):
                self._delete_user()
                with (
                    patch.object(UserService, '_now', return_value=now),
                    self._mock_token_for_code()
                ):
                    self._authorize()
                if past_limit:
                    self._set_session_authorization_time(due - config.reauthorization_limit)
                # Another request has added a fresh access token to the session
                sessions = self._load_user()['sessions']
                [session] = sessions.values()
                session['access_tokens'].append(StoredAccessToken(access_token=stored_token,
                                                                  expiration=due + stored_expires_in))
                self._store_sessions(sessions)
                with (
                    patch.object(UserService, '_now', return_value=due),
                    self._mock_token_info(),
                    self._mock_token_for_refresh() as token_for_refresh
                ):
                    response = self._refresh(self._mock_access_token)
                body = json.loads(response.data)
                if expected_token is None:
                    self.assertEqual(401, response.status)
                    token_for_refresh.assert_not_called()
                    self.assertEqual([[self._mock_access_token, stored_token]],
                                     self._user_session_tokens())
                else:
                    self.assertEqual(200, response.status)
                    self.assertEqual(expected_token, body['access_token'])
                    [session_tokens] = self._user_session_tokens()
                    self.assertEqual(expected_token, session_tokens[-1])
                    if expected_token == stored_token:
                        self.assertEqual(stored_expires_in, body['expires_in'])
                        self.assertIsNone(body['scope'])
                        token_for_refresh.assert_not_called()
                    else:
                        token_for_refresh.assert_called_once()

    def test_refresh_session(self):
        # The scenario this guards against is an access token stolen from a
        # user who keeps logging in
        stolen_token, later_token = 'ya29.stolen_access_token', 'ya29.later_access_token'
        window, limit = UserService.refresh_window, config.reauthorization_limit
        now = self._service._now()
        due = now + 3600 - window
        with self._mock_token_for_code(access_token=stolen_token):
            with patch.object(UserService, '_now', return_value=now):
                self._authorize()
        with self._mock_token_for_code(access_token=later_token):
            with patch.object(UserService, '_now', return_value=due - window + 60):
                self._authorize()
        with self.subTest('fresh token in other session'):
            # A refresh of an access token from the earlier session doesn't
            # return a fresh access token from the later session
            with (
                patch.object(UserService, '_now', return_value=due),
                self._mock_token_info(),
                self._mock_token_for_refresh() as token_for_refresh
            ):
                response = self._refresh(stolen_token)
            self.assertEqual(200, response.status)
            self.assertEqual(self._refreshed_access_token, json.loads(response.data)['access_token'])
            token_for_refresh.assert_called_once()
            self.assertEqual([[stolen_token, self._refreshed_access_token], [later_token]],
                             self._user_session_tokens())
        with self.subTest('later authorization'):
            # When the access token obtained by the previous refresh is due
            # for a refresh
            later_due = due + 3600 - window
            # The limit applies to the session's authorization, regardless of
            # any later one. The earlier session reaches the limit then, the
            # later one a second after.
            sessions = self._load_user()['sessions']
            for session in sessions.values():
                tokens = [t['access_token'] for t in session['access_tokens']]
                session['authorization_time'] = later_due - limit + (stolen_token not in tokens)
            self._store_sessions(sessions)
            with (
                patch.object(UserService, '_now', return_value=later_due),
                self._mock_token_info(),
                self._mock_token_for_refresh() as token_for_refresh
            ):
                response = self._refresh(self._refreshed_access_token)
                self.assertEqual(401, response.status)
                self.assertEqual(self._past_limit_body, json.loads(response.data))
                response = self._get_token(self._refreshed_access_token)
                self.assertEqual(401, response.status)
                self.assertEqual(self._past_limit_body, json.loads(response.data))
                # The later session is still within the limit
                response = self._refresh(later_token)
                self.assertEqual(200, response.status)
            token_for_refresh.assert_called_once()

    def test_revoke_ends_sessions(self):
        apat = self._authorize_and_mint()
        with self._mock_token_for_refresh():
            apat_session_token = self._service.exchange_token(apat).token
        with self._mock_token_info():
            response = self._revoke(self._mock_access_token)
            self.assertEqual(204, response.status)
            self.assertEqual({}, self._session_tokens())
            with self._mock_token_for_refresh() as token_for_refresh:
                # The access tokens of the ended sessions were unregistered, so
                # they are rejected, even though the authorization server still
                # considers them valid
                for token in [self._mock_access_token, apat_session_token]:
                    for response in self._token_responses(token):
                        self.assertEqual(401, response.status)
                        self.assertEqual(self._unregistered_body, json.loads(response.data))
                # Authorizing again starts a new session without reviving the
                # old ones
                new_token = 'ya29.new_access_token'
                with self._mock_token_for_code(access_token=new_token):
                    self._authorize()
                self.assertEqual([[new_token]], self._user_session_tokens())
                response = self._refresh(self._mock_access_token)
                self.assertEqual(401, response.status)
                token_for_refresh.assert_not_called()
            response = self._get_token(new_token)
            self.assertEqual(200, response.status)

    def test_apat_session_token(self):
        apat = self._authorize_and_mint()
        with self._mock_token_for_refresh():
            at_auth = self._service.exchange_token(apat)
        now = self._service._now()
        due = now + 3600 - UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=due),
            self._mock_token_info(),
            self._mock_token_for_refresh() as token_for_refresh
        ):
            for response in [
                self._refresh(at_auth.token),
                self._get_token(at_auth.token)
            ]:
                self.assertEqual(401, response.status)
                self.assertEqual(self._unknown_session_body, json.loads(response.data))
            token_for_refresh.assert_not_called()

    def test_legacy_user(self):
        # A user whose item was written before the introduction of sessions
        with self._mock_token_for_code():
            self._authorize()
        aws.dynamodb.update_item(TableName=UserService._user_table_name,
                                 Key={UserService.user_key_attribute: {'S': self._mock_identity}},
                                 UpdateExpression='SET access_token = :t, access_token_expiration = :e '
                                                  'REMOVE #sessions',
                                 ExpressionAttributeNames={'#sessions': 'sessions'},
                                 ExpressionAttributeValues={':t': {'S': self._mock_access_token},
                                                            ':e': {'N': '9999999999'}})
        self.assertEqual({}, self._session_tokens())
        due = self._service._now() + 3600 - UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=due),
            self._mock_token_info()
        ):
            for response in [
                self._refresh(self._mock_access_token),
                self._get_token(self._mock_access_token)
            ]:
                self.assertEqual(401, response.status)
                self.assertEqual(self._unknown_session_body, json.loads(response.data))
        # Authorizing again removes the attributes that held the access token
        with self._mock_token_for_code():
            self._authorize()
        item = aws.dynamodb.get_item(TableName=UserService._user_table_name,
                                     Key={UserService.user_key_attribute: {'S': self._mock_identity}})
        self.assertNotIn('access_token', item['Item'])
        self.assertNotIn('access_token_expiration', item['Item'])
        self.assertEqual([[self._mock_access_token]], self._user_session_tokens())

    def test_session_limit(self):
        now = self._service._now()
        limit = UserService.max_sessions
        tokens = [f'ya29.access_token_{i}' for i in range(limit + 1)]
        for i, token in enumerate(tokens):
            with (
                patch.object(UserService, '_now', return_value=now + i),
                self._mock_token_for_code(access_token=token)
            ):
                self._authorize()
        # The session that started earliest was evicted
        self.assertEqual([[token] for token in tokens[1:]], self._user_session_tokens())
        due = now + 3600 - UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=due),
            self._mock_token_info(),
            self._mock_token_for_refresh()
        ):
            # The access token of the evicted session was unregistered
            response = self._get_user(tokens[0])
            self.assertEqual(401, response.status)
            self.assertEqual(self._unregistered_body, json.loads(response.data))
            response = self._refresh(tokens[1])
            self.assertEqual(200, response.status)

    @patch.object(Config, 'reauthorization_limit', new_callable=PropertyMock, return_value=1800)
    def test_authorize_ends_sessions_past_limit(self, _reauthorization_limit):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_refresh()
        ):
            apat = self._authorize_and_mint()
            self._service.exchange_token(apat)
        new_token = 'ya29.new_access_token'
        for later, expected_tokens in [
            (now + 1799, [[self._mock_access_token], [new_token]]),
            # The first session can't be continued, so it is dropped, even
            # though its access token hasn't expired yet
            (now + 1800, [[new_token], [new_token]])
        ]:
            with self.subTest(later=later):
                with (
                    patch.object(UserService, '_now', return_value=later),
                    self._mock_token_for_code(access_token=new_token)
                ):
                    self._authorize()
                self.assertEqual(expected_tokens, self._user_session_tokens())
                # Every authorization ends the APAT session
                self.assertNotIn(UserService.apat_session_id, self._session_tokens())
        # The access token of the dropped session was unregistered
        with self._mock_token_info():
            response = self._get_user(self._mock_access_token)
        self.assertEqual(401, response.status)
        self.assertEqual(self._unregistered_body, json.loads(response.data))

    def test_authorize_ends_apat_session(self):
        apat = self._authorize_and_mint()
        with self._mock_token_for_refresh():
            at_auth = self._service.exchange_token(apat)
        self.assertIn(UserService.apat_session_id, self._session_tokens())
        with self._mock_token_for_code(access_token='ya29.new_access_token'):
            self._authorize()
        self.assertNotIn(UserService.apat_session_id, self._session_tokens())
        # The access token of the APAT session was unregistered
        with self._mock_token_info():
            response = self._get_user(at_auth.token)
        self.assertEqual(401, response.status)
        self.assertEqual(self._unregistered_body, json.loads(response.data))

    def test_authorize_ends_sessions_without_tokens(self):
        now = self._service._now()
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_refresh()
        ):
            apat = self._authorize_and_mint()
            self._service.exchange_token(apat)
        new_token = 'ya29.new_access_token'
        later = now + 3600
        with patch.object(UserService, '_now', return_value=later):
            with self._mock_token_for_code(access_token=new_token):
                self._authorize()
            # The access tokens of both sessions expired, ending even the APAT
            # session
            self.assertEqual([[new_token]], self._user_session_tokens())
            self.assertNotIn(UserService.apat_session_id, self._session_tokens())
            # Exchanging an APAT starts a new APAT session
            with self._mock_token_for_refresh() as token_for_refresh:
                self._service.exchange_token(apat)
            token_for_refresh.assert_called_once()
        apat_session = self._load_user()['sessions'][UserService.apat_session_id]
        self.assertEqual(later, apat_session['authorization_time'])

    def test_concurrent_refresh(self):
        concurrent_token = 'ya29.concurrent_access_token'
        now = self._service._now()
        due = now + 3600 - UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=now),
            self._mock_token_for_code()
        ):
            self._authorize()

        def concurrent_refresh(**_kwargs):
            # Another request adds a fresh token to the session while this
            # one obtains its own
            sessions = self._load_user()['sessions']
            [session] = sessions.values()
            session['access_tokens'].append(StoredAccessToken(access_token=concurrent_token,
                                                              expiration=due + 3600))
            self._store_sessions(sessions)
            return self._mock_refresh_response()

        with (
            patch.object(UserService, '_now', return_value=due),
            self._mock_token_info(),
            patch.object(OAuth2Client, 'token_for_refresh', side_effect=concurrent_refresh) as mock
        ):
            response = self._refresh(self._mock_access_token)
        self.assertEqual(200, response.status)
        mock.assert_called_once()
        # The token obtained by this request was discarded, in favor of the
        # one added concurrently
        self.assertEqual(concurrent_token, json.loads(response.data)['access_token'])
        self.assertEqual([[self._mock_access_token, concurrent_token]], self._user_session_tokens())
        # The discarded token was registered, but belongs to no session, so it
        # can't be used to continue one
        auth = UnverifiedAccessTokenAuthentication(self._refreshed_access_token)
        with (
            patch.object(UserService, '_now', return_value=due),
            self._mock_token_info() as token_info
        ):
            self._service.verify_access_token(auth)
            token_info.assert_not_called()
        later_due = due + 3600 - UserService.refresh_window
        with (
            patch.object(UserService, '_now', return_value=later_due),
            self._mock_token_info(),
            self._mock_token_for_refresh() as token_for_refresh
        ):
            response = self._refresh(self._refreshed_access_token)
            self.assertEqual(401, response.status)
            self.assertEqual(self._unknown_session_body, json.loads(response.data))
            token_for_refresh.assert_not_called()

    def test_refresh_rejects_pat(self):
        apat = self._authorize_and_mint()
        response = self._refresh(apat.token)
        self.assertEqual(400, response.status)

    def test_refresh_unauthenticated(self):
        response = self._refresh()
        self.assertEqual(401, response.status)
        self.assertEqual('Bearer', response.headers['WWW-Authenticate'])

    def test_default_challenge(self):
        # A 401 raised without a challenge gets the default one
        error = UnauthorizedError('No challenge')
        with patch.object(UserController, '_get_user', side_effect=error):
            response = self._get_user(self._mock_access_token)
        self.assertEqual(401, response.status)
        self.assertEqual('Bearer', response.headers['WWW-Authenticate'])

    def test_unusable_authorization_header(self):
        url = str(self.base_url.set(path='/user/token', args={'type': 'api_token'}))
        # A refresh token is redactable, so it passes the syntax check in the
        # app and is rejected by `BearerTokenAuthentication.for_token` instead
        refresh_token = self._mock_refresh_token()

        def challenge(error: str, message: str) -> str:
            return f'Bearer error="{error}", error_description="{message}"'

        cases = [
            (
                'no scheme',
                self._mock_access_token,
                400,
                'MalformedAuthorizationHeaderError',
                'Malformed Authorization header',
                challenge('invalid_request', 'Malformed Authorization header')
            ),
            (
                'other scheme',
                'Basic dXNlcjpwYXNz',
                401,
                'UnsupportedAuthorizationSchemeError',
                'Unsupported authorization scheme',
                'Bearer'
            ),
            (
                'unredactable token',
                'Bearer not_a_token',
                401,
                'InvalidBearerTokenSyntaxError',
                'Invalid token syntax',
                challenge('invalid_token', 'Invalid token syntax')
            ),
            (
                'token of another kind',
                f'Bearer {refresh_token}',
                401,
                'InvalidBearerTokenSyntaxError',
                'Invalid token syntax',
                challenge('invalid_token', 'Invalid token syntax')
            )
        ]
        for description, header, status, code, message, expected_challenge in cases:
            with self.subTest(description):
                headers = {'Authorization': header}
                response = self._http_client.request('GET', url, headers=headers)
                self.assertEqual(status, response.status)
                body = response.data.decode()
                self.assertEqual({'Code': code, 'Message': message}, json.loads(body))
                self.assertNotIn(header, body)
                self.assertEqual(expected_challenge, response.headers['WWW-Authenticate'])

    def test_unexpected_token_info_response(self):
        # A response from the authorization server that we aren't prepared to
        # interpret is not necessarily the client's fault, and we don't know
        # what to make of it. The resulting 5xx trips an alarm, which is how
        # we'd learn that it needs handling.
        token = self._mock_access_token
        error = AssertionError(R('Unexpected response status', 503))
        with patch.object(OAuth2Client, 'token_info', side_effect=error):
            for response in self._token_responses(token):
                self.assertEqual(500, response.status)

    def test_unusable_access_token(self):
        token = self._mock_access_token
        # The user of a foreign token is never loaded, and the user of the
        # token in the third case was never authorized, so neither case
        # reaches the point of needing a user
        message = 'The authorization server rejected the access token'
        rejected = InvalidAccessTokenError(message)
        contexts: list[tuple[str, ContextManager, str, str]] = [
            (
                'rejected by the authorization server',
                patch.object(OAuth2Client, 'token_info', side_effect=rejected),
                'InvalidBearerAccessTokenError',
                'error="invalid_token", '
                f'error_description="InvalidAccessTokenError: {message}"'
            ),
            (
                'issued to another client',
                self._mock_token_info(aud='456-other_client_id.apps.googleusercontent.com'),
                'RejectedBearerAccessTokenError',
                'error="invalid_token", '
                'error_description="RejectedAccessTokenError: OAuth 2.0 client does not match"'
            ),
            (
                'issued to an unknown user',
                self._mock_token_info(),
                'RejectedBearerAccessTokenError',
                'error="invalid_token", '
                'error_description="RejectedAccessTokenError: '
                'OAuth 2.0 access token was not obtained by this application"'
            )
        ]
        for description, context, code, challenge in contexts:
            with self.subTest(description):
                with context:
                    for response in self._token_responses(token):
                        self.assertEqual(401, response.status)
                        expected_body = {
                            'Code': code,
                            'Message': self._access_token_messages[code]
                        }
                        self.assertEqual(expected_body, json.loads(response.data))
                        self.assertEqual(f'Bearer {challenge}',
                                         response.headers['WWW-Authenticate'])

    def _token_responses(self, token: str):
        """
        The responses from every endpoint that requires an access token
        """
        return [
            self._get_token(token),
            self._revoke(token),
            self._get_user(token),
            self._patch_user({}, token),
            self._refresh(token)
        ]

    def test_get_user(self):
        with self._mock_token_for_code():
            self._authorize()
            with self._mock_token_info():
                response = self._get_user(self._mock_access_token)
                self.assertEqual(200, response.status)
                expected = {
                    'email': self._mock_email,
                    'authorized_until': self._authorized_until(),
                    'accepted_contracts': {}
                }
                self.assertEqual(expected, json.loads(response.data))

    def test_user_rejects_pat(self):
        apat = self._authorize_and_mint()
        for response in self._get_user(apat.token), self._patch_user({}, apat.token):
            self.assertEqual(400, response.status)

    def test_user_unauthenticated(self):
        for response in self._get_user(), self._patch_user({}):
            self.assertEqual(401, response.status)

    def test_unsupported_endpoint_rejects_pat(self):
        apat = self._authorize_and_mint()
        url = str(self.base_url.set(path='/index/summary'))
        headers = {'Authorization': f'Bearer {apat.token}'}
        response = self._http_client.request('GET', url, headers=headers)
        self.assertEqual(400, response.status)
        self.assertEqual({
            'Code': 'PersonalAccessTokensNotSupportedError',
            'Message': 'Personal access tokens not supported by this endpoint'
        }, json.loads(response.data))
        self.assertEqual(
            'Bearer error="invalid_request", '
            'error_description="Personal access tokens not supported by this endpoint"',
            response.headers['WWW-Authenticate']
        )

    def test_registered_access_unsupported(self):
        response = self._registered_access_summary()
        self.assertEqual(400, response.status)
        self.assertEqual({
            'Code': 'BadRequestError',
            'Message': f'Catalog {self.catalog!r} does not offer registered access'
        }, json.loads(response.data))


class TestContracts(AnvilTestCase, ContractTestCase, UserControllerTestCase):

    def test_plugin_contract(self):
        plugin: MetadataPlugin = MetadataPlugin.load(self.catalog).create()
        self.assertEqual(self._contract, plugin.registered_access_contract)

    def _accepted_contracts(self, response) -> dict[str, Any]:
        self.assertEqual(200, response.status)
        body = json.loads(response.data)
        self.assertEqual(self._mock_email, body['email'])
        self.assertEqual(self._authorized_until(), body['authorized_until'])
        return body['accepted_contracts']

    def _accept(self, version: int | None = 1) -> dict[str, Any]:
        acceptance: JSON | None
        if version is None:
            acceptance = None
        else:
            acceptance = {'version': version, 'sha256': self._contract_sha256(version)}
        body = {'accepted_contracts': {self._contract: acceptance}}
        response = self._patch_user(body, self._mock_access_token)
        return self._accepted_contracts(response)

    def test_accept_contract(self):
        with self._mock_token_for_code():
            self._authorize()
        with self._mock_token_info():
            accepted_contracts = self._accept()
            self.assertEqual([self._contract], list(accepted_contracts))
            acceptance = accepted_contracts[self._contract]
            self.assertEqual(1, acceptance['version'])
            self.assertEqual(self._contract_sha256(1), acceptance['sha256'])
            self.assertRegex(acceptance['time'], f'^{dcp2_datetime_pattern}$')
            response = self._get_user(self._mock_access_token)
            self.assertEqual(accepted_contracts, self._accepted_contracts(response))
            # Accepting a contract again updates the time of acceptance
            accepted_contracts = self._accept()
            self.assertLess(acceptance['time'], accepted_contracts[self._contract]['time'])

    def test_retract_contract(self):
        with self._mock_token_for_code():
            self._authorize()
        with self._mock_token_info():
            # Retracting a contract that was never accepted changes nothing
            self.assertEqual({}, self._accept(None))
            self._accept()
            self.assertEqual({}, self._accept(None))
            response = self._get_user(self._mock_access_token)
            self.assertEqual({}, self._accepted_contracts(response))

    def test_retract_all_contracts(self):
        with self._mock_token_for_code():
            self._authorize()
        with self._mock_token_info():
            body = {'accepted_contracts': None}
            response = self._patch_user(body, self._mock_access_token)
            self.assertEqual({}, self._accepted_contracts(response))
            self._accept()
            response = self._patch_user(body, self._mock_access_token)
            self.assertEqual({}, self._accepted_contracts(response))

    def test_empty_update(self):
        with self._mock_token_for_code():
            self._authorize()
        with self._mock_token_info():
            accepted_contracts = self._accept()
            bodies: list[JSON] = [{}, {'accepted_contracts': {}}]
            for body in bodies:
                with self.subTest(body=body):
                    response = self._patch_user(body, self._mock_access_token)
                    self.assertEqual(accepted_contracts, self._accepted_contracts(response))

    def test_acceptance_survives_reauthorization(self):
        now = self._service._now()
        with self._mock_token_for_code():
            with patch.object(UserService, '_now', return_value=now):
                self._authorize()
            with self._mock_token_info():
                accepted_contracts = self._accept()
            expiration = self._load_user()['expiration']
            # Reauthorizing a day later extends the acceptance by a day
            with patch.object(UserService, '_now', return_value=now + 24 * 60 * 60):
                self._authorize()
            self.assertEqual(expiration + 24 * 60 * 60, self._load_user()['expiration'])
            with self._mock_token_info():
                response = self._get_user(self._mock_access_token)
                self.assertEqual(accepted_contracts, self._accepted_contracts(response))

    def test_invalid_update(self):
        with self._mock_token_for_code():
            self._authorize()
        sha256 = self._contract_sha256(1)
        acceptance: JSON = {'version': 1, 'sha256': sha256}
        time = '2026-11-04T15:55:12.000034Z'
        cases: list[tuple[str, AnyJSON]] = [
            ('immutable attribute', {'email': 'foo@example.com'}),
            ('unknown attribute', {'foo': 'bar'}),
            ('time of acceptance', {'accepted_contracts': {self._contract: {**acceptance, 'time': time}}}),
            ('missing version', {'accepted_contracts': {self._contract: {'sha256': sha256}}}),
            ('string version', {'accepted_contracts': {self._contract: {**acceptance, 'version': '1'}}}),
            ('boolean version', {'accepted_contracts': {self._contract: {**acceptance, 'version': True}}}),
            ('unknown version', {'accepted_contracts': {self._contract: {**acceptance, 'version': 2}}}),
            ('zero version', {'accepted_contracts': {self._contract: {**acceptance, 'version': 0}}}),
            ('missing SHA-256', {'accepted_contracts': {self._contract: {'version': 1}}}),
            ('null SHA-256', {'accepted_contracts': {self._contract: {**acceptance, 'sha256': None}}}),
            ('wrong SHA-256', {'accepted_contracts': {self._contract: {**acceptance, 'sha256': '0' * 64}}}),
            ('uppercase SHA-256', {'accepted_contracts': {self._contract: {**acceptance, 'sha256': sha256.upper()}}}),
            ('unknown contract', {'accepted_contracts': {'no_such_contract': acceptance}}),
            ('retracting unknown contract', {'accepted_contracts': {'no_such_contract': None}}),
            ('list of contracts', {'accepted_contracts': [self._contract]}),
            ('not an object', [])
        ]
        for description, body in cases:
            with self.subTest(description):
                with self._mock_token_info():
                    response = self._patch_user(body, self._mock_access_token)
                    self.assertEqual(400, response.status)
                    self.assertEqual({}, self._load_user()['accepted_contracts'])

    def test_update_expired_user(self):
        with self._mock_token_for_code():
            self._authorize()
        # Otherwise, retracting the acceptance of all contracts wouldn't write
        # the user
        with self._mock_token_info():
            self._accept()
        load_user = self._service._load_user

        def load_and_expire_user(identity: str) -> User | None:
            user = load_user(identity)
            aws.dynamodb.delete_item(TableName=UserService._user_table_name,
                                     Key={UserService.user_key_attribute: {'S': identity}})
            return user

        with (
            self._mock_token_info(),
            patch.object(self._service, '_load_user', side_effect=load_and_expire_user)
        ):
            response = self._patch_user({'accepted_contracts': None},
                                        self._mock_access_token)
            self.assertEqual(401, response.status)
        # The update must not have resurrected the item
        self.assertIsNone(self._service._load_user(self._mock_identity))

    def test_concurrent_update(self):
        with self._mock_token_for_code():
            self._authorize()
        load_user = self._service._load_user
        calls = 0

        def mint(user: User) -> None:
            user['max_jti'] += 1

        def load_user_and_mint(identity: str) -> User | None:
            nonlocal calls
            calls += 1
            user = load_user(identity)
            if calls == 1:
                # Another request writes the user after this one loaded it
                self._service._update_user(identity, mint)
            return user

        with (
            self._mock_token_info(),
            patch.object(self._service, '_load_user', side_effect=load_user_and_mint)
        ):
            acceptance: JSON = {'version': 1, 'sha256': self._contract_sha256(1)}
            body = {'accepted_contracts': {self._contract: acceptance}}
            response = self._patch_user(body, self._mock_access_token)
        self.assertEqual(200, response.status)
        # The first attempt was discarded, and the second one preserved the
        # concurrent write
        self.assertEqual(3, calls)
        user = self._load_user()
        self.assertEqual(1, user['max_jti'])
        self.assertEqual([self._contract], list(user['accepted_contracts']))
        self.assertEqual(3, user['version'])

    def test_unversioned_user(self):
        with self._mock_token_for_code():
            self._authorize()
        # Items written before the introduction of versions have none
        aws.dynamodb.update_item(TableName=UserService._user_table_name,
                                 Key={UserService.user_key_attribute: {'S': self._mock_identity}},
                                 UpdateExpression='REMOVE version')
        with self._mock_token_info():
            self._accept()
        user = self._load_user()
        self.assertEqual([self._contract], list(user['accepted_contracts']))
        self.assertEqual(1, user['version'])

    def test_registered_access(self):
        with (
            self._mock_contract_files(self._contract_files),
            patch.object(IndexService, 'summary', return_value={}) as summary
        ):
            with self.subTest('invalid flag'):
                response = self._registered_access_summary(registered_access='2')
                self.assertEqual(400, response.status)
            with self.subTest('unauthenticated'):
                response = self._registered_access_summary()
                self.assertEqual(401, response.status)
            with self.subTest('unregistered token'), self._mock_token_info():
                response = self._registered_access_summary(self._mock_access_token)
                self.assertEqual(401, response.status)
            with self._mock_token_for_code():
                self._authorize()
            with self._mock_token_info():
                with self.subTest('no acceptance'):
                    response = self._registered_access_summary(self._mock_access_token)
                    self.assertEqual(403, response.status)
                # Version 2 is the current one
                for version, status in [(1, 403), (2, 200), (4, 403)]:
                    with self.subTest(version=version):
                        self._accept(version)
                        response = self._registered_access_summary(self._mock_access_token)
                        self.assertEqual(status, response.status)
                self._accept(2)
                other_identity = '#210987654321098765432'
                cases = [
                    (
                        [],
                        400,
                        {
                            'Code': 'BadRequestError',
                            'Message': 'This instance does not offer registered access'
                        }
                    ),
                    (
                        [other_identity],
                        403,
                        {
                            'Code': 'ExcludedIdentityError',
                            'Message': 'The user is not eligible for registered access.'
                        }
                    ),
                    (
                        [other_identity, self._mock_identity],
                        200,
                        None
                    )
                ]
                for identities, status, error in cases:
                    with (
                        self.subTest(identities=identities),
                        patch.object(Config, 'registered_access_limited_to',
                                     new_callable=PropertyMock,
                                     return_value=frozenset(identities))
                    ):
                        response = self._registered_access_summary(self._mock_access_token)
                        self.assertEqual(status, response.status)
                        if error is not None:
                            self.assertEqual(error, json.loads(response.data))
                with self.subTest('retracted acceptance'):
                    self._accept(None)
                    response = self._registered_access_summary(self._mock_access_token)
                    self.assertEqual(403, response.status)
                with self.subTest('without registered access'):
                    for registered_access in ['0', None]:
                        args = {} if registered_access is None else {'registered_access': registered_access}
                        response = self._request('GET', '/index/summary', args=args)
                        self.assertEqual(200, response.status)
        self.assertEqual([True, True, False, False],
                         [call.kwargs['registered_access'] for call in summary.call_args_list])

    def test_registered_access_contract_link(self):
        response = self._request('GET', '/openapi.json')
        self.assertEqual(200, response.status)
        operation = json.loads(response.data)['paths']['/index/summary']['get']
        parameter = one(p for p in operation['parameters'] if p['name'] == 'registered_access')
        link = f'/contracts/{self._contract}/current'
        with self.subTest('parameter'):
            description = parameter['description']
            self.assertIn('[corresponding contract][1]', description)
            self.assertIn(f'[1]: {link}', description.splitlines())
        with self.subTest('response'):
            description = operation['responses']['403']['description']
            self.assertIn(f'[corresponding contract]({link})', description)

    def test_accept_contract_from_files(self):
        with self._mock_token_for_code():
            self._authorize()
        with self._mock_contract_files(self._contract_files), self._mock_token_info():
            # A version newer than the current one can be accepted
            accepted_contracts = self._accept(4)
            self.assertEqual(4, accepted_contracts[self._contract]['version'])
            sha256 = self._contract_sha256(4)
            # The SHA-256 digest of one version doesn't match another version
            for version in [2, 3, 5, 6]:
                with self.subTest(version=version):
                    acceptance: JSON = {'version': version, 'sha256': sha256}
                    body = {'accepted_contracts': {self._contract: acceptance}}
                    response = self._patch_user(body, self._mock_access_token)
                    self.assertEqual(400, response.status)
