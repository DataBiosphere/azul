from collections.abc import (
    Iterator,
    Mapping,
)
from contextlib import (
    contextmanager,
)
import json
from typing import (
    Any,
    NotRequired,
)
import urllib.parse

from chalice.app import (
    BadRequestError,
    ForbiddenError,
    Response,
    UnauthorizedError,
)
import chevron

from azul import (
    config,
)
from azul.auth import (
    UnverifiedAccessTokenAuthentication,
    UnverifiedPersonalAccessTokenAuthentication,
)
from azul.chalice import (
    Controller,
    InvalidBearerTokenError,
)
from azul.csp import (
    CSP,
)
from azul.lib import (
    R,
    cached_property,
)
from azul.lib.strings import (
    back_quote,
    format_and_dedent as fd,
    is_redactable,
    join_grammatically,
)
from azul.lib.types import (
    JSON,
    JSONTypedDict,
    is_of_type,
    json_untyped_dict,
)
from azul.oauth2 import (
    Authorization,
    InvalidAccessTokenError,
    InvalidRefreshTokenError,
    TokenResponse,
)
from azul.openapi import (
    application_json,
)
from azul.openapi.responses import (
    json_content,
)
from azul.openapi.schema import (
    describe,
    nullable,
    object,
    optional,
)
from azul.service.contract_controller import (
    ContractController,
)
from azul.service.contract_service import (
    ContractService,
    NoSuchContractError,
)
from azul.service.user_service import (
    ContractAcceptance,
    ReauthorizationLimitError,
    RejectedAccessTokenError,
    ServiceAccountException,
    UnknownSessionError,
    UnknownUserException,
    User,
    UserService,
    format_authorized_until,
)


class UserUpdate(JSONTypedDict):
    accepted_contracts: NotRequired[dict[str, ContractAcceptance | None] | None]


class UserController(Controller):
    accepts_personal_access_token = True
    _json_content_type = 'application/json'
    _form_content_type = 'application/x-www-form-urlencoded'

    @cached_property
    def _service(self) -> UserService:
        return UserService()

    @cached_property
    def _contract_service(self) -> ContractService:
        return ContractService(package_root=self.app.package_root)

    def handlers(self) -> dict[str, Any]:
        @self.app.route(
            '/user/authorize',
            methods=['POST'],
            interactive=False,
            cors=True,
            content_types=[
                self._json_content_type,
                self._form_content_type
            ],
            spec={
                'summary': 'Obtain an OAuth 2.0 access token '
                           'in exchange for an authorization code',
                'description': fd('''
                    Invoke this endpoint as part of the authorization code flow
                    from a single-page app.

                    Note that while this endpoint is part of the authorization
                    code flow, which typically yields a refresh token along with
                    the access token, this endpoint returns only the access
                    token. Doing so is an aspect of the commonly adopted
                    security best practice known as [Backend For Frontend](
                    https://datatracker.ietf.org/doc/html/draft-ietf-oauth-browser-based-apps#section-6.1).

                    **When initiating the authorization code flow, be
                    sure to request the {required_oauth_scopes} scopes.**
                ''', required_oauth_scopes=self._required_oauth_scopes),
                'requestBody': {
                    'description': fd('''
                        Either JSON conforming to the Google Sign-In [CodeResponse](
                        https://developers.google.com/identity/oauth2/web/reference/js-reference#CodeResponse)
                        or a form-encoded [OAuth 2.0 access token request](
                        https://datatracker.ietf.org/doc/html/rfc6749#section-4.1.3).
                        Both forms are part of the authorization code flow.
                        The JSON form must omit the error-related parts. Any errors
                        should have been handled by the client invoking this endpoint.
                    '''),
                    'required': True,
                    'content': {
                        **application_json(object(
                            code=describe(str, fd('''
                                The authorization code of a successful token
                                response.
                            ''')),
                            scope=describe(str, fd('''
                                A space-delimited list of scopes that are
                                approved by the user. Must contain
                                {required_oauth_scopes}.
                            ''', required_oauth_scopes=self._required_oauth_scopes)),
                            state=optional(describe(str, fd('''
                                The string value that your application uses to
                                maintain state between your authorization
                                request and the response.
                            '''))),
                            additionalProperties=True
                        )),
                        self._form_content_type: {
                            'schema': object(
                                code=describe(str, fd('''
                                    The authorization code received from the
                                    authorization server.
                                ''')),
                                redirect_uri=describe(str, fd('''
                                    The redirect URI that was used when
                                    requesting the authorization code.
                                ''')),
                                additionalProperties=True
                            )
                        }
                    }
                },
                'tags': ['User'],
                # Makes the endpoint reject an `Authorization` header
                'security': [],
                'responses': {
                    '200': {
                        'description': fd('''
                            The authorization code flow was completed successfully
                        '''),
                        **json_content(
                            object(
                                access_token=describe(str, fd('''
                                    A fresh access token for the user
                                ''')),
                                expires_in=describe(int, fd('''
                                    Expiration of the access token, in seconds
                                ''')),
                                scope=describe(str, fd('''
                                    The scopes granted by the user
                                ''')),
                                token_type=describe(str, fd('''
                                    Always 'Bearer'
                                ''')),
                                id_token=describe(str, fd('''
                                    The OIDC ID token identifying the user
                                '''))
                            )
                        )
                    },
                    '400': {
                        'description': fd('''
                            The request body is malformed or lacks a required
                            property, the authorization code in it has an
                            unexpected syntax, the `scope` property of a JSON
                            body lacks any of the {required_oauth_scopes} scopes,
                            or the request has an `Authorization` header, which
                            this endpoint does not accept.
                        ''', required_oauth_scopes=self._required_oauth_scopes)
                    }
                }
            }
        )
        def authorize():
            return self._authorize()

        @self.app.route(
            '/user/token',
            interactive=True,
            cors=True,
            spec={
                'summary': 'Obtain a personal access token',
                'description': fd('''
                    Obtain a long-lived, application-specific personal access
                    token (APAT) in exchange for a valid OAuth 2.0 access token.
                    The access token must be passed in the `Authorization`
                    header as a Bearer token. The access token must have been
                    obtained by completing the authorization code flow less
                    than {hours} hours ago, or by exchanging such an access
                    token at the `/user/reauthorize` endpoint. In the Swagger
                    UI, the authorization code flow can be completed by
                    clicking the Authorize button above. Once {hours} hours
                    have passed since the user last completed the
                    authorization code flow, requests authenticated with the
                    APAT fail until the user completes the authorization code
                    flow again.
                ''', hours=self._reauthorization_limit_hours),
                'tags': ['User'],
                'responses': {
                    '200': {
                        'description': fd('''
                            A personal access token was successfully minted
                        '''),
                        **json_content(
                            object(
                                token=describe(str, fd('''
                                    The personal access token
                                '''))
                            )
                        )
                    },
                    '401': self._unauthorized_response(
                        self._missing_token,
                        self._malformed_header,
                        InvalidAccessTokenError,
                        RejectedAccessTokenError,
                        UnknownUserException,
                        UnknownSessionError,
                        ReauthorizationLimitError
                    ),
                    '403': {
                        'description': fd('''
                            A personal access token was provided, which cannot
                            be exchanged for another one, or the access token
                            belongs to a service account
                        ''')
                    }
                }
            }
        )
        def token():
            return self._token()

        @self.app.route(
            '/user/revoke',
            methods=['POST'],
            interactive=True,
            cors=True,
            spec={
                'summary': 'Revoke all tokens and authorizations',
                'description': fd('''
                    Invalidate all OAuth 2.0 access tokens and personal access
                    tokens (APATs) for the authenticated user, as well as any
                    OAuth 2.0 authorizations of this application by that user.
                    The client must provide a valid OAuth 2.0 access token in
                    the `Authorization` header as a Bearer token. The provided
                    token will be revoked as well. Afterwards, the user must
                    authorize this application again before they can use it.
                '''),
                'tags': ['User'],
                'responses': {
                    '204': {
                        'description': fd('''
                            All access tokens, personal access tokens and
                            authorizations were invalidated
                        ''')
                    },
                    '401': self._unauthorized_response(
                        self._missing_token,
                        self._malformed_header,
                        InvalidAccessTokenError,
                        RejectedAccessTokenError,
                        UnknownUserException
                    ),
                    '403': {
                        'description': fd('''
                            A personal access token was provided, which cannot
                            be used to revoke, or the access token belongs to a
                            service account
                        ''')
                    }
                }
            }
        )
        def revoke():
            return self._revoke()

        @self.app.route(
            '/user/reauthorize',
            methods=['POST'],
            cors=True,
            spec={
                'summary': 'Obtain a fresh OAuth 2.0 access token '
                           'in exchange for one that is about to expire',
                'description': fd('''
                    Exchange the OAuth 2.0 access token in the `Authorization`
                    header, passed as a Bearer token, for a fresh one. The user
                    must have previously completed the authorization code flow.
                    If the access token remains valid for more than
                    {minutes} minutes, it is returned unchanged. Otherwise, a
                    fresh one is only issued within {hours} hours of the user
                    completing the authorization code flow that yielded the
                    access token, or the access token it was exchanged for.
                    If an earlier request already exchanged an access token
                    that stems from the same completion of the authorization
                    code flow, and the access token obtained by that request
                    remains valid for more than {minutes} minutes, that
                    token is returned instead of a new one.
                ''',
                                  minutes=self._service.reauthorization_window // 60,
                                  hours=self._reauthorization_limit_hours),
                'tags': ['User'],
                'responses': {
                    '200': {
                        'description': fd('''
                            The access token, or a fresh one if it was about to
                            expire
                        '''),
                        **json_content(
                            object(
                                access_token=describe(str, fd('''
                                    An access token for the user
                                ''')),
                                expires_in=describe(int, fd('''
                                    Expiration of the access token, in seconds
                                ''')),
                                scope=describe(nullable(str), fd('''
                                    The scopes granted by the user, or `null`
                                    if the access token is returned unchanged
                                ''')),
                                token_type=describe(str, fd('''
                                    Always 'Bearer'
                                ''')),
                                id_token=optional(describe(str, fd('''
                                    The OIDC ID token identifying the user,
                                    absent if the access token is returned
                                    unchanged
                                ''')))
                            )
                        )
                    },
                    **self._user_error_responses,
                    '401': self._unauthorized_response(
                        self._missing_token,
                        self._malformed_header,
                        InvalidAccessTokenError,
                        RejectedAccessTokenError,
                        # A fresh access token is returned without consulting
                        # the user, so these cases only apply to one that is
                        # about to expire
                        *map(self._expiring, [
                            UnknownUserException,
                            UnknownSessionError,
                            ReauthorizationLimitError,
                            InvalidRefreshTokenError
                        ])
                    )
                }
            }
        )
        def reauthorize():
            return self._reauthorize()

        @self.app.route(
            '/user',
            methods=['GET'],
            cors=True,
            spec={
                'summary': 'Retrieve information about the user, '
                           'such as which contracts they accepted',
                'description': fd('''
                    Retrieve information about the authenticated user,
                    including the contracts they accepted. The user must
                    provide a valid OAuth 2.0 access token in the
                    `Authorization` header as a Bearer token, and must have
                    previously completed the authorization code flow.
                '''),
                'tags': ['User'],
                'responses': {
                    '200': {
                        'description': 'Information about the user',
                        **json_content(self._user_schema)
                    },
                    **self._user_error_responses
                }
            }
        )
        def get_user():
            return self._get_user()

        @self.app.route(
            '/user',
            methods=['PATCH'],
            cors=True,
            spec={
                'summary': 'Update information about the user, '
                           'such as the contracts they accepted',
                'description': fd('''
                    Accept contracts on behalf of the authenticated user, or
                    retract their acceptance. The user must provide a valid
                    OAuth 2.0 access token in the `Authorization` header as a
                    Bearer token, and must have previously completed the
                    authorization code flow.
                '''),
                'tags': ['User'],
                'requestBody': {
                    'description': fd('''
                        The attributes of the user to update. Currently, only
                        the `accepted_contracts` attribute can be updated.
                    '''),
                    'required': True,
                    **json_content(
                        object(
                            accepted_contracts=optional(describe(
                                nullable(object(
                                    additionalProperties=nullable(object(
                                        version=int,
                                        sha256=ContractController.sha256_hexdigest_schema
                                    ))
                                )),
                                fd('''
                                    Maps the name of each contract to the
                                    version of it the user accepts, or to
                                    `null` to retract the acceptance of that
                                    contract. The version must be accompanied
                                    by the SHA-256 digest of its text, as listed
                                    by the `GET /contracts/{name}` endpoint.
                                    Contracts not mentioned are left alone.
                                    `null` instead of a mapping retracts the
                                    acceptance of every contract. The time of
                                    acceptance is recorded by the server.
                                ''')
                            ))
                        )
                    )
                },
                'responses': {
                    '200': {
                        'description': fd('''
                            The user was updated. The response body is the same
                            as that of a subsequent `GET` request.
                        '''),
                        **json_content(self._user_schema)
                    },
                    '400': {
                        'description': fd('''
                            The request body is invalid, it names a contract
                            or version of a contract that does not exist, or
                            the SHA-256 digest does not match the version
                        ''')
                    },
                    **self._user_error_responses
                }
            }
        )
        def update_user():
            return self._update_user()

        @self.app.route(
            '/swagger/oauth2-redirect.html',
            interactive=False,
            cors=True,
            spec={
                'summary': 'Used for logging into the the Swagger UI',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': 'The response body is an HTML page'
                    }
                }
            }
        )
        def oauth2_redirect():
            return self._oauth2_redirect()

        return locals()

    @cached_property
    def _required_oauth_scopes(self) -> str:
        scopes = sorted(self._service.required_oauth_scopes)
        scopes = list(map(back_quote, scopes))
        return join_grammatically(scopes)

    def _oauth2_redirect(self) -> Response:
        params = self._query_params(self.current_request)
        try:
            code = params['code']
        except KeyError:
            raise BadRequestError('Missing authorization code')
        nonce = CSP.new_nonce()
        template = self.app.load_static_resource(
            'swagger', 'oauth2-redirect.html.template.mustache'
        )
        body = chevron.render(template, {
            'NONCE': nonce,
            'CODE': json.dumps(code),
            'STATE': json.dumps(params.get('state', '')),
        })
        csp = CSP.for_azul(nonce=nonce)
        return Response(status_code=200,
                        body=body,
                        headers={
                            'Content-Type': 'text/html',
                            'Content-Security-Policy': str(csp),
                        })

    def _authorize(self) -> JSON:
        try:
            content_type, charset = self._request_content_type()
            if content_type == self._form_content_type:
                body = self.current_request.raw_body
                if isinstance(body, bytes):
                    try:
                        body = body.decode(charset)
                    except LookupError:
                        raise BadRequestError(f'Unknown charset {charset!r}')
                    except UnicodeDecodeError:
                        raise BadRequestError(f'Request body is not encoded in {charset!r}')
                params = urllib.parse.parse_qs(body)
                for name in ('code', 'redirect_uri'):
                    if name not in params:
                        raise BadRequestError(f'Missing form parameter `{name}`')
                authorization = Authorization(
                    code=params['code'][0],
                    scope=' '.join(sorted(self._service.required_oauth_scopes))
                )
                redirect_uri = params['redirect_uri'][0]
            elif content_type == self._json_content_type:
                request = self.current_request.json_body
                assert isinstance(request, Mapping), R('Invalid request')
                # FIXME: Use PEP 728 extra TypedDict items instead of removing them
                #        https://github.com/DataBiosphere/azul/issues/7625
                request = {
                    k: v
                    for k, v in request.items()
                    if k in Authorization.__annotations__.keys()
                }
                assert is_of_type(request, Authorization), R('Invalid request')
                authorization = request
                redirect_uri = None
            else:
                raise BadRequestError('Unsupported content type')
            if not is_redactable(authorization['code']):
                raise BadRequestError('Unexpected authorization code syntax')
            else:
                response = self._service.authorize(authorization,
                                                   redirect_uri=redirect_uri)
                return self._token_response(response)
        except AssertionError as e:
            if R.caused(e):
                raise BadRequestError(e.args)
            else:
                raise

    def _token_response(self, response: TokenResponse) -> JSON:
        """
        The properties of the given response from the authorization server that
        are declared by :class:`TokenResponse`. The authorization server may
        respond with more, a refresh token for example, which must be withheld
        from the client.
        """
        keys = TokenResponse.__required_keys__ | TokenResponse.__optional_keys__
        return {k: v for k, v in json_untyped_dict(response).items() if k in keys}

    def _token(self) -> JSON:
        auth = self._access_token('Cannot exchange a personal access token for another')
        with self._rejecting_unusable_token(), self._rejecting_unusable_session():
            apat_auth = self._service.mint_personal_access_token(auth)
        return {'token': apat_auth.token}

    def _revoke(self) -> Response:
        auth = self._access_token('Cannot revoke using a personal access token')
        with self._rejecting_unusable_token():
            self._service.revoke_personal_access_tokens(auth)
        return Response(status_code=204, body='')

    def _reauthorize(self) -> JSON:
        auth = self._access_token('Cannot reauthorize with a personal access token')
        with self._rejecting_unusable_token(), self._rejecting_unusable_session():
            response = self._service.reauthorize(auth)
        return self._token_response(response)

    @property
    def _reauthorization_limit_hours(self) -> str:
        return f'{config.reauthorization_limit / 3600:g}'

    @property
    def _user_schema(self) -> JSON:
        return object(
            email=describe(str, 'The email address of the user'),
            authorized_until=describe(str, fd('''
                When, in UTC, the user's authorization of this application
                lapses. The user's acceptance of every contract in
                `accepted_contracts` lapses at the same time. Authorizing this
                application again extends both.
            ''')),
            accepted_contracts=describe(
                object(
                    additionalProperties=object(
                        version=describe(int, fd('''
                            The version of the contract the user accepted
                        ''')),
                        sha256=describe(ContractController.sha256_hexdigest_schema, fd('''
                            The SHA-256 digest of the text of that version
                        ''')),
                        time=describe(str, fd('''
                            When the user accepted the contract, in UTC
                        '''))
                    )
                ),
                fd('''
                    The contracts the user accepted, by name. Contracts the
                    user did not accept are absent.
                ''')
            )
        )

    # The cases in which an endpoint of this controller responds with a 401.
    # Each endpoint lists the ones that apply to it.

    _missing_token = 'No OAuth 2.0 access token was provided in the `Authorization` header.'

    _malformed_header = 'The `Authorization` header is malformed.'

    @property
    def _unauthorized_cases(self) -> Mapping[type[Exception], str]:
        """
        The cases in which an endpoint of this controller responds with a 401
        because one of its methods raised an exception, by the class of that
        exception.
        """
        cases = {
            InvalidAccessTokenError: '''
                The authorization server rejected the access token, for example
                because it expired or was revoked.
            ''',
            RejectedAccessTokenError: '''
                This application rejected the access token, for example because
                it wasn't obtained from this application.
            ''',
            UnknownUserException: '''
                This application has no record of the user's authorization of
                this application, for example because it expired.
            ''',
            UnknownSessionError: '''
                The access token can't be traced back to an authorization of
                this application by the user.
            ''',
            ReauthorizationLimitError: '''
                The access token was obtained, directly or through
                `/user/reauthorize`, from an authorization of this application
                that the user granted more than {hours} hours ago.
            ''',
            InvalidRefreshTokenError: '''
                The user's authorization of this application was revoked or has
                expired.
            '''
        }
        hours = self._reauthorization_limit_hours
        return {
            cls: ' '.join(case.format(hours=hours).split())
            for cls, case in cases.items()
        }

    def _unauthorized_case(self, case: str | type[Exception]) -> str:
        return case if isinstance(case, str) else self._unauthorized_cases[case]

    def _expiring(self, case: str | type[Exception]) -> str:
        case = self._unauthorized_case(case)
        return 'The access token is about to expire, and ' + case[0].lower() + case[1:]

    def _unauthorized_response(self, *cases: str | type[Exception]) -> JSON:
        items = ('- ' + self._unauthorized_case(case) for case in cases)
        return {
            'description': '\n\n'.join(['One of the following applies:', *items]),
            'headers': InvalidBearerTokenError.headers_spec
        }

    @property
    def _user_error_responses(self) -> JSON:
        return {
            '401': self._unauthorized_response(
                self._missing_token,
                self._malformed_header,
                InvalidAccessTokenError,
                RejectedAccessTokenError,
                UnknownUserException
            ),
            '403': {
                'description': fd('''
                    A personal access token was provided, which cannot be used
                    for this endpoint, or the access token belongs to a service
                    account
                ''')
            }
        }

    def _get_user(self) -> JSON:
        auth = self._access_token('Cannot retrieve a user with a personal access token')
        with self._rejecting_unusable_token():
            user = self._service.get_user(auth)
        return self._user_json(user)

    def _update_user(self) -> JSON:
        auth = self._access_token('Cannot update a user with a personal access token')
        request = self.current_request.json_body
        if not is_of_type(request, UserUpdate):
            raise BadRequestError('Invalid request body')
        else:
            accepted_contracts = request.get('accepted_contracts', {})
            if accepted_contracts is not None:
                for name, acceptance in accepted_contracts.items():
                    self._validate_acceptance(name, acceptance)
            with self._rejecting_unusable_token():
                user = self._service.update_accepted_contracts(auth, accepted_contracts)
            return self._user_json(user)

    def _validate_acceptance(self,
                             name: str,
                             acceptance: ContractAcceptance | None
                             ) -> None:
        try:
            contract = self._contract_service.contract(name)
        except NoSuchContractError:
            raise BadRequestError('No such contract', name)
        else:
            if acceptance is not None:
                version, sha256 = acceptance['version'], acceptance['sha256']
                if version not in contract.versions:
                    raise BadRequestError('No such version of the contract', name, version)
                elif sha256 != contract.versions[version]:
                    raise BadRequestError('The SHA-256 digest does not match the version of the contract',
                                          name, version, sha256)

    def _user_json(self, user: User) -> JSON:
        return {
            'email': user['email'],
            'authorized_until': format_authorized_until(user),
            'accepted_contracts': {
                name: json_untyped_dict(contract)
                for name, contract in user['accepted_contracts'].items()
            }
        }

    def _access_token(self, message: str) -> UnverifiedAccessTokenAuthentication:
        """
        Return the access token the current request is authenticated with.

        :param message: The message of the error to raise if the request is
                          authenticated with a personal access token
        """
        auth = self._authentication()
        if isinstance(auth, UnverifiedPersonalAccessTokenAuthentication):
            raise ForbiddenError(message)
        elif isinstance(auth, UnverifiedAccessTokenAuthentication):
            return auth
        else:
            raise UnauthorizedError('Valid access token required')

    @contextmanager
    def _rejecting_unusable_token(self) -> Iterator[None]:
        """
        An access token can be unusable for various reasons. Translate each of
        those into a suitable response. An unexpected response from the
        authorization server is not one of those reasons; it raises, and the
        resulting 5xx trips an alarm, as it should.
        """
        try:
            yield
        except (InvalidAccessTokenError, RejectedAccessTokenError) as e:
            raise InvalidBearerTokenError('Valid access token required', cause=e)
        except ServiceAccountException:
            raise ForbiddenError('This endpoint does not accept the access '
                                 'token of a service account')
        except UnknownUserException:
            raise UnauthorizedError('Valid access token required')

    @contextmanager
    def _rejecting_unusable_session(self) -> Iterator[None]:
        """
        The session associated with an access token can become unusable for
        various reasons. Translate each of those into a suitable response.
        """
        try:
            yield
        except ReauthorizationLimitError:
            raise UnauthorizedError('The user authorized this application too long ago. '
                                    'They must authorize it again.')
        except UnknownSessionError:
            raise UnauthorizedError('The access token cannot be exchanged. '
                                    'The user must authorize this application again.')
        except InvalidRefreshTokenError:
            raise UnauthorizedError(
                "The user's authorization of this application was revoked or has expired. "
                'They must authorize it again.'
            )
