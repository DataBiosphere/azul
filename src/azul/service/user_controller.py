from collections.abc import (
    Iterator,
    Mapping,
)
from contextlib import (
    contextmanager,
)
from enum import (
    StrEnum,
    auto,
)
import json
from typing import (
    Any,
    NotRequired,
)
import urllib.parse

from chalice.app import (
    BadRequestError,
    Response,
)
import chevron

from azul.auth import (
    UnverifiedAccessTokenAuthentication,
    UnverifiedPersonalAccessTokenAuthentication,
)
from azul.chalice import (
    DeauthorizedBearerAccessTokenError,
    InvalidBearerAccessTokenError,
    InvalidBearerTokenSyntaxError,
    LapsedBearerAccessTokenError,
    MalformedAuthorizationHeaderError,
    MissingAuthorizationHeaderError,
    OrphanedBearerAccessTokenError,
    PersonalAccessTokensNotSupportedError,
    RejectedBearerAccessTokenError,
    ServiceAccountAccessTokensNotSupportedError,
    UnassociatedBearerAccessTokenError,
    UnsupportedAuthorizationSchemeError,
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
    InvalidAuthorizationCodeError,
    InvalidRefreshTokenError,
    TokenResponse,
)
from azul.openapi import (
    application_json,
    params,
)
from azul.openapi.responses import (
    json_content,
)
from azul.openapi.schema import (
    describe,
    enum,
    nullable,
    object,
    optional,
    union,
)
from azul.service.contract_controller import (
    ContractController,
)
from azul.service.contract_service import (
    ContractService,
    NoSuchContractError,
)
from azul.service.controller import (
    BadRequestResponseController,
    ForbiddenResponseController,
    Mandatory,
    UnauthorizedResponseController,
    validate_params,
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


class TokenType(StrEnum):
    """
    The values of the `type` parameter of the `/user/token` endpoint
    """
    #: A personal access token (APAT)
    api_token = auto()

    #: A fresh OAuth 2.0 access token
    access_token = auto()


class UserController(BadRequestResponseController,
                     UnauthorizedResponseController,
                     ForbiddenResponseController):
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
                'description': fd(
                    '''
                    Invoke this endpoint as part of the authorization code flow from a single-page
                    app.

                    Note that while this endpoint is part of the authorization code flow, which
                    typically yields a refresh token along with the access token, this endpoint
                    returns only the access token. Doing so is an aspect of the commonly adopted
                    security best practice known as [Backend For Frontend](
                    https://datatracker.ietf.org/doc/html/draft-ietf-oauth-browser-based-apps#section-6.1).

                    **When initiating the authorization code flow, be sure to request the
                    {required_oauth_scopes} scopes, and to specify `access_type=offline` and
                    `prompt=consent`.**
                    ''',
                    required_oauth_scopes=self._required_oauth_scopes
                ),
                'requestBody': {
                    'description': fd('''
                        Either JSON conforming to the Google Sign-In [CodeResponse](
                        https://developers.google.com/identity/oauth2/web/reference/js-reference#CodeResponse)
                        or a form-encoded [OAuth 2.0 access token request](
                        https://datatracker.ietf.org/doc/html/rfc6749#section-4.1.3). Both forms are
                        part of the authorization code flow. The JSON form must omit the error-related
                        parts. Any errors should have been handled by the client invoking this endpoint.
                    '''),
                    'required': True,
                    'content': {
                        **application_json(object(
                            code=describe(str, 'The authorization code of a successful token response.'),
                            scope=describe(str, fd(
                                '''
                                A space-delimited list of scopes that are approved by the user. Must contain
                                {required_oauth_scopes}.
                                ''',
                                required_oauth_scopes=self._required_oauth_scopes
                            )),
                            state=optional(describe(str, fd('''
                                The string value that the client uses to maintain state between its
                                authorization request and the response.
                            '''))),
                            additionalProperties=True
                        )),
                        self._form_content_type: {
                            'schema': object(
                                code=describe(
                                    str,
                                    'The authorization code received from the authorization server.'
                                ),
                                redirect_uri=describe(
                                    str,
                                    'The redirect URI that was used when requesting the authorization code.'
                                ),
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
                        'description': 'The authorization code flow was completed successfully',
                        **json_content(
                            object(
                                access_token=describe(str, 'A fresh access token for the user'),
                                expires_in=describe(int, 'Expiration of the access token, in seconds'),
                                scope=describe(str, 'The scopes granted by the user'),
                                token_type=describe(str, "Always 'Bearer'"),
                                id_token=describe(str, 'The OIDC ID token identifying the user')
                            )
                        )
                    },
                    '400': {
                        'description': fd(
                            '''
                            The request body is malformed or lacks a required property, the authorization
                            code in it has an unexpected syntax, the authorization server rejected the code,
                            for example because it expired or was already used, the `scope` property of a
                            JSON body lacks any of the {required_oauth_scopes} scopes, the authorization
                            server returned no refresh token because the client didn't specify
                            `access_type=offline` and `prompt=consent`, or the request has an
                            `Authorization` header, which this endpoint does not accept.
                            ''',
                            required_oauth_scopes=self._required_oauth_scopes
                        )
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
                'summary': 'Obtain a personal access token '
                           'or a fresh OAuth 2.0 access token',
                'description': fd(
                    '''
                    Obtain a token of the type given by the `type` parameter. The request must carry
                    a valid OAuth 2.0 access token in the `Authorization` header, as a Bearer token.
                    The user must have previously completed the authorization code flow. In the
                    Swagger UI, this can be done by clicking the Authorize button above.

                    If `type` is `{api_token}`, mint a long-lived, application-specific personal
                    access token (APAT). The access token must have been obtained by completing the
                    authorization code flow less than {hours} hours ago, or by refreshing such an
                    access token at this endpoint. Once {hours} hours have passed since the user
                    last completed the authorization code flow, requests authenticated with the APAT
                    fail until the user completes the authorization code flow again.

                    If `type` is `{access_token}`, refresh the access token. If the access token
                    remains valid for more than {minutes} minutes, it is returned unchanged.
                    Otherwise, a fresh one is only issued within {hours} hours of the user
                    completing the authorization code flow that yielded the access token, or the
                    access token it was refreshed from. If an earlier request already refreshed an
                    access token that stems from the same completion of the authorization code flow,
                    and the access token obtained by that request remains valid for more than
                    {minutes} minutes, that token is returned instead of a new one.
                    ''',
                    api_token=TokenType.api_token,
                    access_token=TokenType.access_token,
                    minutes=self._service.refresh_window // 60,
                    hours=self._reauthorization_limit_hours
                ),
                'parameters': [
                    params.query(
                        'type',
                        enum(*TokenType, form=str),
                        description=fd(
                            '''
                            The type of token to obtain: `{api_token}` for a personal access token (APAT),
                            or `{access_token}` for a fresh OAuth 2.0 access token.
                            ''',
                            api_token=TokenType.api_token,
                            access_token=TokenType.access_token
                        )
                    )
                ],
                'tags': ['User'],
                'responses': {
                    '200': {
                        'description': fd(
                            '''
                            If `type` is `{api_token}`, the freshly minted personal access token. If `type`
                            is `{access_token}`, the access token, or a fresh one if it was about to expire.
                            ''',
                            api_token=TokenType.api_token,
                            access_token=TokenType.access_token
                        ),
                        **json_content(
                            union(
                                object(token=describe(str, 'The personal access token')),
                                object(
                                    access_token=describe(str, 'An access token for the user'),
                                    expires_in=describe(int, 'Expiration of the access token, in seconds'),
                                    scope=describe(nullable(str), fd('''
                                        The scopes granted by the user, or `null` if the access token is returned
                                        unchanged
                                    ''')),
                                    token_type=describe(str, "Always 'Bearer'"),
                                    id_token=optional(describe(str, fd('''
                                        The OIDC ID token identifying the user, absent if the access token is returned
                                        unchanged
                                    ''')))
                                )
                            )
                        )
                    },
                    '400': self._user_bad_request_response(),
                    '401': self._unauthorized_response(
                        MissingAuthorizationHeaderError,
                        UnsupportedAuthorizationSchemeError,
                        InvalidBearerTokenSyntaxError,
                        InvalidBearerAccessTokenError,
                        RejectedBearerAccessTokenError,
                        # A fresh access token is returned without consulting
                        # the user, so these cases only apply to a refresh of
                        # one that is about to expire
                        **{
                            fd(
                                'The `type` parameter is `{type}` or the access token is about to expire',
                                type=TokenType.api_token
                            ): (
                                    OrphanedBearerAccessTokenError,
                                    UnassociatedBearerAccessTokenError,
                                    LapsedBearerAccessTokenError,
                            ),
                            fd(
                                'The `type` parameter is `{type}`, the access token is about to expire',
                                type=TokenType.access_token
                            ): (
                                    DeauthorizedBearerAccessTokenError,
                            )
                        }
                    ),
                    '403': self._user_forbidden_response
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
                    Invalidate all OAuth 2.0 access tokens and personal access tokens (APATs) for
                    the authenticated user, as well as any OAuth 2.0 authorizations of this
                    application by that user. The client must provide a valid OAuth 2.0 access token
                    in the `Authorization` header as a Bearer token. The provided token will be
                    revoked as well. Afterwards, the user must authorize this application again
                    before they can use it.
                '''),
                'tags': ['User'],
                'responses': {
                    '204': {
                        'description': fd('''
                            All access tokens, personal access tokens and authorizations were invalidated
                        ''')
                    },
                    '400': self._user_bad_request_response(),
                    '401': self._unauthorized_response(
                        MissingAuthorizationHeaderError,
                        UnsupportedAuthorizationSchemeError,
                        InvalidBearerTokenSyntaxError,
                        InvalidBearerAccessTokenError,
                        RejectedBearerAccessTokenError,
                        OrphanedBearerAccessTokenError
                    ),
                    '403': self._user_forbidden_response
                }
            }
        )
        def revoke():
            return self._revoke()

        @self.app.route(
            '/user',
            methods=['GET'],
            cors=True,
            spec={
                'summary': 'Retrieve information about the user, '
                           'such as which contracts they accepted',
                'description': fd('''
                    Retrieve information about the authenticated user, including the contracts they
                    accepted. The user must provide a valid OAuth 2.0 access token in the
                    `Authorization` header as a Bearer token, and must have previously completed the
                    authorization code flow.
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
                    Accept contracts on behalf of the authenticated user, or retract their
                    acceptance. The user must provide a valid OAuth 2.0 access token in the
                    `Authorization` header as a Bearer token, and must have previously completed the
                    authorization code flow.
                '''),
                'tags': ['User'],
                'requestBody': {
                    'description': fd('''
                        The attributes of the user to update. Currently, only the `accepted_contracts`
                        attribute can be updated.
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
                                    Maps the name of each contract to the version of it the user accepts, or to
                                    `null` to retract the acceptance of that contract. The version must be
                                    accompanied by the SHA-256 digest of its text, as listed by the `GET
                                    /contracts/{name}` endpoint. Contracts not mentioned are left alone. `null`
                                    instead of a mapping retracts the acceptance of every contract. The time of
                                    acceptance is recorded by the server.
                                ''')
                            ))
                        )
                    )
                },
                'responses': {
                    '200': {
                        'description': fd('''
                            The user was updated. The response body is the same as that of a subsequent
                            `GET` request.
                        '''),
                        **json_content(self._user_schema)
                    },
                    **self._user_error_responses,
                    '400': self._user_bad_request_response(' '.join(fd('''
                        The request body is invalid, it names a contract or version of a contract that
                        does not exist, or the SHA-256 digest does not match the version.
                    ''').split()))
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
        except InvalidAuthorizationCodeError:
            raise BadRequestError('The authorization server rejected the authorization code')
        except AssertionError as e:
            if R.caused(e):
                raise R.propagate(e, BadRequestError)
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
        query_params = self._query_params(self.current_request)
        validate_params(query_params, type=Mandatory(TokenType))
        token_type = TokenType(query_params['type'])
        auth = self._access_token()
        with self._rejecting_unusable_token(), self._rejecting_unusable_session():
            match token_type:
                case TokenType.api_token:
                    apat_auth = self._service.mint_personal_access_token(auth)
                    return {'token': apat_auth.token}
                case TokenType.access_token:
                    response = self._service.refresh(auth)
                    return self._token_response(response)

    def _revoke(self) -> Response:
        auth = self._access_token()
        with self._rejecting_unusable_token():
            self._service.revoke_personal_access_tokens(auth)
        return Response(status_code=204, body='')

    @property
    def _user_schema(self) -> JSON:
        return object(
            email=describe(str, 'The email address of the user'),
            authorized_until=describe(str, fd('''
                When, in UTC, the user's authorization of this application lapses. The user's
                acceptance of every contract in `accepted_contracts` lapses at the same time.
                Authorizing this application again extends both.
            ''')),
            accepted_contracts=describe(
                object(
                    additionalProperties=object(
                        version=describe(int, 'The version of the contract the user accepted'),
                        sha256=describe(
                            ContractController.sha256_hexdigest_schema,
                            'The SHA-256 digest of the text of that version'
                        ),
                        time=describe(str, 'When the user accepted the contract, in UTC')
                    )
                ),
                fd('''
                    The contracts the user accepted, by name. Contracts the user did not accept are
                    absent.
                ''')
            )
        )

    @property
    def _user_error_responses(self) -> JSON:
        return {
            '400': self._user_bad_request_response(),
            '401': self._unauthorized_response(
                MissingAuthorizationHeaderError,
                UnsupportedAuthorizationSchemeError,
                InvalidBearerTokenSyntaxError,
                InvalidBearerAccessTokenError,
                RejectedBearerAccessTokenError,
                OrphanedBearerAccessTokenError
            ),
            '403': self._user_forbidden_response
        }

    def _user_bad_request_response(self, *cases: str) -> JSON:
        """
        The OpenAPI specification of a 400 response from an endpoint that
        requires an access token, in the given additional cases
        """
        return self._bad_request_response(
            *cases,
            MalformedAuthorizationHeaderError,
            PersonalAccessTokensNotSupportedError
        )

    @property
    def _user_forbidden_response(self) -> JSON:
        return self._forbidden_response(ServiceAccountAccessTokensNotSupportedError)

    def _get_user(self) -> JSON:
        auth = self._access_token()
        with self._rejecting_unusable_token():
            user = self._service.get_user(auth)
        return self._user_json(user)

    def _update_user(self) -> JSON:
        auth = self._access_token()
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
                    raise BadRequestError(
                        'The SHA-256 digest does not match the version of the contract',
                        name, version, sha256
                    )

    def _user_json(self, user: User) -> JSON:
        return {
            'email': user['email'],
            'authorized_until': format_authorized_until(user),
            'accepted_contracts': {
                name: json_untyped_dict(contract)
                for name, contract in user['accepted_contracts'].items()
            }
        }

    def _access_token(self) -> UnverifiedAccessTokenAuthentication:
        """
        Return the access token the current request is authenticated with.
        """
        auth = self._authentication()
        if isinstance(auth, UnverifiedPersonalAccessTokenAuthentication):
            raise PersonalAccessTokensNotSupportedError
        elif isinstance(auth, UnverifiedAccessTokenAuthentication):
            return auth
        else:
            raise MissingAuthorizationHeaderError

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
        except InvalidAccessTokenError as e:
            raise InvalidBearerAccessTokenError(cause=e)
        except RejectedAccessTokenError as e:
            raise RejectedBearerAccessTokenError(cause=e)
        except ServiceAccountException:
            raise ServiceAccountAccessTokensNotSupportedError
        except UnknownUserException as e:
            raise OrphanedBearerAccessTokenError(cause=e)

    @contextmanager
    def _rejecting_unusable_session(self) -> Iterator[None]:
        """
        The session associated with an access token can become unusable for
        various reasons. Translate each of those into a suitable response.
        """
        try:
            yield
        except ReauthorizationLimitError as e:
            raise LapsedBearerAccessTokenError(cause=e)
        except UnknownSessionError as e:
            raise UnassociatedBearerAccessTokenError(cause=e)
        except InvalidRefreshTokenError as e:
            raise DeauthorizedBearerAccessTokenError(cause=e)
