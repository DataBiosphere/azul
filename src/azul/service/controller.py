from typing import (
    Any,
    Callable,
    Iterable,
    Mapping,
)

from chalice.app import (
    BadRequestError as BRE,
    NotFoundError,
)
from furl import (
    furl,
)

from azul import (
    CatalogName,
    config,
)
from azul.auth import (
    Authentication,
    UnverifiedAccessTokenAuthentication,
    UnverifiedPersonalAccessTokenAuthentication,
)
from azul.chalice import (
    BearerChallengeError,
    InvalidBearerAccessTokenError,
    InvalidBearerTokenError,
    LapsedAuthorizationError,
)
from azul.filters import (
    Filters,
    FiltersJSON,
    normalize_filters,
    parse_filters,
    validate_filters,
)
from azul.lib import (
    R,
    cached_property,
    mutable_furl,
)
from azul.lib.strings import (
    format_and_dedent as fd,
    pluralize,
)
from azul.lib.types import (
    JSON,
)
from azul.oauth2 import (
    InvalidAccessTokenError,
    InvalidRefreshTokenError,
)
from azul.openapi import (
    params,
    schema,
)
from azul.service.source_controller import (
    SourceController,
)
from azul.service.user_service import (
    DeauthorizedPersonalAccessTokenError,
    ExpiredPersonalAccessTokenError,
    InauthenticPersonalAccessTokenError,
    InvalidPersonalAccessTokenError,
    OrphanedPersonalAccessTokenError,
    ReauthorizationLimitError,
    RejectedAccessTokenError,
    RevokedPersonalAccessTokenError,
    SuspendedPersonalAccessTokenError,
    UnknownSessionError,
    UnknownUserException,
    UserService,
)


def _cases_description(cases: Iterable[str], note: str | None) -> str:
    """
    The description of a response that occurs in the given cases, optionally
    followed by the given note.
    """
    cases = list(cases)
    if len(cases) == 1:
        paragraphs = cases
    else:
        paragraphs = ['One of the following applies:', *('- ' + case for case in cases)]
    if note is not None:
        paragraphs.append(note)
    return '\n\n'.join(paragraphs)


class HasUnauthorizedResponses:
    """
    A controller mixin for documenting the various causes of a 401 response from
    an endpoint.
    """

    _missing_token = 'No OAuth 2.0 access token was provided in the `Authorization` header.'

    _unsupported_scheme = 'The `Authorization` header uses a scheme other than `Bearer`.'

    _unexpected_token_syntax = 'The token in the `Authorization` header has an unexpected syntax.'

    _repository_rejected_token = fd('''
        The repository rejected the access token, for example because it was
        revoked.
    ''').strip().replace('\n', ' ')

    @property
    def _reauthorization_limit_hours(self) -> str:
        return f'{config.reauthorization_limit / 3600:g}'

    @property
    def _unauthorized_cases(self) -> Mapping[type[Exception], str]:
        """
        The cases in which an endpoint responds with a 401 because a method
        it calls raised an exception, by the class of that exception.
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
                This application no longer associates the access token with an
                authorization of this application by the user.
            ''',
            ReauthorizationLimitError: '''
                The access token was obtained, directly or through
                `/user/reauthorize`, from an authorization of this application
                that the user granted more than {hours} hours ago.
            ''',
            InvalidRefreshTokenError: '''
                The user's authorization of this application was revoked or has
                expired.
            ''',
            InauthenticPersonalAccessTokenError: '''
                The personal access token is malformed or wasn't issued by this
                application.
            ''',
            ExpiredPersonalAccessTokenError: '''
                The personal access token has expired.
            ''',
            OrphanedPersonalAccessTokenError: '''
                This application has no record of the authorization of this
                application by the user the personal access token was issued
                to, for example because it expired.
            ''',
            RevokedPersonalAccessTokenError: '''
                The personal access token was revoked.
            ''',
            SuspendedPersonalAccessTokenError: '''
                The user the personal access token was issued to last authorized
                this application more than {hours} hours ago. The token becomes
                usable again once the user authorizes this application again.
            ''',
            DeauthorizedPersonalAccessTokenError: '''
                The authorization of this application by the user the personal
                access token was issued to was revoked or has expired.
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

    def _unauthorized_response(self,
                               *cases: str | type[Exception],
                               note: str | None = None
                               ) -> JSON:
        """
        The OpenAPI specification of a 401 response that occurs in the given
        cases, optionally followed by the given note.
        """
        descriptions = (self._unauthorized_case(case) for case in cases)
        return {
            'description': _cases_description(descriptions, note),
            'headers': BearerChallengeError.headers_spec
        }


class HasForbiddenResponses:
    """
    A controller mixin for documenting the various causes of a 403 response from
    an endpoint.
    """

    _unaccepted_personal_access_token = fd('''
        A personal access token was provided, which this endpoint does not
        accept.
    ''').strip().replace('\n', ' ')

    _repository_forbidden = fd('''
        The repository refused the user access, for example because the user
        isn't registered with Terra.
    ''').strip().replace('\n', ' ')

    @property
    def _repository_forbidden_response(self) -> JSON:
        return self._forbidden_response(self._repository_forbidden)

    def _forbidden_response(self,
                            *cases: str,
                            note: str | None = None
                            ) -> JSON:
        """
        The OpenAPI specification of a 403 response that occurs in the given
        cases, optionally followed by the given note.
        """
        return {'description': _cases_description(cases, note)}


class ServiceController(SourceController,
                        HasUnauthorizedResponses,
                        HasForbiddenResponses):
    _file_fqid_parameters_spec = [
        params.path(
            'file_uuid',
            str,
            description='The UUID of the file to be returned.'),
        params.query(
            'version',
            schema.optional(str),
            description=fd('''
                The version of the file to be returned. File versions are opaque
                strings with only one documented property: they can be
                lexicographically compared with each other in order to determine
                which version is more recent. If this parameter is omitted then the
                most recent version of the file is returned.
            ''')
        )
    ]

    @property
    def _catalog_param_spec(self):
        return params.query(
            'catalog',
            schema.optional(schema.default(self.app.catalog,
                                           form=schema.enum(*config.catalogs))),
            description='The name of the catalog to query.')

    def _file_url(self,
                  *,
                  catalog: CatalogName,
                  file_uuid: str,
                  fetch: bool = True,
                  base_url: furl | None = None,
                  **params: str
                  ) -> mutable_furl:
        """
        See :class:`azul.service.FileUrlFunc`.
        """
        path = self._file_path(fetch=fetch, file_uuid=file_uuid)
        if base_url is None:
            base_url = self.app.base_url
        url = mutable_furl(base_url).add(path=path)
        return url.set(args=dict(catalog=catalog, **params))

    def _file_path(self, *, fetch: bool, file_uuid: str) -> tuple[str, ...]:
        path: tuple[str, ...] = ('repository', 'files', file_uuid)
        if fetch:
            path = ('fetch', *path)
        return path

    def _prepare_filters(self,
                         catalog: CatalogName,
                         authentication: Authentication | None,
                         filters: str | None = None
                         ) -> Filters:
        return Filters(explicit=self._parse_filters(filters),
                       source_ids=self._list_source_ids(catalog, authentication))

    def _parse_filters(self, filters: str | None) -> FiltersJSON:
        try:
            return normalize_filters(validate_filters(parse_filters(filters)))
        except AssertionError as e:
            if R.caused(e):
                raise R.propagate(e, BRE)
            else:
                raise

    def _validate_catalog(self, catalog: CatalogName):
        try:
            config.Catalog.validate_name(catalog)
        except AssertionError as e:
            if R.caused(e):
                raise R.propagate(e, BRE)
            else:
                raise
        else:
            if catalog not in config.catalogs:
                raise NotFoundError(f'Catalog name {catalog!r} does not exist. '
                                    f'Must be one of {set(config.catalogs)}.')

    @property
    def _token_unauthorized_cases(self) -> list[str | type[Exception]]:
        """
        The cases in which an endpoint responds with a 401 because the
        `Authorization` header is malformed, or because :meth:`_authentication`
        rejects the token in that header.
        """
        if self.accepts_personal_access_token:
            apat_cases: list[str | type[Exception]] = [
                InauthenticPersonalAccessTokenError,
                ExpiredPersonalAccessTokenError,
                OrphanedPersonalAccessTokenError,
                RevokedPersonalAccessTokenError,
                SuspendedPersonalAccessTokenError,
                DeauthorizedPersonalAccessTokenError
            ]
        else:
            apat_cases = []
        return [
            self._unsupported_scheme,
            self._unexpected_token_syntax,
            InvalidAccessTokenError,
            RejectedAccessTokenError,
            *apat_cases
        ]

    @property
    def _token_forbidden_cases(self) -> list[str]:
        """
        The cases in which an endpoint responds with a 403 because
        :meth:`_authentication` doesn't accept the kind of token in the
        `Authorization` header.
        """
        if self.accepts_personal_access_token:
            return []
        else:
            return [self._unaccepted_personal_access_token]

    def _authentication(self) -> Authentication | None:
        authentication = super()._authentication()
        if isinstance(authentication, UnverifiedPersonalAccessTokenAuthentication):
            try:
                authentication = self._user_service.exchange_token(authentication)
            except SuspendedPersonalAccessTokenError as e:
                raise LapsedAuthorizationError(cause=e)
            except InvalidPersonalAccessTokenError as e:
                raise InvalidBearerTokenError('Invalid personal access token', cause=e)
        elif isinstance(authentication, UnverifiedAccessTokenAuthentication):
            try:
                authentication = self._user_service.verify_access_token(authentication)
            except (InvalidAccessTokenError, RejectedAccessTokenError) as e:
                raise InvalidBearerAccessTokenError(cause=e)
        else:
            assert authentication is None, type(authentication)
        return authentication

    @cached_property
    def _user_service(self) -> UserService:
        return UserService()


type Validator = Callable[[Any], Any]


class Mandatory:
    """
    Validation wrapper signifying that a parameter is mandatory.
    """

    def __init__(self, validator: Validator) -> None:
        super().__init__()
        self._validator = validator

    def __call__(self, param):
        return self._validator(param)


def validate_params(query_params: Mapping[str, str],
                    allow_extra_params: bool = False,
                    **validators: Validator) -> None:
    """
    Validates request query parameters for web-service API.

    :param query_params: the parameters to be validated

    :param allow_extra_params:

        When False, only parameters specified via '**validators' are accepted,
        and validation fails if additional parameters are present. When True,
        additional parameters are allowed but their value is not validated.

    :param validators:

        A dictionary mapping the name of a parameter to a function that will be
        used to validate the parameter if it is provided. The callable will be
        called with a single argument, the parameter value to be validated, and
        is expected to raise ValueError, TypeError or AssertionError if
        the value is invalid. Only these exceptions will yield a 4xx status
        response, all other exceptions will yield a 500 status response. If the
        validator is an instance of `Mandatory`, then validation will fail if
        its corresponding parameter is not provided.

    >>> validate_params({'order': 'asc'}, order=str)

    >>> validate_params({'size': 'foo'}, size=int)
    Traceback (most recent call last):
        ...
    chalice.app.BadRequestError: Invalid value for `size`

    >>> validate_params({'order': 'asc', 'foo': 'bar'}, order=str)
    Traceback (most recent call last):
        ...
    chalice.app.BadRequestError: Unknown query parameter `foo`

    >>> validate_params({'order': 'asc', 'foo': 'bar'}, order=str, allow_extra_params=True)

    >>> validate_params({}, foo=str)

    >>> validate_params({}, foo=Mandatory(str))
    Traceback (most recent call last):
        ...
    chalice.app.BadRequestError: Missing required query parameter `foo`

    """

    def fmt_error(err_description, params):
        # Sorting is to produce a deterministic error message
        joined = ', '.join(f'`{p}`' for p in sorted(params))
        return f'{err_description} {pluralize("query parameter", len(params))} {joined}'

    provided_params = query_params.keys()
    validation_params = validators.keys()
    mandatory_params = {
        param_name
        for param_name, validator in validators.items()
        if isinstance(validator, Mandatory)
    }

    if not allow_extra_params:
        extra_params = provided_params - validation_params
        if extra_params:
            raise BRE(fmt_error('Unknown', extra_params))

    if mandatory_params:
        missing_params = mandatory_params - provided_params
        if missing_params:
            raise BRE(fmt_error('Missing required', missing_params))

    for param_name, validator in validators.items():
        try:
            param_value = query_params[param_name]
        except KeyError:
            pass
        else:
            try:
                validator(param_value)
            except (TypeError, ValueError, AssertionError):
                raise BRE(f'Invalid value for `{param_name}`')
