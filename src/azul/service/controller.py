from typing import (
    Any,
    Callable,
    Iterable,
    Mapping,
    Sequence,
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
    AuthenticationError,
    Controller,
    DeauthorizedBearerPersonalAccessTokenError,
    DocumentedError,
    ExpiredBearerPersonalAccessTokenError,
    InvalidBearerAccessTokenError,
    InvalidBearerPersonalAccessTokenError,
    InvalidBearerRequestError,
    InvalidBearerTokenSyntaxError,
    MalformedAuthorizationHeaderError,
    OrphanedBearerPersonalAccessTokenError,
    PersonalAccessTokensNotSupportedError,
    RejectedBearerAccessTokenError,
    RepositoryRejectedBearerAccessTokenError,
    RepositoryRejectedExchangedAccessTokenError,
    RevokedBearerPersonalAccessTokenError,
    SuspendedBearerPersonalAccessTokenError,
    UnsupportedAuthorizationSchemeError,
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
    OrphanedPersonalAccessTokenError,
    RejectedAccessTokenError,
    RevokedPersonalAccessTokenError,
    SuspendedPersonalAccessTokenError,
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


class ErrorResponseController(Controller):
    """
    A controller mixin for documenting the various causes of an error response
    from an endpoint
    """

    def _case_description(self, case: type[DocumentedError]) -> str:
        return ' '.join(case.spec_description(self).split())


class BadRequestResponseController(ErrorResponseController):
    """
    A controller mixin for documenting the various causes of a 400 response from
    an endpoint.
    """

    def _bad_request_response(self,
                              *cases: type[InvalidBearerRequestError] | str
                              ) -> JSON:
        """
        The OpenAPI specification of a 400 response that occurs if the request
        has malformed parameters, or in the given cases, which are either an
        exception class or the description of a case.
        """
        descriptions = [
            'The request has malformed parameters.',
            *(
                case if isinstance(case, str) else self._case_description(case)
                for case in cases
            )
        ]
        note = 'The request must not be retried without modification.'
        return {
            'description': _cases_description(descriptions, note),
            'headers': InvalidBearerRequestError.headers_spec
        }


class UnauthorizedResponseController(ErrorResponseController):
    """
    A controller mixin for documenting the various causes of a 401 response from
    an endpoint.
    """

    @property
    def _reauthorization_limit_hours(self) -> str:
        return f'{config.reauthorization_limit / 3600:g}'

    def _expiring(self, case: type[AuthenticationError]) -> str:
        description = self._case_description(case)
        prefix = 'The access token is about to expire, and '
        return prefix + description[0].lower() + description[1:]

    def _unauthorized_response(self,
                               *cases: type[AuthenticationError],
                               expiring: Sequence[type[AuthenticationError]] = (),
                               note: str | None = None
                               ) -> JSON:
        """
        The OpenAPI specification of a 401 response that occurs in the given
        cases, and in the given expiring cases, which only apply to an access
        token that is about to expire, optionally followed by the given note.
        """
        descriptions = [
            *map(self._case_description, cases),
            *map(self._expiring, expiring)
        ]
        return {
            'description': _cases_description(descriptions, note),
            'headers': AuthenticationError.headers_spec
        }


class ForbiddenResponseController(ErrorResponseController):
    """
    A controller mixin for documenting the various causes of a 403 response from
    an endpoint.
    """

    def _forbidden_response(self, *cases: type[DocumentedError]) -> JSON:
        """
        The OpenAPI specification of a 403 response that occurs in the given
        cases
        """
        descriptions = map(self._case_description, cases)
        return {'description': _cases_description(descriptions, None)}


class ServiceController(SourceController,
                        BadRequestResponseController,
                        UnauthorizedResponseController,
                        ForbiddenResponseController):
    _file_fqid_parameters_spec = [
        params.path(
            'file_uuid',
            str,
            description='The UUID of the file to be returned.'
        ),
        params.query(
            'version',
            schema.optional(str),
            description=fd('''
                The version of the file to be returned. File versions are opaque strings with
                only one documented property: they can be lexicographically compared with each
                other in order to determine which version is more recent. If this parameter is
                omitted then the most recent version of the file is returned.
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
    def _token_unauthorized_cases(self) -> list[type[AuthenticationError]]:
        """
        The cases in which an endpoint responds with a 401 because the
        `Authorization` header is malformed, or because :meth:`_authentication`
        rejects the token in that header.
        """
        if self.accepts_personal_access_token:
            apat_cases: list[type[AuthenticationError]] = [
                InvalidBearerPersonalAccessTokenError,
                ExpiredBearerPersonalAccessTokenError,
                OrphanedBearerPersonalAccessTokenError,
                RevokedBearerPersonalAccessTokenError,
                SuspendedBearerPersonalAccessTokenError,
                DeauthorizedBearerPersonalAccessTokenError
            ]
        else:
            apat_cases = []
        return [
            UnsupportedAuthorizationSchemeError,
            InvalidBearerTokenSyntaxError,
            InvalidBearerAccessTokenError,
            RejectedBearerAccessTokenError,
            *apat_cases
        ]

    @property
    def _repository_unauthorized_cases(self) -> list[type[AuthenticationError]]:
        """
        The cases in which an endpoint responds with a 401 because the
        repository rejected an access token.
        """
        if self.accepts_personal_access_token:
            return [
                RepositoryRejectedBearerAccessTokenError,
                RepositoryRejectedExchangedAccessTokenError
            ]
        else:
            return [RepositoryRejectedBearerAccessTokenError]

    @property
    def _token_bad_request_cases(self) -> list[type[InvalidBearerRequestError]]:
        """
        The cases in which an endpoint responds with a 400 because the
        `Authorization` header is malformed, or because :meth:`_authentication`
        doesn't accept the kind of token in that header.
        """
        if self.accepts_personal_access_token:
            return [MalformedAuthorizationHeaderError]
        else:
            return [
                MalformedAuthorizationHeaderError,
                PersonalAccessTokensNotSupportedError
            ]

    @property
    def _token_bad_request_response(self) -> JSON:
        return self._bad_request_response(*self._token_bad_request_cases)

    def _authentication(self) -> Authentication | None:
        authentication = super()._authentication()
        if isinstance(authentication, UnverifiedPersonalAccessTokenAuthentication):
            try:
                authentication = self._user_service.exchange_token(authentication)
            except InauthenticPersonalAccessTokenError as e:
                raise InvalidBearerPersonalAccessTokenError(cause=e)
            except ExpiredPersonalAccessTokenError as e:
                raise ExpiredBearerPersonalAccessTokenError(cause=e)
            except OrphanedPersonalAccessTokenError as e:
                raise OrphanedBearerPersonalAccessTokenError(cause=e)
            except RevokedPersonalAccessTokenError as e:
                raise RevokedBearerPersonalAccessTokenError(cause=e)
            except SuspendedPersonalAccessTokenError as e:
                raise SuspendedBearerPersonalAccessTokenError(cause=e)
            except DeauthorizedPersonalAccessTokenError as e:
                raise DeauthorizedBearerPersonalAccessTokenError(cause=e)
        elif isinstance(authentication, UnverifiedAccessTokenAuthentication):
            try:
                authentication = self._user_service.verify_access_token(authentication)
            except InvalidAccessTokenError as e:
                raise InvalidBearerAccessTokenError(cause=e)
            except RejectedAccessTokenError as e:
                raise RejectedBearerAccessTokenError(cause=e)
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

    >>> validate_params(
    ...     {'order': 'asc', 'foo': 'bar'},
    ...     order=str,
    ...     allow_extra_params=True
    ... )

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
