from abc import (
    ABCMeta,
    abstractmethod,
)
from collections.abc import (
    Iterable,
)
from enum import (
    Enum,
)
from functools import (
    cache,
    partial,
    wraps,
)
import json
import logging
import mimetypes
import os
import pathlib
from typing import (
    Any,
    Callable,
    ClassVar,
    Concatenate,
    Iterator,
    Literal,
    Mapping,
    Self,
    Sequence,
)
from urllib.parse import (
    unquote,
)

import attrs
from chalice.app import (
    BadRequestError,
    Chalice,
    ChaliceError,
    ChaliceUnhandledError,
    ChaliceViewError,
    EventSourceHandler,
    ForbiddenError,
    HeadersType,
    MultiDict,
    NotFoundError,
    Request,
    Response,
    UnauthorizedError,
)
import chevron
from furl import (
    furl,
)

from azul import (
    config,
)
from azul.auth import (
    Authentication,
    ExchangedAccessTokenAuthentication,
    UnverifiedAPITokenAuthentication,
    UnverifiedAuthentication,
    rfc6749_nqschar,
)
from azul.csp import (
    CSP,
)
from azul.deployment import (
    DeploymentService,
)
from azul.http import (
    parse_header,
    redact_header,
)
from azul.lib import (
    R,
    cached_property,
    mutable_furl,
)
from azul.lib.collections import (
    deep_dict_merge,
)
from azul.lib.enums import (
    auto,
)
from azul.lib.json import (
    copy_json,
)
from azul.lib.strings import (
    double_quote,
    format_and_dedent as fd,
    join_words as jw,
    redact,
)
from azul.lib.types import (
    JSON,
    LambdaContext,
    MutableJSON,
    json_dict,
    json_element_mappings,
    json_list,
    json_mapping,
    json_str,
    not_none,
)
from azul.logging import (
    http_body_log_message,
)
from azul.modules import (
    module_loaded_dynamically,
)
from azul.openapi import (
    params,
    responses,
    schema,
)
from azul.resources import (
    open_resource,
)

log = logging.getLogger(__name__)


class TemporaryRedirectError(ChaliceViewError):
    STATUS_CODE = 307


# For some reason Chalice does not define an exception for the 410 status code
class GoneError(ChaliceViewError):
    STATUS_CODE = 410


# Chalice does not define any exceptions for 5xx status codes besides 500
class BadGatewayError(ChaliceViewError):
    STATUS_CODE = 502


class ServiceUnavailableError(ChaliceViewError):
    STATUS_CODE = 503


class DocumentedError(ChaliceError):
    """
    An error response documented in the OpenAPI specification.
    """

    def __new__(cls, *args, **kwargs):
        # Only the leaves in the class hierarchy should be instantiated,
        # ensuring that we have distinct class for every error case
        assert not cls.__subclasses__(), R(
            'Class has subclasses and cannot be instantiated', cls)
        return super().__new__(cls, *args, **kwargs)

    @classmethod
    def spec_description(cls, controller: Controller) -> str:
        """
        A description of this type of error in the OpenAPI specification of a
        error response from the given controller, in Markdown. The default is
        the docstring of the class.
        """
        return not_none(cls.__doc__)


class AuthenticationError(ChaliceUnhandledError,
                          DocumentedError,
                          metaclass=ABCMeta):
    """
    The request was expected to carry an Authorization header with a `Bearer`
    token authenticating the client, but at least one of those expectations
    wasn't met.

    This exception is meant to be rendered as a status 400 or 401 response
    carrying a challenge for the `Bearer` scheme, as specified by RFC 6750,
    section 3, in the header named by :attr:`challenge_header`.

    In order to set a response status, subclasses must also inherit the
    ChaliceViewError subclass for that status.
    """
    # This class inherits ChaliceUnhandledError so that middleware can add the
    # header. If a view function raises a ChaliceViewError, Chalice renders it
    # without headers. A ChaliceUnhandledError, on the other hand, propagates to
    # the middleware, which can render it any way it likes.

    #: Provided by the ChaliceViewError subclass
    #:
    STATUS_CODE: int

    @property
    @abstractmethod
    def error(self) -> str | None:
        """
        The error code from RFC 6750, section 3.1, or None if the request
        lacked any authentication information, in which case the challenge
        carries no attributes
        """
        raise NotImplementedError

    def __init__(self, msg: str, *, cause: Exception | None = None):
        """
        :param msg: The message in the body of the response

        :param cause: The cause of this exception. It's used to populate the
                      `error_description` attribute of the challenge. If None,
                      this exception is used to populate that attribute.
        """
        super().__init__(msg)
        self.cause = cause

    #: The name of the response header that carries a challenge for the
    #: `Bearer` scheme. We can't use the standard `WWW-Authenticate` header from
    #: RFC 6750 because API Gateway would rename that to
    #: `X-Amzn-Remapped-WWW-Authenticate`.
    #:
    challenge_header: ClassVar[str] = 'Azul-WWW-Authenticate'

    @classmethod
    def headers_spec(cls) -> JSON:
        """
        The OpenAPI specification of the header, for the `headers` property of
        a response that can be caused by this exception
        """
        description = fd(
            '''
            A challenge as specified by [RFC 6750, section 3][1].

            {attributes}

            RFC 6750 specifies the `WWW-Authenticate` header for the challenge, but Amazon
            API Gateway, through which this application is served, renames that header in
            every response (see the table of headers in [Amazon API Gateway important
            notes][2]). This application therefore carries the challenge in this header
            instead.

            [1]: https://www.rfc-editor.org/rfc/rfc6750#section-3
            [2]: https://docs.aws.amazon.com/apigateway/latest/developerguide/api-gateway-known-issues.html
            ''',
            attributes=cls._challenge_attributes_spec()
        )
        return {
            cls.challenge_header: responses.header(str, description=description)
        }

    @classmethod
    def _challenge_attributes_spec(cls) -> str:
        """
        The part of the challenge header's description in the OpenAPI
        specification that describes the attributes of the challenge
        """
        return fd(
            '''
            If the request carried a bearer token, and this application or the authorization
            server rejected it, the `error` attribute of the challenge is `invalid_token`,
            and its `error_description` attribute explains why, for example:

            `Bearer error="invalid_token", error_description="ExpiredAPITokenError"`

            If the request didn't carry a bearer token, the challenge has no attributes:
            `Bearer`.
            '''
        ).strip()

    @property
    def _error_description(self) -> str:
        if self.cause is None:
            return str(self)
        else:
            name, message = type(self.cause).__name__, str(self.cause)
            return name if message == '' else f'{name}: {message}'

    def challenge(self) -> str:
        if self.error is None:
            return 'Bearer'
        else:
            attributes = {
                'error': self.error,
                'error_description': self._error_description
            }
            return 'Bearer ' + ', '.join(
                name + '=' + double_quote(rfc6749_nqschar(value))
                for name, value in attributes.items()
            )

    def to_response(self) -> Response:
        body = {'Code': type(self).__name__, 'Message': str(self)}
        headers: HeadersType = {self.challenge_header: self.challenge()}
        return Response(body, status_code=self.STATUS_CODE, headers=headers)


class MissingBearerTokenError(UnauthorizedError, AuthenticationError):
    """
    The request lacked an Authorization header, or the header used a scheme
    other than `Bearer`. Meant to be rendered as a response with status 401 and
    a plain Bearer challenge header.
    """
    error = None


class MissingAuthorizationHeaderError(MissingBearerTokenError):
    """
    The request carried no Authorization header.
    """

    def __init__(self):
        super().__init__('Missing Authorization header')


class UnsupportedAuthorizationSchemeError(MissingBearerTokenError):
    """
    The `Authorization` header uses a scheme other than `Bearer`.
    """

    def __init__(self):
        super().__init__('Unsupported authorization scheme')


class InvalidBearerTokenError(UnauthorizedError, AuthenticationError):
    """
    This application or the authorization server rejected the bearer token in
    the request. Meant to be rendered as a response with status 401 and a
    Bearer challenge header with the error code `invalid_token`.
    """
    error = 'invalid_token'


class InvalidBearerTokenSyntaxError(InvalidBearerTokenError):
    """
    The token in the `Authorization` header is syntactically invalid.
    """

    def __init__(self):
        super().__init__('Invalid token syntax')


class RepositoryRejectedAccessTokenError(InvalidBearerTokenError):
    """
    The repository rejected an OAuth 2.0 access token.

    This class is intended as a mixin for exception classes representing the
    case in which a token became unusable for the above reason.

    Its exception message suggests that reauthorizing this application
    remedies every known cause, but only tentatively, since the repository
    might reject the user's access tokens for another, unrelated cause.
    """

    def __init__(self, *, cause: Exception | None = None):
        super().__init__(
            'Authentication rejected by repository. '
            'This may be fixed after the user authorizes this application again.',
            cause=cause
        )

    @classmethod
    def for_authentication(cls,
                           authentication: Authentication | None,
                           *,
                           cause: Exception
                           ) -> RepositoryRejectedAccessTokenError:
        """
        An instance of the subclass that fits the given authentication best.
        """
        if isinstance(authentication, ExchangedAccessTokenAuthentication):
            return RepositoryRejectedExchangedAccessTokenError(cause=cause)
        else:
            return RepositoryRejectedBearerAccessTokenError(cause=cause)


class ReauthorizationRequiredError(InvalidBearerTokenError):
    """
    The bearer token in the request can't be accepted until the user authorizes
    this application again.

    This class is intended as a mixin for exception classes representing the
    case in which a token became unusable for the above reason.
    """

    def __init__(self, msg: str, *, cause: Exception):
        super().__init__(
            msg + '. The user must authorize this application again.',
            cause=cause
        )


class LapsedAuthorizationError(ReauthorizationRequiredError):
    """
    The user authorized this application too long ago for the bearer token in
    the request to be accepted.

    This class is intended as a mixin for exception classes representing the
    case in which a token became unusable for the above reason.

    The docstrings of subclasses may refer to the reauthorization limit, in
    hours, with the replacement field `{hours}`.
    """

    @classmethod
    def spec_description(cls, controller: Controller) -> str:
        hours = f'{config.reauthorization_limit / 3600:g}'
        return super().spec_description(controller).format(hours=hours)


class UnusableBearerAccessTokenError(InvalidBearerTokenError):
    """
    This application or the authorization server rejected the OAuth 2.0 access
    token in the request.
    """


class InvalidBearerAccessTokenError(UnusableBearerAccessTokenError):
    """
    The authorization server rejected the OAuth 2.0 access token, for example
    because it expired or was revoked.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Access token rejected by authorization server', cause=cause)


class RejectedBearerAccessTokenError(UnusableBearerAccessTokenError):
    """
    The authorization server accepted the OAuth 2.0 access token in the request
    but this application doesn't.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Access token rejected by this application', cause=cause)


class OrphanedBearerAccessTokenError(UnusableBearerAccessTokenError,
                                     ReauthorizationRequiredError):
    """
    This application has no record of the user's authorization of this
    application, for example because it expired.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Application has no record of the user', cause=cause)


class UnassociatedBearerAccessTokenError(UnusableBearerAccessTokenError,
                                         ReauthorizationRequiredError):
    """
    This application no longer associates the OAuth 2.0 access token with an
    authorization of this application by the user.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Access token not associated with an authorization', cause=cause)


class DeauthorizedBearerAccessTokenError(UnusableBearerAccessTokenError,
                                         ReauthorizationRequiredError):
    """
    The user's authorization of this application was revoked or has expired.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Authorization was revoked or has expired', cause=cause)


class LapsedBearerAccessTokenError(UnusableBearerAccessTokenError,
                                   LapsedAuthorizationError):
    """
    The OAuth 2.0 access token was obtained, directly or with a refresh, from
    an authorization of this application that the user granted more than
    {hours} hours ago.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Authorization lapsed', cause=cause)


class RepositoryRejectedBearerAccessTokenError(UnusableBearerAccessTokenError,
                                               RepositoryRejectedAccessTokenError):
    """
    The repository rejected the OAuth 2.0 access token in the request, for
    example because it was revoked.
    """


class UnusableBearerAPITokenError(InvalidBearerTokenError):
    """
    This application rejected the API token in the request.
    """


class InvalidBearerAPITokenError(UnusableBearerAPITokenError):
    """
    The API token in the request is malformed or wasn't signed by this
    application.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('API token is not valid', cause=cause)


class ExpiredBearerAPITokenError(UnusableBearerAPITokenError):
    """
    The API token has expired.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('API token has expired', cause=cause)


class OrphanedBearerAPITokenError(UnusableBearerAPITokenError):
    """
    This application has no record of the authorization of this application
    by the user the API token was issued to, for example because it expired.
    """

    def __init__(self, *, cause: Exception):
        super().__init__("Application has no record of the token's owner", cause=cause)


class RevokedBearerAPITokenError(UnusableBearerAPITokenError):
    """
    The API token was revoked.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('API token has been revoked', cause=cause)


class DeauthorizedBearerAPITokenError(UnusableBearerAPITokenError,
                                      ReauthorizationRequiredError):
    """
    The authorization of this application by the user the API token was
    issued to was revoked or has expired.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('Authorization was revoked or has expired', cause=cause)


class SuspendedBearerAPITokenError(UnusableBearerAPITokenError,
                                   LapsedAuthorizationError):
    """
    The user the API token was issued to last authorized this application
    more than {hours} hours ago. The token becomes usable again once the user
    authorizes this application again.
    """

    def __init__(self, *, cause: Exception):
        super().__init__('API token is suspended', cause=cause)


class RepositoryRejectedExchangedAccessTokenError(UnusableBearerAPITokenError,
                                                  RepositoryRejectedAccessTokenError):
    """
    The repository rejected the OAuth 2.0 access token that this application
    obtained in exchange for the API token in the request, for example
    because the user's authorization of this application was revoked.
    """


class InvalidBearerRequestError(BadRequestError, AuthenticationError):
    """
    The `Authorization` header in the request is malformed or carries a kind
    of bearer token that the endpoint doesn't accept. Meant to be rendered as
    a response with status 400 and a Bearer challenge header with the error
    code `invalid_request`.
    """
    error = 'invalid_request'

    @classmethod
    def _challenge_attributes_spec(cls) -> str:
        return fd(
            '''
            The `{header}` response header is present only if the `Authorization` request
            header caused the error. The challenge's `error` attribute is `invalid_request`,
            and its `error_description` attribute explains why, for example:

            `Bearer error="invalid_request", error_description="Malformed Authorization header"`
            ''',
            header=cls.challenge_header
        ).strip()


class MalformedAuthorizationHeaderError(InvalidBearerRequestError):
    """
    The `Authorization` header of the request is malformed.
    """

    def __init__(self):
        super().__init__('Malformed Authorization header')


class APITokensNotSupportedError(InvalidBearerRequestError):
    """
    An API token was provided, but the endpoint does not accept those.
    """

    def __init__(self):
        super().__init__('API tokens not supported by this endpoint')


class AuthorizationError(ForbiddenError, DocumentedError):
    """
    Valid credentials were provided but the requested resource is not
    accessible. Meant to be rendered as a 403 response.
    """


class ServiceAccountAccessTokensNotSupportedError(AuthorizationError):
    """
    A valid OAuth 2.0 access token of a service account was provided, but the
    endpoint does not accept those.
    """

    def __init__(self):
        super().__init__('Service account access tokens not supported by this endpoint')


class RepositoryRefusedAccessError(AuthorizationError):
    """
    The repository refused the user access, for example because the user
    is not registered with Terra.
    """

    def __init__(self):
        super().__init__('Access forbidden by repository')


class LambdaMetric(Enum):
    """
    For the full list of supported metrics in the `AWS/Lambda` namespace, see:
    https://docs.aws.amazon.com/lambda/latest/dg/monitoring-metrics.html
    """
    errors = auto()
    throttles = auto()

    @property
    def aws_name(self) -> str:
        return self.name.capitalize()


class AzulChaliceApp(Chalice):
    lambda_context: LambdaContext | None

    def __init__(self,
                 app_name: str,
                 globals: Mapping[str, Any],
                 *,
                 spec: JSON):
        self._patch_event_source_handler()
        app_module_path = globals['__file__']
        assert app_module_path.endswith('/app.py'), R(app_module_path)
        self.app_module_path = app_module_path
        self.loaded_dynamically = module_loaded_dynamically(globals)
        self.non_interactive_routes: set[tuple[str, str]] = set()
        self._routes_rejecting_authorization: set[tuple[str, str]] = set()
        assert 'paths' not in spec, R('The top-level spec must not define paths')
        self._specs: JSON = self._add_contact_to_spec(spec)
        self._paths: MutableJSON = {}
        # The `debug` arg controls whether tracebacks appear in error responses
        super().__init__(app_name, debug=config.debug > 1, configure_logs=False)
        # Middleware is invoked in order of registration
        self.register_middleware(self._logging_middleware, 'http')
        self.register_middleware(self._standard_headers_middleware, 'http')
        self.register_middleware(self._retry_after, 'http')
        self.register_middleware(self._api_gateway_context_middleware, 'http')
        # Chalice nests the middleware in the order of registration. Registered
        # before the authentication middleware, this one sees the responses
        # that the latter renders.
        self.register_middleware(self._default_challenge_middleware, 'http')
        self.register_middleware(self._authentication_middleware, 'http')
        # Registered last, this one is the innermost, so that all others see
        # the response it renders instead of the exception.
        self.register_middleware(self._bearer_challenge_middleware, 'http')

    def _add_contact_to_spec(self, spec: JSON) -> MutableJSON:
        spec = copy_json(spec)
        info = json_dict(spec.setdefault('info', {}))
        info['description'] = json_str(info.get('description', '')) + config.contact_us
        return spec

    @property
    def unqualified_app_name(self):
        result, _ = config.unqualified_resource_name(self.app_name)
        return result

    def __call__(self, event: dict, context: LambdaContext) -> dict[str, Any]:
        config.lambda_context = context
        try:
            # Chalice does not URL-decode path parameters
            # (https://github.com/aws/chalice/issues/511)
            # This appears to actually be a bug in API Gateway, as the
            # parameters are already parsed when the event is passed to Chalice
            # (https://docs.aws.amazon.com/lambda/latest/dg/services-apigateway.html#apigateway-example-event)
            path_params = event['pathParameters']
            if path_params is not None:
                for key, value in path_params.items():
                    path_params[key] = unquote(value)
            return super().__call__(event, context)
        finally:
            config.lambda_context = None

    def _patch_event_source_handler(self):
        """
        Work around https://github.com/aws/chalice/issues/856. That issue has
        been fixed for a while now but in a way that doesn't help us: it makes
        the context available in each event object whereas we need the context
        in the application object.
        """
        import chalice.app

        def patched_event_source_handler(self_, event, context):
            self.lambda_context = context
            config.lambda_context = context
            try:
                return old_handler(self_, event, context)
            finally:
                config.lambda_context = None

        old_handler = chalice.app.EventSourceHandler.__call__
        if old_handler.__code__ != patched_event_source_handler.__code__:
            setattr(chalice.app.EventSourceHandler,
                    '__call__',
                    patched_event_source_handler)

    def _logging_middleware(self, event, get_response):
        self._log_request(not_none(self.current_request))
        response = get_response(event)
        self._log_response(response)
        return response

    def _bearer_challenge_middleware(self, event, get_response):
        try:
            return get_response(event)
        except AuthenticationError as e:
            return e.to_response()

    def _default_challenge_middleware(self, event, get_response):
        """
        Add the default challenge to a 401 response that lacks one, since RFC
        9110, section 15.5.2 requires every 401 response to carry one.
        """
        response = get_response(event)
        if response.status_code == 401:
            challenge = self._default_challenge()
            if challenge is not None:
                headers = response.headers
                if AuthenticationError.challenge_header not in headers:
                    # The body identifies the code that raised the error
                    log.warning('Adding default challenge %r to 401 response with body %r',
                                challenge, response.body)
                    headers[AuthenticationError.challenge_header] = challenge
        return response

    def _default_challenge(self) -> str | None:
        """
        The challenge for a 401 response that lacks one, or None to leave such
        a response unchanged. See :attr:`AuthenticationError.challenge_header`.
        """
        return None

    def _authentication_middleware(self, event, get_response):
        try:
            self.__authenticate()
        except AuthenticationError as e:
            response = e.to_response()
        except ChaliceViewError as e:
            response = Response(body={'Code': type(e).__name__, 'Message': str(e)},
                                status_code=e.STATUS_CODE)
        else:
            response = get_response(event)
        return response

    def _api_gateway_context_middleware(self, event, get_response):
        config.lambda_is_handling_api_gateway_request = True
        try:
            return get_response(event)
        finally:
            config.lambda_is_handling_api_gateway_request = False

    @classmethod
    def standard_headers(cls, cors: bool = False) -> dict[str, str]:
        """
        Default values for headers added to every response from the app, as well
        as canned 4XX and 5XX responses from API Gateway. Besides the headers
        concerning security, these include ``X-Azul-Deployment``, which names
        the deployment that produced the response. Pass ``cors`` for the
        response to a request against a route that enables CORS.
        """
        hsts_max_age = 60 * 60 * 24 * 365 * 2
        csp = CSP.for_azul()
        headers = {
            'Content-Security-Policy': str(csp),
            'Referrer-Policy': 'strict-origin-when-cross-origin',
            'Strict-Transport-Security': jw(f'max-age={hsts_max_age};',
                                            'includeSubDomains;',
                                            'preload'),
            'X-Azul-Deployment': config.deployment_stage,
            'X-Content-Type-Options': 'nosniff',
            'X-Frame-Options': 'DENY',
            'X-XSS-Protection': '1; mode=block'
        }
        if cors:
            # So that client-side scripts like the Data Browser UI can access
            # Retry-After
            headers['Access-Control-Expose-Headers'] = '*'
        return headers

    def _standard_headers_middleware(self, event, get_response):
        """
        Add headers to the response
        """
        response = get_response(event)
        try:
            route = self.routes[event.path][event.method]
            cors = route.cors is not None
        except KeyError:
            route, cors = None, False
        # Add standard headers to the response without overwriting any headers
        # that might have been added already (e.g. Content-Security-Policy)
        for k, v in self.standard_headers(cors=cors).items():
            response.headers.setdefault(k, v)
        if self.is_running_locally or route is None:
            # Caching defeats the automatic reloading of application source code
            # by `chalice local`, which is useful, so we disable caching in that
            # case. We also don't want to cache a response to a request that
            # wasn't handled by a route.
            cache_control = 'no-store'
        else:
            cache_control = getattr(route.view_function, 'cache_control')
        response.headers['Cache-Control'] = cache_control
        return response

    def _retry_after(self, event, get_response):
        """
        Add a retry-after header to the response based on its type.
        """
        response = get_response(event)
        if response.status_code == 503:
            response.headers.setdefault('Retry-After', '30')
        # We return a 307 to indicate that the client should retry the request
        # when it failed due to an internal request to Terra timing out. We do
        # this instead of a 503 to avoid the Data Browser from displaying an
        # error, and avoid a CloudWatch alarm (5XX) from being raised. The
        # retry-after response header is given a value of zero since the client
        # already waited over five seconds for the request to time out.
        elif response.status_code == 307:
            response.headers.setdefault('Retry-After', '0')
            if event.query_params is None:
                args = None
            else:
                assert isinstance(event.query_params, MultiDict)
                args = {k: event.query_params.getlist(k) for k in event.query_params}
            url = furl(self.base_url, path=event.context['path'], args=args)
            assert 'Location' not in response.headers, response.headers
            response.headers['Location'] = str(url)
        return response

    def _http_cache_for(self, seconds: int):
        """
        The HTTP Cache-Control response header value that will cause the
        response to the current request to be cached for the given amount of
        time.
        """
        return f'public, max-age={seconds}, must-revalidate'

    HttpMethod = Literal['GET', 'POST', 'PUT', 'PATCH', 'HEAD', 'OPTIONS', 'DELETE']

    def route[C: Callable](self,
                           path: str | tuple[str, ...],
                           *,
                           methods: Sequence[HttpMethod] = ('GET',),
                           enabled: bool = True,
                           interactive: bool = True,
                           cache_control: str = 'no-store',
                           path_spec: JSON | None = None,
                           spec: JSON | None = None,
                           **kwargs
                           ) -> Callable[[C], C]:
        """
        Decorates a view handler function in a Chalice application.

        See https://chalice.readthedocs.io/en/latest/api.html#Chalice.route.

        :param path: See https://aws.github.io/chalice/api#Chalice.route

        :param methods: See https://aws.github.io/chalice/api#Chalice.route

        :param enabled: If False, do not route any requests to the decorated
                        view function. The application will behave as if the
                        view function wasn't decorated.

        :param interactive: If False, do not show the "Try it out" button in the
                            Swagger UI.

        :param cache_control: The value to set in the 'Cache-Control' response
                              header.

        :param path_spec: Corresponds to an OpenAPI Paths Object. See

                          https://github.com/OAI/OpenAPI-Specification/blob/main/versions/3.0.3.md#paths-object

                          If multiple `@app.route` invocations refer to the same
                          path (but with different HTTP methods), only specify
                          this argument for one of them, otherwise an
                          AssertionError will be raised.

        :param spec: Corresponds to an OpenAPI Operation Object. See

                     https://github.com/OAI/OpenAPI-Specification/blob/main/versions/3.0.3.md#operation-object

                     Even though this keyword argument has a default value, it
                     must be specified for every `@app.route` invocation. The
                     reason for the default is so that the signature of the
                     override is compatible with that of the overridden method,
                     a mypy requirement.

                     If the Operation Object declares an empty list of
                     security requirements (`'security': []`), the route
                     rejects every request that has an `Authorization` header
                     with a 400, without parsing that header. Note that this
                     is stricter than what that declaration means in OpenAPI,
                     namely that the route requires no credentials. Don't
                     declare it for a route that merely ignores credentials.
        """
        assert spec is not None, R("Argument 'spec' is required")
        if enabled:
            if isinstance(path, tuple):
                assert len(path) > 0, R('Empty path', path)
                assert all(len(e) > 0 for e in path), R('Empty path element', path)
                assert all('/' not in e for e in path), R('Invalid path element', path)
                path = '/' + '/'.join(path)
            if not interactive:
                assert bool(methods), R('Must list methods with interactive=False')
                self.non_interactive_routes.update((path, method) for method in methods)
            spec = deep_dict_merge(self.default_specs(), spec, override=True)
            if spec.get('security') == []:
                assert bool(methods), R("Must list methods with 'security': []")
                self._routes_rejecting_authorization.update((path, method) for method in methods)
            chalice_decorator = super().route(path, methods=methods, **kwargs)

            def decorator(view_func):
                view_func.cache_control = cache_control
                self._register_spec(path, methods, path_spec, spec)
                return chalice_decorator(view_func)

            return decorator
        else:
            return lambda view_func: view_func

    def spec(self) -> JSON:
        """
        Return the final OpenAPI spec, stripping out unused tags.

        Only call this method after all routes are registered.
        """
        used_tags = set(
            json_str(tag)
            for path in self._paths.values()
            for method in json_dict(path).values() if isinstance(method, dict)
            for tag in json_list(method.get('tags', []))
        )
        assert 'servers' not in self._specs, R("The 'servers' entry is computed")
        info = json_mapping(self._specs['info'])
        return {
            **self._specs,
            'info': {
                **info,
                'title': f'{json_str(info['title'])} ({self._effective_app_name})'
            },
            'paths': self._paths,
            'tags': [
                tag for tag in json_element_mappings(self._specs.get('tags', []))
                if tag['name'] in used_tags
            ],
            'servers': [{'url': str(self.base_url.add(path='/'))}]
        }

    @property
    def _effective_app_name(self) -> str:
        app_name = self.unqualified_app_name
        if self.base_url.netloc == config.api_lambda_domain(app_name):
            # If the page was requested via the canonical host name, use the
            # canonical app name, so that it matches. This branch is taken if a
            # stand-alone deployment is addressed through its only host name, or
            # when an instance in a blue-green deployment is addressed through
            # its own instance-specific host name.
            return self.app_name
        else:
            # In all other cases, use the alias app name. Most prominently,
            # this branch is taken when a live instance in a blue-green
            # deployment is addressed through the alias host name. This branch
            # is also taken during `make local`. Counter-intuitively, the alias
            # app name in a stand-alone deployment is the canonical one.
            return config.qualified_resource_name(app_name, stage=config.effective_stage)

    @property
    def self_url(self) -> mutable_furl:
        """
        The URL of the current request, including the path, but without query
        arguments. Callers can safely modify the returned `furl` instance.
        """
        request = self.current_request
        assert request is not None
        path = request.context['path']
        return self.base_url.add(path=path)

    @property
    def base_url(self) -> mutable_furl:
        """
        Returns the base URL of this application. Callers can safely modify the
        returned `furl` instance. The base URL may or may not have a path and
        callers should always append to it.
        """
        if self.current_request is None:
            # Invocation from outside the context of handling of a request, for
            # example, when `chalice local` loads the app module or during an
            # invocation via AWS StepFunctions
            self_url = config.lambda_endpoint(self.unqualified_app_name)
        elif isinstance(self.current_request, Request):
            try:
                scheme = self.current_request.headers['x-forwarded-proto']
            except KeyError:
                # Invocation via `chalice local` or tests
                from chalice.constants import (
                    DEFAULT_HANDLER_NAME,
                )
                lambda_context = self.lambda_context
                assert lambda_context is not None
                assert lambda_context.function_name == DEFAULT_HANDLER_NAME
                scheme = 'http'
            else:
                # Invocation via API Gateway
                pass
            self_url = mutable_furl(scheme=scheme,
                                    netloc=self.current_request.headers['host'])
        else:
            assert False, self.current_request
        return self_url

    @property
    def is_running_locally(self) -> bool:
        host = not_none(self.base_url.netloc).partition(':')[0]
        return host in ('localhost', '127.0.0.1')

    def _register_spec(self,
                       path: str,
                       methods: Iterable[str],
                       path_spec: JSON | None,
                       spec: JSON):
        """
        Add a route's specifications to the specification object.
        """
        paths = self._paths
        if path_spec is not None:
            assert path not in paths, R('Only specify path_spec once per route path')
            paths[path] = copy_json(path_spec)

        for method in methods:
            # OpenAPI requires HTTP method names be lower case
            method = method.lower()
            # This may override duplicate specs from path_specs
            path_methods = json_dict(paths.setdefault(path, {}))
            assert method not in path_methods, R(
                "Only specify 'spec' once per route path and method")
            path_methods[method] = copy_json(spec)

    def _authenticate(self) -> UnverifiedAuthentication | None:
        """
        Authenticate the current request, return None if it is unauthenticated,
        or raise a ChaliceViewError if it carries invalid authentication.
        """
        return None

    def __authenticate(self):
        request = not_none(self.current_request)
        if (request.path, request.method) not in self._routes_rejecting_authorization:
            auth = self._authenticate()
        elif 'Authorization' in request.headers:
            raise BadRequestError('This endpoint does not accept an Authorization header')
        else:
            auth = None
        attribute_name = 'authentication'
        setattr(self.current_request, attribute_name, auth)
        if auth is None:
            log.info('Did not authenticate request.')
        else:
            log.info('Authenticated request as %s', auth)

    def _log_request(self, request: Request) -> None:
        info = {
            'query': self._redact_query(request.query_params),
            'headers': self._redact_headers(request.headers)
        }
        info = json.dumps(info)
        log.info('Received %s request for %r, with %s.',
                 request.context['httpMethod'], request.context['path'], info)
        log.info(http_body_log_message('request', request.raw_body))

    def _log_response(self, response: Response) -> None:
        info = {
            'headers': self._redact_headers(response.headers)
        }
        info = json.dumps(info)
        log.info('Returning %i response with headers %s.',
                 response.status_code, info)
        log.info(http_body_log_message('response', response.body))

    @classmethod
    def _redact[T: (str, Sequence[str])](cls,
                                         value: T,
                                         redact: Callable[[str], str]
                                         ) -> T:
        if isinstance(value, str):
            return redact(value)
        else:
            return [cls._redact(v, redact) for v in value]

    @classmethod
    def _redact_query(cls, query: MultiDict | None) -> JSON | None:
        if query is None:
            return None
        else:
            return {
                name: cls._redact(values[0] if len(values) == 1 else values, redact)
                for name, values in ((name, query.getlist(name)) for name in query.keys())
            }

    @classmethod
    def _redact_headers(cls, headers: Mapping[str, str | Sequence[str]]) -> JSON:
        return {
            name: cls._redact(value, partial(redact_header, name))
            for name, value in headers.items()
        }

    absent = object()

    def _register_handler(self,
                          handler_type,
                          name,
                          user_handler,
                          wrapped_handler,
                          kwargs,
                          options=None):
        super()._register_handler(handler_type, name, user_handler,
                                  wrapped_handler, kwargs, options)
        # Our handlers reference the name of the corresponding Lambda function
        # which allows the handler to be the single source of truth when
        # configuring Terraform, etc. We store other parameters used to
        # configure the handler for the same reason.
        for attribute, new_value, is_additive in [
            ('name', name, False),
            ('queue', kwargs.get('queue', self.absent), False),
            ('path', kwargs.get('path', self.absent), True)
        ]:
            if new_value is not self.absent:
                try:
                    old_value = getattr(wrapped_handler, attribute)
                except AttributeError:
                    if is_additive:
                        new_value = [new_value]
                    setattr(wrapped_handler, attribute, new_value)
                else:
                    if is_additive:
                        old_value.append(new_value)
                    else:
                        assert old_value == new_value

    def load_static_resource(self, *path: str) -> str:
        for part in path:
            if os.sep in part:
                raise BadRequestError(part)
        try:
            return self.load_resource('static', *path)
        except FileNotFoundError as e:
            log.warning('Resource not found', exc_info=e)
            raise NotFoundError(path)

    def load_resource(self, *path: str) -> str:
        with open_resource(*path, package_root=self.package_root) as f:
            return f.read()

    @property
    def package_root(self) -> str:
        """
        The directory containing the app module, for passing to the functions
        in :mod:`azul.resources`
        """
        return os.path.dirname(self.app_module_path)

    @property
    def catalog(self) -> str:
        request = self.current_request
        # A request is only present when this Lambda function is invoked by API
        # Gateway (or a simulation like `make local`). Prominent examples of
        # when the request is absent are `chalice package` or when the Lambda
        # function is invoked via an event schedule.
        if request is not None:
            params = request.query_params
            if params is not None:
                try:
                    return params['catalog']
                except KeyError:
                    pass
        return config.default_catalog

    def swagger_resource(self, file_name: str) -> Response:
        body = self.load_static_resource('swagger', file_name)
        path = pathlib.Path(file_name)
        content_type = mimetypes.types_map[path.suffix]
        return Response(status_code=200,
                        headers={'Content-Type': content_type},
                        body=body)

    @attrs.frozen(kw_only=True)
    class HandlerDecorator(metaclass=ABCMeta):
        """
        A base class for decorators of handler functions.
        """

        #: The unqualified name of the app the handler is part of or None for an
        #: unbound decorator.
        app_name: str | None = attrs.field(default=None)

        #: The name of the handler, or None for the main handler, or for an
        #: unbound decorator.
        handler_name: str | None = attrs.field(default=None)

        def bind(self, app: Chalice, handler_name: str | None = None) -> Self:
            app_name, _ = config.unqualified_resource_name(app.app_name)
            return attrs.evolve(self, app_name=app_name, handler_name=handler_name)

        @property
        def tf_function_resource_name(self) -> str:
            assert self.app_name is not None, 'Unbound decorator'
            if self.handler_name is None:
                return self.app_name
            else:
                assert self.handler_name != ''
                return f'{self.app_name}_{self.handler_name}'

    # noinspection PyPep8Naming
    @attrs.frozen(kw_only=True)
    class metric_alarm(HandlerDecorator):
        """
        Use this decorator on a Chalice handler function to configure a metric
        alarm for the corresponding Lambda function. This decorator cannot be
        used to decorate view functions, i.e. functions also decorated with
        ``@app.route``.
        """
        #: The CloudWatch metric to configure the alarm for
        metric: LambdaMetric

        #: The number of failed or throttled lambda invocations that, when
        #: exceeded, will trigger the alarm.
        threshold: int

        #: The interval (in seconds) at which the alarm threshold is evaluated,
        #: ranging from 1 minute to 1 day. The default is 5 minutes.
        period: int

        def __call__(self, f):
            assert isinstance(f, EventSourceHandler), f
            try:
                metric_alarms = getattr(f, 'metric_alarms')
            except AttributeError:
                metric_alarms = []
                setattr(f, 'metric_alarms', metric_alarms)
            metric_alarms.append(self)
            return f

        @property
        def tf_resource_name(self) -> str:
            return f'{self.tf_function_resource_name}_{self.metric.name}'

    @property
    def event_source_handlers(self) -> dict[str, EventSourceHandler]:
        return {
            handler_name: handler
            for handler_name, handler in self.handler_map.items()
            if isinstance(handler, EventSourceHandler)
        }

    @property
    def metric_alarms(self) -> Iterator[metric_alarm]:
        for metric in LambdaMetric:
            # The api_handler lambda functions (indexer & service) aren't
            # included in the app_module's handler_map, so we account for those
            # first.
            for_errors = metric is LambdaMetric.errors
            alarm = self.metric_alarm(metric=metric,
                                      threshold=0,
                                      period=60 * 60 if for_errors else 5 * 60)
            yield alarm.bind(self)
        for handler_name, handler in self.event_source_handlers.items():
            try:
                metric_alarms = getattr(handler, 'metric_alarms')
            except AttributeError:
                metric_alarms = (
                    self.metric_alarm(metric=metric, threshold=0, period=5 * 60)
                    for metric in LambdaMetric
                )
            for metric_alarm in metric_alarms:
                yield metric_alarm.bind(self, handler_name)

    # noinspection PyPep8Naming
    @attrs.frozen
    class retry(HandlerDecorator):
        """
        Use this decorator to specify the number of times a Lambda invocation of
        the decorated event handler function should be retried. This decorator
        cannot be used to decorate view functions, i.e. functions also decorated
        with ``@app.route``.

        https://docs.aws.amazon.com/lambda/latest/dg/invocation-retries.html
        """
        num_retries: int

        def __call__(self, f):
            assert isinstance(f, EventSourceHandler), f
            setattr(f, 'retry', self)
            return f

    @property
    def retries(self) -> Iterator[retry]:
        for handler_name, handler in self.event_source_handlers.items():
            try:
                retry = getattr(handler, 'retry')
            except AttributeError:
                pass
            else:
                yield retry.bind(self, handler_name)

    @property
    def tf_function_resource_names(self) -> Iterator[str]:
        yield self.unqualified_app_name
        for handler_name in self.event_source_handlers:
            yield f'{self.unqualified_app_name}_{handler_name}'

    @cached_property
    def deployment_controller(self) -> DeploymentController:
        return DeploymentController(app=self)

    def default_routes(self):
        @self.route(
            '/',
            interactive=False,
            spec={
                'summary': 'Redirect to the Swagger UI for interactive use of this REST API',
                'tags': ['Auxiliary'],
                'responses': {
                    '301': {
                        'description': 'A redirect to the Swagger UI'
                    }
                }
            }
        )
        def swagger_redirect():
            headers: HeadersType = {
                'Location': str(self.base_url.set(path='swagger/index.html'))
            }
            return Response(status_code=301, body='', headers=headers)

        @self.route(
            '/swagger/index.html',
            interactive=False,
            cache_control=self._http_cache_for(24 * 60 * 60),
            cors=False,
            spec={
                'summary': 'The Swagger UI for interactive use of this REST API',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': 'The response body is an HTML page containing the Swagger UI'
                    }
                }
            }
        )
        def swagger_ui():
            return self.swagger_resource('index.html')

        @self.route(
            '/swagger/swagger-initializer.js',
            interactive=False,
            cache_control=self._http_cache_for(60),
            cors=True,
            spec={
                'summary': 'Used internally by the Swagger UI',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': 'The response body is JavaScript used internally by the Swagger UI'
                    }
                }
            }
        )
        def swagger_initializer():
            file_name = 'swagger-initializer.js.template.mustache'
            template = self.load_static_resource('swagger', file_name)
            base_url = self.base_url
            redirect_url = mutable_furl(base_url).add(path='swagger/oauth2-redirect.html')
            openapi_spec = mutable_furl(base_url).add(path='openapi.json')
            body = chevron.render(template, {
                'OPENAPI_SPEC': json.dumps(str(openapi_spec.path)),
                'OAUTH2_CLIENT_ID': json.dumps(config.google_oauth2_client_id),
                'OAUTH2_REDIRECT_URL': json.dumps(str(redirect_url)),
                'NON_INTERACTIVE_METHODS': json.dumps([
                    f'{path}/{method.lower()}'
                    for path, method in self.non_interactive_routes
                ])
            })
            headers: HeadersType = {'Content-Type': 'application/javascript'}
            return Response(status_code=200, body=body, headers=headers)

        @self.route(
            '/swagger/{file}',
            interactive=False,
            cache_control=self._http_cache_for(24 * 60 * 60),
            cors=True,
            spec={
                'summary': 'Static files needed for the Swagger UI',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': 'The response body is the contents of the requested file'
                    },
                    '404': {
                        'description': 'The requested file does not exist'
                    }
                }
            },
            path_spec={
                'parameters': [
                    params.path('file', str, description='The name of a static file to be returned')
                ]
            }
        )
        def swagger_resource(file):
            return self.swagger_resource(file)

        @self.route(
            '/openapi.json',
            methods=['GET'],
            cache_control=self._http_cache_for(60),
            cors=True,
            spec={
                'summary': 'Return OpenAPI specifications for this REST API',
                'description': fd('''
                                This endpoint returns the [OpenAPI specifications]'
                                (https://github.com/OAI/OpenAPI-Specification) for this REST
                                API. These are the specifications used to generate the page
                                you are visiting now.
                            '''),
                'responses': {
                    '200': {
                        'description': '200 response',
                        **responses.json_content(
                            schema.object(
                                openapi=str,
                                **{
                                    k: schema.object()
                                    for k in ('info', 'tags', 'servers', 'paths', 'components')
                                }
                            )
                        )
                    }
                },
                'tags': ['Auxiliary']
            }
        )
        def openapi():
            return Response(status_code=200,
                            headers={'content-type': 'application/json'},
                            body=self.spec())

        @self.route(
            '/version',
            methods=['GET'],
            cors=True,
            spec={
                'summary': 'Describe current version of this REST API',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': 'Version endpoint is reachable.',
                        **responses.json_content(
                            schema.object(
                                git=schema.object(
                                    commit=str,
                                    dirty=bool
                                )
                            )
                        )
                    }
                }
            }
        )
        def version():
            return {
                'git': config.git_status
            }

        @self.route(
            '/deployment',
            methods=['GET'],
            cors=True,
            spec={
                'summary': 'Describe the deployment that answered the request',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': fd('''
                            Deployment endpoint is reachable. The
                            `deployment_stage` property names the deployment
                            that answered the request. The `blue_green_mode`
                            property is `true` if that deployment is an instance
                            in blue-green mode, in which case the
                            `effective_stage` property names the alias of the
                            triad that the instance belongs to. Otherwise,
                            `effective_stage` is the same as `deployment_stage`.
                            The `live_instance` property names the live instance
                            of the triad, and is `null` if no instance has been
                            made live yet, or if `blue_green_mode` is `false`.
                            The `other_instance` property is the state of the
                            instance that isn't live, `standby` if it is fully
                            provisioned, or `resting` if its OpenSearch domain
                            doesn't exist, and is `null` whenever
                            `live_instance` is.
                        '''),
                        **responses.json_content(
                            schema.object(
                                deployment_stage=str,
                                blue_green_mode=bool,
                                effective_stage=str,
                                live_instance=schema.nullable(str),
                                other_instance=schema.nullable(schema.enum('resting', 'standby'))
                            )
                        )
                    }
                }
            }
        )
        def deployment():
            return self.deployment_controller.deployment()

        @self.route(
            '/robots.txt',
            methods=['GET'],
            cors=True,
            spec={
                'summary': 'Robots Exclusion Protocol',
                'tags': ['Auxiliary'],
                'responses': {
                    '200': {
                        'description': fd('''
                            The robots.txt resource according to
                            [RFC9309](https://datatracker.ietf.org/doc/html/rfc9309)
                        '''),
                    }
                }
            }
        )
        def robots_txt():
            body = '\n'.join(f'{k}: {v}' for k, v in [
                ('User-agent', '*'),
                ('Disallow', '/'),
                # Keep consistent with regex in scope-down statement for the
                # bot control rule set in api_gateway.tf.json.template.py
                ('Allow', '/$'),
                ('Allow', '/swagger/')
            ])
            headers: HeadersType = {'Content-Type': 'text/plain'}
            return Response(status_code=200, headers=headers, body=body)

        return locals()

    def default_specs(self):
        retry_after = fd('''
            Clients should wait the number of seconds specified in the
            Retry-After response header and then retry the request.
        ''')
        do_not_retry = fd('''
            It is unlikely that a retry will be successful until the problem is
            resolved by an operator.
        ''')
        return {
            'responses': {
                '400': {
                    'description': 'Bad request. The request was rejected due '
                                   'to malformed parameters. It must not be '
                                   'retried without modification.'
                },
                '429': {
                    'description': 'Too many requests. ' + retry_after
                },
                '500': {
                    'description': 'Internal application error. ' + do_not_retry
                },
                '502': {
                    'description': 'Bad gateway. The frontend server received '
                                   'an invalid response from the backend '
                                   'server. ' + do_not_retry
                },
                '503': {
                    'description': 'Service unavailable. ' + retry_after
                },
                '504': {
                    'description': 'Gateway timeout. The frontend server did '
                                   'not receive a timely response from the '
                                   'backend server. ' + do_not_retry
                }
            }
        }


@attrs.frozen(kw_only=True)
class Controller:
    app: AzulChaliceApp

    #: Whether the endpoints handled by this controller accept an API token
    #: (APIT) as the credentials of the requesting user.
    #:
    accepts_api_token: ClassVar[bool] = False

    @property
    def lambda_context(self) -> LambdaContext:
        return not_none(self.app.lambda_context)

    @property
    def current_request(self) -> Request:
        return not_none(self.app.current_request)

    def _authentication(self) -> UnverifiedAuthentication | None:
        authentication = getattr(self.current_request, 'authentication', None)
        if authentication is not None:
            assert isinstance(authentication, UnverifiedAuthentication)
            if (
                isinstance(authentication, UnverifiedAPITokenAuthentication)
                and not self.accepts_api_token
            ):
                raise APITokensNotSupportedError
        return authentication

    def _query_params(self, request: Request) -> MultiDict:
        params = request.query_params
        if params is None:
            params = MultiDict({})
            request.query_params = params
        return params

    def _request_content_type(self) -> tuple[str, str]:
        header_name = 'content-type'
        content_type = self.current_request.headers.get(header_name, '')
        content_type, options = parse_header(header_name, content_type)
        charset = options.get('charset', 'utf8')
        return content_type, charset


def cache_per_catalog[C: Controller, **P, R](f: Callable[Concatenate[C, P], R]
                                             ) -> Callable[Concatenate[C, P], R]:
    """
    Same as :func:`functools.cache`, but for a method of a controller, with the
    catalog of the current request as an additional, implicit part of the cache
    key. The method can therefore derive its return value from that catalog
    without taking it as an argument. As with :func:`functools.cache`, the
    arguments must be hashable.

    >>> from itertools import count
    >>> from types import SimpleNamespace

    A cached method that returns the current catalog, its argument and the
    number of prior invocations:

    >>> i = count()
    >>> class C:
    ...     app = SimpleNamespace(catalog='a')
    ...     @cache_per_catalog
    ...     def f(self, n):
    ...         return self.app.catalog, n, next(i)

    >>> c = C()
    >>> list(map(c.f, [0, 1, 0, 1]))
    [('a', 0, 0), ('a', 1, 1), ('a', 0, 0), ('a', 1, 1)]

    A different catalog gets its own set of return values …

    >>> c.app.catalog = 'b'
    >>> list(map(c.f, [0, 1]))
    [('b', 0, 2), ('b', 1, 3)]

    … leaving those cached for the first one intact:

    >>> c.app.catalog = 'a'
    >>> c.f(0)
    ('a', 0, 0)
    """

    @cache
    def caller(self: C, catalog_: str, *args: P.args, **kwargs: P.kwargs) -> R:
        return f(self, *args, **kwargs)

    @wraps(f)
    def wrapper(self: C, *args: P.args, **kwargs: P.kwargs) -> R:
        # The cache requires every argument to be hashable, a constraint that
        # can't be placed on a ParamSpec. An unhashable argument makes the
        # cache raise a TypeError before the method is invoked, just as it
        # would if the method were decorated with functools.cache directly.
        return caller(self, self.app.catalog, *args, **kwargs)  # type: ignore[arg-type]

    return wrapper


class DeploymentController(Controller):

    @cached_property
    def _service(self) -> DeploymentService:
        return DeploymentService()

    def deployment(self) -> JSON:
        return {
            'deployment_stage': config.deployment_stage,
            'blue_green_mode': config.deployment.blue_green_mode,
            'effective_stage': config.effective_stage,
            'live_instance': self._service.live_instance,
            'other_instance': self._service.other_instance_state
        }
