from collections import (
    ChainMap,
)
from collections.abc import (
    Mapping,
    MutableMapping,
    Sequence,
    Set,
)
from enum import (
    Enum,
)
from itertools import (
    chain,
)
import json
import logging as _logging  # collides with azul.logging
import os
from pathlib import (
    Path,
)
import re
import shlex
from typing import (
    ClassVar,
    NotRequired,
    Self,
    TypedDict,
)

from attrs import (
    evolve,
    field,
    frozen,
)
from more_itertools import (
    first,
    one,
)

from azul.lib import (
    R,
    cached_property,
    mutable_furl,
)
from azul.lib.collections import (
    atuple,
)
from azul.lib.functions import (
    iif,
)
from azul.lib.objects import (
    Sentinel,
)
from azul.lib.strings import (
    format_and_dedent,
)
from azul.lib.types import (
    JSON,
    LambdaContext,
    MutableJSON,
    json_bool,
    json_int,
    json_mapping,
    json_str,
    optional,
)
from azul.resources import (
    NotInLambdaContextException,
    open_resource,
)
from azul.vendored.frozendict import (
    frozendict,
)

log = _logging.getLogger(__name__)

Netloc = tuple[str, int]

CatalogName = str


class Config:
    """
    See `environment` for documentation of these settings.
    """

    def __init__(self, environ: MutableMapping[str, str] | None = None):
        if environ is None:
            environ = ChainMap(os.environ, self._outsourced_environ)
        self.environ = environ

    @property
    def billing(self):
        return self.environ['AZUL_BILLING']

    @property
    def owner(self):
        return self.environ['AZUL_OWNER']

    @property
    def aws_support_roles(self) -> list[str]:
        variable = 'azul_aws_support_roles'
        roles = json.loads(self.environ[variable])
        assert isinstance(roles, list), R(
            f'{variable} must be a list', roles)
        assert all(isinstance(role, str) for role in roles), R(
            f'{variable} must contain only strings', roles)
        return roles

    def _boolean(self, value: str) -> bool:
        if value == '0':
            return False
        elif value == '1':
            return True
        else:
            raise ValueError('Expected "0" or "1"', value)

    @property
    def debug(self) -> int:
        debug = int(self.environ['AZUL_DEBUG'])
        self._validate_debug(debug)
        return debug

    @debug.setter
    def debug(self, debug: int):
        self._validate_debug(debug)
        self.environ['AZUL_DEBUG'] = str(debug)

    def _validate_debug(self, debug):
        assert debug in (0, 1, 2, 3), R('AZUL_DEBUG must be either 0, 1, 2 or 3')

    _opensearch_endpoint_env_name = 'AZUL_OPENSEARCH_ENDPOINT'

    @property
    def opensearch_endpoint(self) -> Netloc | None:
        try:
            endpoint = self.environ[self._opensearch_endpoint_env_name]
        except KeyError:
            return None
        else:
            host, _, port = endpoint.partition(':')
            return host, int(port)

    def opensearch_endpoint_env(self,
                                *,
                                endpoint: Netloc | str,
                                instance_count: int | str,
                                ) -> Mapping[str, str]:
        if isinstance(endpoint, tuple):
            host, port = endpoint
            assert isinstance(host, str), host
            assert isinstance(port, int), port
            endpoint = f'{host}:{port}'
        elif isinstance(endpoint, str):
            pass
        else:
            assert False, endpoint
        return {
            self._opensearch_endpoint_env_name: endpoint,
            self._opensearch_instance_count_env_name: str(instance_count)
        }

    @property
    def aws_account_id(self) -> str:
        return self.environ['AZUL_AWS_ACCOUNT_ID']

    @property
    def project_root(self) -> str:
        return self.environ['project_root']

    @property
    def opensearch_domain(self) -> str:
        return self.environ['AZUL_OPENSEARCH_DOMAIN']

    @property
    def share_opensearch_domain(self) -> bool:
        return self._boolean(self.environ['AZUL_SHARE_OPENSEARCH_DOMAIN'])

    def qualified_bucket_name(self,
                              *,
                              account_name: str,
                              region_name: str,
                              bucket_name: str,
                              deployment_name: str | None = None
                              ) -> str:
        # Allow wildcard for use in ARN patterns
        if bucket_name != '*':
            self._validate_term(bucket_name, name='bucket_name')
        components = ['edu', 'ucsc', 'gi', account_name, bucket_name]
        if deployment_name is not None:
            self.validate_deployment_name(deployment_name)
            components.append(deployment_name)
        return '-'.join(components) + '.' + region_name

    aws_config_term = 'awsconfig'

    logs_term = 'logs'

    shared_term = 'shared'

    storage_term = 'storage'

    mirror_term = 'mirror'

    ma_mirror_term = 'mamirror'

    current = Sentinel()

    def alb_access_log_path_prefix(self,
                                   *component: str,
                                   deployment: str | None | Sentinel = current,
                                   ) -> str:
        """
        :param deployment: Which deployment name to use in the path. Omit this
                           parameter to use the current deployment. Pass `None`
                           to omit the deployment name from the path.

        :param component: Other component names to append at the end of the path
        """
        return self._log_path_prefix(['alb', 'access'], deployment, *component)

    def s3_access_log_path_prefix(self,
                                  *component: str,
                                  deployment: str | None | Sentinel = current,
                                  ) -> str:
        """
        :param deployment: Which deployment name to use in the path. Omit this
                           parameter to use the current deployment. Pass `None`
                           to omit the deployment name from the path.

        :param component: Other component names to append at the end of the path
        """
        return self._log_path_prefix(['s3', 'access'], deployment, *component)

    def _log_path_prefix(self,
                         prefix: list[str],
                         deployment: str | None | Sentinel,
                         *component: str,
                         ):
        if self.current.is_(deployment):
            deployment = self.deployment_stage
        return '/'.join([*prefix, *atuple(deployment), *component])

    #: Number of days before a manifest will be deleted from the storage bucket
    manifest_expiration = 7

    #: Minimum duration (in seconds) before a manifest in the storage bucket
    #: is considered too close to expiration for use
    manifest_expiration_margin = 60 * 15

    @frozen(kw_only=True, slots=False)
    class KMSKey:
        #: The Config instance that owns this key
        config: Config
        #: The Terraform resource name and alias suffix for this key
        name: str
        #: The AWS KMS key usage, e.g. 'SIGN_VERIFY' or 'GENERATE_VERIFY_MAC'
        usage: str
        #: The AWS KMS key spec, e.g. 'RSA_2048' or 'HMAC_256'
        spec: str
        #: Whether this key is used in conjunction with user state
        user_state: bool = False

        @cached_property
        def alias(self) -> str:
            # For a blue-green deployment, user state is shared by all instances
            # in that deployment. The alias of a KMS key that affects user state
            # therefore needs to reside in the alias stage. Note that the use of
            # the term *alias* for both KMS keys and stages is coincidental.
            stage = self.config.effective_stage if self.user_state else None
            return 'alias/' + self.config.qualified_resource_name(self.name, stage=stage)

    @cached_property
    def manifest_kms_key(self) -> KMSKey:
        return self.KMSKey(config=self,
                           name='manifest',
                           usage='GENERATE_VERIFY_MAC',
                           spec='HMAC_256')

    @cached_property
    def apit_kms_key(self) -> KMSKey:
        # We used to refer to API tokens as personal access tokens (APATs). To
        # avoid migration hassles, we'll keep using the old name for the KMS key
        # and its alias.
        return self.KMSKey(config=self,
                           name='apat',
                           usage='SIGN_VERIFY',
                           spec='ECC_NIST_P256',
                           user_state=True)

    @cached_property
    def kms_keys(self) -> tuple[KMSKey, ...]:
        return self.manifest_kms_key, self.apit_kms_key

    audit_log_retention_days = 365

    @property
    def opensearch_timeout(self) -> int:
        return int(self.environ['AZUL_OPENSEARCH_TIMEOUT'])

    @property
    def data_browser_domain(self) -> str:
        return self.browser_sites['browser']['domain']

    @property
    def dss_endpoint(self) -> str | None:
        catalog = self.default_catalog
        if self.is_dss_enabled(catalog):
            dss_source = one(self.sources(catalog))
            from azul.source import (
                SimpleSourceSpec,
            )
            return SimpleSourceSpec.parse(dss_source).name
        else:
            return None

    def sources(self, catalog: CatalogName) -> Mapping[str, JSON]:
        return self.catalogs[catalog].sources

    @property
    def tdr_allowed_source_locations(self) -> Set[str]:
        return frozenset(json.loads(self.environ['AZUL_TDR_ALLOWED_SOURCE_LOCATIONS']))

    @property
    def tdr_source_location(self) -> str:
        location = self.environ['AZUL_TDR_SOURCE_LOCATION']
        allowed_locations = self.tdr_allowed_source_locations
        assert location in allowed_locations, R(
            f'{location!r} is not one of {allowed_locations!r}')
        return location

    @property
    def tdr_service_url(self) -> mutable_furl:
        return mutable_furl(self.environ['AZUL_TDR_SERVICE_URL'])

    @property
    def sam_service_url(self) -> mutable_furl:
        return mutable_furl(self.environ['AZUL_SAM_SERVICE_URL'])

    @property
    def duos_service_url(self) -> mutable_furl | None:
        url = self.environ.get('AZUL_DUOS_SERVICE_URL')
        return None if url is None else mutable_furl(url)

    @property
    def terra_service_url(self) -> mutable_furl:
        return mutable_furl(self.environ['AZUL_TERRA_SERVICE_URL'])

    @property
    def ecm_service_url(self) -> mutable_furl:
        return mutable_furl(self.environ['azul_ecm_service_url'])

    @property
    def tdr_requester_pays_project(self) -> str | None:
        return self.environ.get('AZUL_TDR_REQUESTER_PAYS_PROJECT')

    @property
    def dss_query_prefix(self) -> str:
        return self.environ.get('AZUL_DSS_QUERY_PREFIX', '')

    # Remove once https://github.com/HumanCellAtlas/data-store/issues/1837 is resolved

    def dss_deployment_stage(self, dss_endpoint: str) -> str:
        """
        >>> config.dss_deployment_stage('https://dss.staging.data.humancellatlas.org/v1')
        'staging'
        >>> config.dss_deployment_stage('https://dss.data.humancellatlas.org/v1')
        'prod'
        """
        from urllib.parse import (
            urlparse,
        )
        user, _, domain = urlparse(dss_endpoint).netloc.rpartition('@')
        domain = domain.split('.')
        assert domain[-3:] == ['data', 'humancellatlas', 'org'], R(
            'Unexpected parent domain', domain)
        assert domain[0] == 'dss', R(
            'Unexpected domain', domain)
        stage = domain[1:-3]
        assert len(stage) < 2
        return 'prod' if stage == [] else stage[0]

    @property
    def dss_direct_access(self) -> bool:
        return self._boolean(self.environ['AZUL_DSS_DIRECT_ACCESS'])

    def dss_direct_access_role(self,
                               lambda_name: str,
                               stage: str | None = None
                               ) -> str | None:
        key = 'AZUL_DSS_DIRECT_ACCESS_ROLE'
        try:
            role_arn = self.environ[key]
        except KeyError:
            return None
        else:
            arn, partition, service, region, account_id, resource = role_arn.split(':')
            assert arn == 'arn', R('Invalid ARN', arn)
            assert partition == 'aws', R('Invalid partition in ARN', partition)
            assert service == 'iam', R('Invalid service in ARN', service)
            assert region == '', R('Invalid region in ARN', service)
            assert account_id != '', R('Invalid account ID in ARN', account_id)
            resource_type, resource_id = resource.split('/')
            assert resource_type == 'role', R('Invalid resource type in ARN', resource_type)
            try:
                lambda_name_template, default_stage = self.unqualified_resource_name(resource_id)
                assert lambda_name_template == '*', R('Invalid template', lambda_name_template)
                if stage is None:
                    stage = default_stage
                role_name = self.qualified_resource_name(lambda_name, stage=stage)
                return f'arn:aws:iam::{account_id}:role/{role_name}'
            except AssertionError as e:
                if R.caused(e):
                    # If we fail to parse the role name, we can't parameterize it
                    # and must return the ARN verbatim.
                    return role_arn
                else:
                    raise

    @property
    def num_dss_workers(self) -> int:
        return int(self.environ['AZUL_DSS_WORKERS'])

    @property
    def num_tdr_workers(self) -> int:
        return int(self.environ['AZUL_TDR_WORKERS'])

    @property
    def external_lambda_role_assumptors(self) -> dict[str, list[str]]:
        try:
            accounts = self.environ['AZUL_EXTERNAL_LAMBDA_ROLE_ASSUMPTORS']
        except KeyError:
            return {}
        else:
            return self._parse_principals(accounts)

    def _parse_principals(self, accounts) -> dict[str, list[str]]:
        # noinspection PyProtectedMember
        """
        >>> from azul import config

        >>> config._parse_principals('123,foo*')
        {'123': ['foo*']}

        >>> config._parse_principals('123, foo*: 456,bar ,fubaz')
        {'123': ['foo*'], '456': ['bar', 'fubaz']}

        >>> config._parse_principals('')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', '')

        >>> config._parse_principals(' ')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', ' ')

        >>> config._parse_principals(':')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', '')

        >>> config._parse_principals(',')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', ',')

        >>> config._parse_principals(',:')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', ',')

        >>> config._parse_principals('123')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', '123')

        >>> config._parse_principals('123:')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', '123')

        >>> config._parse_principals('123 ,:')
        Traceback (most recent call last):
        ...
        AssertionError: R('An account ID and at least one role must be specified', '123 ,')
        """
        result = {}
        for account in accounts.split(':'):
            account_id, *roles = map(str.strip, account.split(','))
            assert bool(account_id) and bool(roles) and all(roles), R(
                'An account ID and at least one role must be specified', account)
            result[account_id] = roles
        return result

    @property
    def resource_prefix(self):
        prefix = self.environ['AZUL_RESOURCE_PREFIX']
        self.validate_prefix(prefix)
        return prefix

    def qualified_resource_name(self, resource_name, suffix='', stage=None):
        self._validate_term(resource_name)
        if stage is None:
            stage = self.deployment_stage
        return f'{self.resource_prefix}-{resource_name}-{stage}{suffix}'

    # FIXME: Eliminate hard-coded separator
    #        https://github.com/databiosphere/azul/issues/2964
    resource_name_separator = '-'

    def unqualified_resource_name(self,
                                  qualified_name: str,
                                  suffix: str = ''
                                  ) -> tuple[str, str]:
        """
        Extract the unqualified resource name, deployment name and suffix from
        given qualified resource name, assuming that the qualified resource name
        has no suffix (the default) or the given suffix.

        >>> f = config.unqualified_resource_name
        >>> f('azul-foo-dev')
        ('foo', 'dev')

        >>> f('foo-bar-dev')
        Traceback (most recent call last):
            ...
        AssertionError: R("Expected prefix 'azul'", 'foo', 'foo-bar-dev')

        >>> f('azul-foo')  # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
            ...
        AssertionError: \
            R('Expected 3 name components', \
            ['azul', 'foo'], \
            'azul-foo')

        >>> f('azul-object_versions-dev')
        ('object_versions', 'dev')

        >>> f('azul-object-versions-dev')  # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
            ...
        AssertionError:
            R('Expected 3 name components', \
            ['azul', 'object', 'versions', 'dev'], \
            'azul-object-versions-dev')

        >>> f('azul-tallies_retry-dev0.fifo')  # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
            ...
        AssertionError: \
            R('Invalid deployment name', \
            'dev0.fifo', \
            'azul-tallies_retry-dev0.fifo')

        >>> f('azul-tallies_retry-dev0.fifo', suffix='.fifo')
        ('tallies_retry', 'dev0')

        >>> f('azul-tallies_retry-dev0', suffix='.fifo')
        Traceback (most recent call last):
            ...
        AssertionError: R("Expected suffix '.fifo'", 'azul-tallies_retry-dev0')
        """
        # We could implement this using unqualified_resource_name_and_suffix
        # and that would be equivalent semantically but the error messages would
        # be less obvious.
        assert qualified_name.endswith(suffix), R(
            f'Expected suffix {suffix!r}', qualified_name)
        if suffix:
            qualified_name = qualified_name[:-len(suffix)]
        components = qualified_name.split(self.resource_name_separator)
        num_components = 3
        assert len(components) == num_components, R(
            f'Expected {num_components!r} name components', components, qualified_name)
        prefix, resource_name, deployment_stage = components
        assert prefix == self.resource_prefix, R(
            f'Expected prefix {self.resource_prefix!r}', prefix, qualified_name)
        assert self._is_valid_qualifier(deployment_stage), R(
            'Invalid deployment name', deployment_stage, qualified_name)
        assert self._is_valid_term(resource_name), R(
            'Invalid resource name', resource_name, qualified_name)
        return resource_name, deployment_stage

    def unqualified_resource_name_and_suffix(self,
                                             qualified_name: str
                                             ) -> tuple[str, str, str]:
        """
        Extract the unqualified resource name, deployment name and suffix from
        the given qualified resource name.

        >>> f = config.unqualified_resource_name_and_suffix
        >>> f('azul-foo-dev')
        ('foo', 'dev', '')

        >>> f('foo-bar-dev')  # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
            ...
        AssertionError: R("Expected prefix 'azul'", 'foo', 'foo-bar-dev')

        >>> f('azul-foo')  # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
            ...
        AssertionError: R('Expected 3 name components', \
            ['azul', 'foo'], \
            'azul-foo')

        >>> f('azul-object_versions-dev')
        ('object_versions', 'dev', '')

        This syntax is ambiguous. It would be better to flag this as an invalid
        resource name (`object-versions`) but that would require knowing that
        `versions` isn't a deployment name.

        >>> f('azul-object-versions-dev')
        ('object', 'versions', '-dev')

        >>> f('azul-tallies_retry-dev0.fifo')
        ('tallies_retry', 'dev0', '.fifo')

        >>> f('azul-tallies_retry-dev0')
        ('tallies_retry', 'dev0', '')

        >>> f('azul-0foo-dev')
        Traceback (most recent call last):
            ...
        AssertionError: R('Invalid resource name', '0foo')

        >>> f('azul-tallies_retry-0dev.fifo')
        Traceback (most recent call last):
            ...
        AssertionError: R('Invalid deployment name', '0dev.fifo')
        """
        num_components = 3
        components = qualified_name.split(self.resource_name_separator,
                                          maxsplit=num_components - 1)
        assert len(components) == num_components, R(
            f'Expected {num_components!r} name components',
            components, qualified_name)
        prefix, resource_name, deployment_stage = components
        assert prefix == self.resource_prefix, R(
            f'Expected prefix {self.resource_prefix!r}',
            prefix, qualified_name)
        assert self._is_valid_term(resource_name), R(
            'Invalid resource name', resource_name)
        match = self.qualifier_re.match(deployment_stage)
        assert match is not None, R('Invalid deployment name', deployment_stage)
        index = match.end()
        deployment_stage, suffix = deployment_stage[0:index], deployment_stage[index:]
        assert self._is_valid_term(deployment_stage), qualified_name
        return resource_name, deployment_stage, suffix

    def subdomain(self, lambda_name):
        return self.environ['AZUL_SUBDOMAIN_TEMPLATE'].replace('*', lambda_name)

    def api_lambda_domain(self, lambda_name: str) -> str:
        return self.subdomain(lambda_name) + '.' + self.domain_name

    @property
    def drs_domain(self):
        return self.environ['AZUL_DRS_DOMAIN_NAME']

    def api_lambda_domain_aliases(self, lambda_name):
        """
        Additional alias domain names for the given API lambda
        """
        return [self.drs_domain] if lambda_name == 'service' and self.drs_domain else []

    def lambda_endpoint(self, lambda_name: str) -> mutable_furl:
        return mutable_furl(scheme='https', netloc=self.api_lambda_domain(lambda_name))

    @property
    def indexer_endpoint(self) -> mutable_furl:
        return self.lambda_endpoint('indexer')

    @property
    def service_endpoint(self) -> mutable_furl:
        return self.lambda_endpoint('service')

    @property
    def drs_endpoint(self) -> mutable_furl:
        if self.drs_domain:
            return mutable_furl(scheme='https', netloc=self.drs_domain)
        else:
            return self.service_endpoint

    def app_names(self) -> list[str]:
        return ['indexer', 'service']

    @property
    def indexer_name(self) -> str:
        return self.indexer_function_name()

    @property
    def service_name(self) -> str:
        return self.service_function_name()

    def indexer_function_name(self, handler_name: str | None = None):
        return self._function_name('indexer', handler_name)

    def service_function_name(self, handler_name: str | None = None):
        return self._function_name('service', handler_name)

    def _function_name(self, app_name: str, handler_name: str | None):
        if handler_name is None:
            return self.qualified_resource_name(app_name)
        else:
            # FIXME: Eliminate hardcoded separator
            #        https://github.com/databiosphere/azul/issues/2964
            return self.qualified_resource_name(app_name, suffix='-' + handler_name)

    active_function_alias_name = 'active'

    qualifier_re = re.compile(r'[a-z][a-z0-9]{1,16}')

    @classmethod
    def validate_prefix(cls, prefix):
        assert cls._is_valid_qualifier(prefix), R(
            f'Prefix {prefix!r} is too short, '
            f'too long or contains invalid characters.')

    @classmethod
    def validate_deployment_name(cls, deployment_name):
        assert cls._is_valid_qualifier(deployment_name), R(
            f'Deployment name {deployment_name!r} is too short, '
            f'too long or contains invalid characters.')

    @classmethod
    def _is_valid_qualifier(cls, deployment_name: str) -> bool:
        return cls.qualifier_re.fullmatch(deployment_name) is not None

    @property
    def deployment_stage(self) -> str:
        """
        The name of the current deployment.
        """
        deployment_name = self.environ['AZUL_DEPLOYMENT_STAGE']
        self.validate_deployment_name(deployment_name)
        return deployment_name

    @property
    def blue_green_mode(self) -> bool:
        """
        ``True`` if the current deployment is configured to be in blue-green
        mode. Not available in a Lambda function, use
        ``config.deployment.blue_green_mode`` there.
        """
        return self._boolean(self.environ['azul_blue_green_mode'])

    @property
    def effective_stage(self) -> str:
        """
        The deployment stage for stand-alone deployments, or the alias stage for
        blue-green deployments.
        """
        alias = self.deployment.alias
        return self.deployment_stage if alias is None else alias.name

    @property
    def live_instance_parameter(self) -> str:
        """
        The name of the SSM parameter that records which instance of the
        current deployment is live, as the number of that instance. The
        current deployment must be in blue-green mode, either as the alias or
        as one of its instances. See docs/blue-green-mode.md.
        """
        assert self.deployment.alias is not None, R(
            'Not in blue-green mode', self.deployment_stage)
        return self.live_instance_parameter_for(self.effective_stage)

    def live_instance_parameter_for(self, alias: str) -> str:
        """
        The name of the SSM parameter that records which instance of the
        deployment in blue-green mode with the given alias is live. In an IAM
        policy, the alias may be a wildcard.

        >>> config.live_instance_parameter_for('anvilprod')
        '/azul/anvilprod/live'
        """
        return f'/azul/{alias}/live'

    @property
    def instance_opensearch_domains(self) -> dict[int, str]:
        """
        The names of the OpenSearch domains of the two instances of the triad
        that the current deployment belongs to, by the number of the instance.
        The current deployment must be in blue-green mode, either as the alias
        or as one of its instances. See docs/blue-green-mode.md.
        """
        alias = self.deployment.alias
        assert alias is not None, R(
            'Not in blue-green mode', self.deployment_stage)
        domain, stage = self.opensearch_domain, self.deployment_stage
        assert domain.endswith(stage), R(
            'The name of the OpenSearch domain must end in that of the deployment',
            domain, stage)
        prefix = domain.removesuffix(stage)
        return {number: prefix + alias.name + str(number) for number in (1, 2)}

    @cached_property
    def main_deployment_stage(self) -> str:
        """
        The name of the main deployment the current deployment is collocated
        with. If the current deployment is a main deployment, the return value
        is the name of the current deployment.
        """
        name = self.aws_account_name
        group, project, stage = name.split('-')
        # Some unit tests use `test`
        assert group in ('platform', 'test'), name
        prefix = '' if project == 'hca' else project
        return prefix + stage

    @property
    def deployment_incarnation(self) -> str:
        return self.environ['AZUL_DEPLOYMENT_INCARNATION']

    @property
    def region(self) -> str:
        return self.environ['AWS_DEFAULT_REGION']

    @property
    def enable_monitoring(self) -> bool:
        return self._boolean(self.environ['AZUL_ENABLE_MONITORING'])

    @property
    def disable_monitoring(self) -> bool:
        return not self.enable_monitoring

    @property
    def enable_log_forwarding(self) -> bool:
        # The main deployment in a given account is responsible for forwarding
        # logs from every deployment in that account. We expect this to be more
        # efficient than having one forwarder per deployment because logs are
        # delivered very frequently so each log forwarder Lambda will be
        # constantly active. In blue-green mode, both instances of the main
        # deployment forward the logs, the one deployed most recently receiving
        # them (see docs/blue-green-mode.md).
        return self.effective_stage == self.main_deployment_stage

    @property
    def enable_verbatim_relations(self) -> bool:
        return self._boolean(self.environ['AZUL_ENABLE_VERBATIM_RELATIONS'])

    @property
    def opensearch_instance_type(self) -> str:
        return self.environ['AZUL_OPENSEARCH_INSTANCE_TYPE']

    _opensearch_instance_count_env_name = 'AZUL_OPENSEARCH_INSTANCE_COUNT'

    @property
    def opensearch_instance_count(self) -> int:
        return int(self.environ[self._opensearch_instance_count_env_name])

    @property
    def opensearch_volume_size(self) -> int:
        return int(self.environ['AZUL_OPENSEARCH_VOLUME_SIZE'])

    @property
    def enable_replicas(self) -> bool:
        return self._boolean(self.environ['AZUL_ENABLE_REPLICAS'])

    @property
    def replica_conflict_limit(self) -> int:
        return int(self.environ['AZUL_REPLICA_CONFLICT_LIMIT'])

    @property
    def anvil_huge_table_threshold(self) -> int:
        return int(self.environ['AZUL_ANVIL_HUGE_TABLE_THRESHOLD'])

    @property
    def allow_overflow(self) -> bool:
        return self._boolean(self.environ['AZUL_ALLOW_OVERFLOW'])

    # Because this property is relatively expensive to produce and frequently
    # used we are applying aggressive caching here, knowing very well that
    # this eliminates the option to reconfigure the running process by
    # manipulating os.environ['AZUL_CATALOGS'].
    #
    # It also means that mocking/patching would need to be done on this property
    # and that the mocked property would be inconsistent with the environment
    # variable. We feel that the performance gain is worth these concessions.

    @frozen(kw_only=True, slots=False)
    class Catalog:
        """
        >>> plugins = dict(metadata=dict(name='hca'), repository=dict(name='tdr_hca'))
        >>> kwargs = dict(atlas='hca', plugins=plugins, sources={})
        >>> c = Config.Catalog.from_json

        >>> c(name='dcp', spec=dict(internal=False, **kwargs))
        ... # doctest: +NORMALIZE_WHITESPACE
        Config.Catalog(name='dcp',
                       atlas='hca',
                       internal=False,
                       mirror_limit=None,
                       plugins={'metadata': Config.Catalog.Plugin(name='hca'),
                                'repository': Config.Catalog.Plugin(name='tdr_hca')},
                       sources={})

        >>> c(name='dcp-it', spec=dict(internal=True, **kwargs)).is_integration_test_catalog
        True

        >>> c(name='foo-bar', spec=dict(internal=False, **kwargs)).name
        'foo-bar'

        >>> c(name='foo-bar-it', spec=dict(internal=True, **kwargs)).name
        'foo-bar-it'

        >>> c(name='a' * 61 + '-it', spec=dict(internal=True, **kwargs)).is_integration_test_catalog
        True

        >>> c(name='a' * 62 + '-it', spec=dict(internal=True, **kwargs))
        ... # doctest: +NORMALIZE_WHITESPACE
        Traceback (most recent call last):
        ...
        AssertionError: R('Catalog name is invalid',
                          'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-it')
        """

        @frozen(kw_only=True)
        class Plugin:
            name: str

            @classmethod
            def from_json(cls, spec: JSON) -> Self:
                return cls(name=json_str(spec['name']))

        name: str
        atlas: str
        internal: bool
        mirror_limit: int | None
        plugins: Mapping[str, Plugin]
        sources: Mapping[str, JSON]

        _it_catalog_suffix: ClassVar[str] = '-it'

        _catalog_re = re.compile(
            r'(?=.{1,64}$)([a-z][a-z0-9]*(-[a-z0-9]+)*)'
        )
        _it_catalog_re = re.compile(
            _catalog_re.pattern + rf'(?<={re.escape(_it_catalog_suffix)})'
        )

        def __attrs_post_init__(self):
            self.validate_name(self.name)
            # Import locally to avoid cyclical import
            from azul.indexer import (
                Bundle,
            )
            from azul.plugins import (
                MetadataPlugin,
                Plugin,
                RepositoryPlugin,
            )
            all_types = set(p.type_name() for p in Plugin[Bundle].types())
            configured_types = self.plugins.keys()
            assert all_types == configured_types, R(
                'Catalog is missing or has extra plugin types',
                self.name, all_types.symmetric_difference(configured_types))
            if self.internal:
                assert self.is_integration_test_catalog is True, self

            # Can't type-hint argument: https://github.com/python/mypy/issues/4717
            def bundle_cls(plugin_type) -> type[Bundle]:
                return plugin_type.bundle_cls(self.plugins[plugin_type.type_name()].name)

            repository_bundle_cls = bundle_cls(RepositoryPlugin)
            metadata_bundle_cls = bundle_cls(MetadataPlugin)
            assert issubclass(repository_bundle_cls, metadata_bundle_cls), R(
                'Catalog combines incompatible metadata and repository plugins',
                self.name, repository_bundle_cls, metadata_bundle_cls)

        @cached_property
        def is_integration_test_catalog(self) -> bool:
            if self._it_catalog_re.match(self.name) is None:
                return False
            else:
                assert self.internal, R('IT catalogs must be internal', self)
                return True

        @cached_property
        def it_catalog(self) -> CatalogName:
            if self.is_integration_test_catalog:
                return self.name
            else:
                name = self.name + self._it_catalog_suffix
                assert self._it_catalog_re.match(name), name
                return name

        @classmethod
        def from_json(cls, name: str, spec: JSON) -> Self:
            plugins = {
                plugin_type: cls.Plugin.from_json(json_mapping(plugin_spec))
                for plugin_type, plugin_spec in json_mapping(spec['plugins']).items()
            }
            sources = {
                source_spec: json_mapping(source_config)
                for source_spec, source_config in json_mapping(spec['sources']).items()
            }
            return cls(name=name,
                       atlas=json_str(spec['atlas']),
                       internal=json_bool(spec['internal']),
                       mirror_limit=optional(json_int, spec.get('mirror_limit')),
                       plugins=plugins,
                       sources=sources)

        @classmethod
        def validate_name(cls, catalog):
            assert cls._catalog_re.fullmatch(catalog) is not None, R(
                'Catalog name is invalid', catalog)

    @cached_property
    def catalogs(self) -> Mapping[CatalogName, Catalog]:
        """
        A mapping from catalog name to a mapping from plugin type to plugin
        package name.
        """
        catalogs = self.environ['AZUL_CATALOGS']
        if catalogs.startswith('Qlpo'):  # bzip2 header, `BZh`, base64-encoded
            import base64
            import bz2
            catalogs = bz2.decompress(base64.b64decode(catalogs)).decode()
        catalogs = json.loads(catalogs)
        assert bool(catalogs), R('No catalogs configured')
        return {
            name: self.Catalog.from_json(name, catalog)
            for name, catalog in catalogs.items()
        }

    @property
    def default_catalog(self) -> CatalogName:
        return first(self.catalogs)

    @property
    def current_catalog(self) -> str | None:
        return self.environ.get('azul_current_catalog')

    def it_catalog_for(self, catalog: CatalogName) -> CatalogName | None:
        it_catalog = self.catalogs[catalog].it_catalog
        assert it_catalog in self.integration_test_catalogs, it_catalog
        return it_catalog

    def is_dss_enabled(self, catalog: str | None = None) -> bool:
        return self._is_plugin_enabled('dss', catalog)

    def is_tdr_enabled(self, catalog: str | None = None) -> bool:
        return self._is_plugin_enabled('tdr', catalog)

    def is_hca_enabled(self, catalog: str | None = None) -> bool:
        return self._is_plugin_enabled('hca', catalog)

    def is_anvil_enabled(self, catalog: str | None = None) -> bool:
        return self._is_plugin_enabled('anvil', catalog)

    def _is_plugin_enabled(self,
                           plugin_prefix: str,
                           catalog: str | None
                           ) -> bool:
        def predicate(catalog):
            return any(
                plugin.name.split('_')[0] == plugin_prefix
                for plugin in catalog.plugins.values()
            )

        if catalog is None:
            return any(map(predicate, self.catalogs.values()))
        else:
            return predicate(self.catalogs[catalog])

    @cached_property
    def integration_test_catalogs(self) -> Mapping[CatalogName, Catalog]:
        return {
            name: catalog
            for name, catalog in self.catalogs.items()
            if catalog.is_integration_test_catalog
        }

    @property
    def domain_name(self) -> str:
        return self.environ['AZUL_DOMAIN_NAME']

    @property
    def private_api(self) -> bool:
        private_api = self._boolean(self.environ['AZUL_PRIVATE_API'])
        assert not (private_api and self.deployment.blue_green_mode), R(
            'Blue-green mode requires public APIs')
        return private_api

    @property
    def _deployment_env(self) -> dict[str, str]:
        return {'azul_deployment': json.dumps(self.deployment.render())}

    @property
    def deployment(self) -> Deployment:
        try:
            deployment = self.environ['azul_deployment']
        except KeyError:
            return Deployment(self.deployment_stage)
        else:
            return Deployment.reconstitute(name=self.deployment_stage,
                                           rendered=json.loads(deployment))

    @property
    def _shared_deployments(self) -> Mapping[str | None, Sequence[Deployment]]:
        """
        Maps a branch name to a sequence of names of shared deployments the
        branch can be deployed to. The key of None signifies any other branch
        not mapped explicitly, or a detached head.
        """
        deployments = json.loads(self.environ['azul_shared_deployments'])
        assert all(isinstance(v, list) and v for v in deployments.values()), R(
            'Invalid value for azul_shared_deployments')
        return frozendict(
            (k if k else None, tuple(Deployment(n) for n in v))
            for k, v in deployments.items()
        )

    def shared_deployments_for_branch(self,
                                      branch: str | None,
                                      ) -> Sequence[Deployment] | None:
        """
        The list of names of shared deployments the given branch can be deployed
        to or `None` of no such deployments exist. An argument of `None`
        indicates a detached head. If a list is returned, it will not be empty
        and the first element denotes the default deployment. The default
        deployment is the one that GitLab deploys a branch to when it builds a
        commit on that branch.
        """
        deployments = self._shared_deployments
        try:
            return deployments[branch]
        except KeyError:
            return None if branch is None else deployments.get(None)

    class BrowserSite(TypedDict):
        zone: str
        domain: str
        project: str
        branch: str
        tarball_name: str
        tarball_path: str
        real_path: str

    @property
    def browser_sites(self) -> Mapping[str, BrowserSite]:
        return json.loads(self.environ['azul_browser_sites'])

    class GitStatus(TypedDict):
        commit: str
        dirty: bool

    @property
    def _git_status_env(self) -> dict[str, str]:
        status = self._git_status
        return {
            'azul_git_commit': status['commit'],
            'azul_git_dirty': str(int(status['dirty']))
        }

    @property
    def git_status(self) -> GitStatus:
        try:
            return {
                'commit': self.environ['azul_git_commit'],
                'dirty': self._boolean(self.environ['azul_git_dirty'])
            }
        except KeyError:
            return self._git_status

    @property
    def _git_status(self) -> GitStatus:
        import git
        repo = git.Repo(self.project_root)
        return {
            'commit': repo.head.object.hexsha,
            'dirty': repo.is_dirty()
        }

    @property
    def _aws_account_name_env(self) -> dict[str, str]:
        return {
            'azul_aws_account_name': self._aws_account_name
        }

    @property
    def aws_account_name(self) -> str:
        try:
            return self.environ['azul_aws_account_name']
        except KeyError:
            return self._aws_account_name

    @property
    def _aws_account_name(self):
        from azul.deployment import (
            aws,
        )
        return aws.account_name

    @property
    def is_in_lambda(self) -> bool:
        return 'AWS_LAMBDA_FUNCTION_NAME' in self.environ

    @property
    def lambda_env(self) -> dict[str, str]:
        """
        A dictionary containing the environment variables to be used by a
        deployed AWS Lambda function, `chalice local` or tests inheriting from
        LocalAppTestCase. Only includes variables that are not outsourced.
        """
        return (
            self._lambda_env(outsource=False)
            | self._git_status_env
            | self._aws_account_name_env
            | self._deployment_env
        )

    @property
    def lambda_env_for_outsourcing(self) -> dict[str, str]:
        """
        Same as :meth:`lambda_env` but only for variables that need to be
        outsourced.
        """
        return self._lambda_env(outsource=True)

    #: A set of names of other environment variables to export to the Lambda
    #: function environment, in addition to those starting in `AZUL_`
    #:
    lambda_env_variables = frozenset([
        'GOOGLE_PROJECT'
    ])

    def _lambda_env(self, *, outsource: bool) -> dict[str, str]:
        return {
            k: v
            for k, v in os.environ.items()
            if (
                (
                    k.startswith('AZUL_')
                    or k in self.lambda_env_variables
                )
                and (len(v) > 128) == outsource)
        }

    @cached_property
    def _outsourced_environ(self) -> dict[str, str]:
        try:
            with open_resource('environ.json') as f:
                return json.load(f)
        except NotInLambdaContextException:
            # An outsourced environment is only defined in a Lambda context,
            # outside of one the real environment still contains all variables
            # that would be outsourced in a Lambda context.
            return {}

    def contribution_lambda_timeout(self, *, retry: bool) -> int:
        return (15 if retry else 5) * 60

    def aggregation_lambda_timeout(self, *, retry: bool) -> int:
        return (10 if retry else 1) * 60

    mirror_lambda_timeout = 3 * 60

    service_lambda_timeout = 15 * 60

    api_gateway_timeout = 29

    # The service's health cache lambda makes an HTTP request to the service's
    # REST API, so the timeout for the health cache lambda must be greater
    # than or equal to that of the API Gateway fronting the service's REST API
    # lambda, plus some more time for the other health checks performed by the
    # service's health cache lambda. Since we apply the same timeout to the
    # indexer's health cache lambda, we blindly assume that this timeout is
    # also sufficient for the health checks performed by that lambda.
    #
    health_cache_lambda_timeout = api_gateway_timeout + 10

    # The number of seconds to extend the timeout of a Lambda fronted by
    # API Gateway so that API Gateway times out before the Lambda. We pad the
    # Lambda timeout so we get consistent behaviour. Without this padding we'd
    # have a race between the Lambda being killed and API Gateway timing out.
    #
    api_gateway_timeout_padding = 2

    @property
    def api_gateway_lambda_timeout(self) -> int:
        return self.api_gateway_timeout + self.api_gateway_timeout_padding

    # These attributes are set dynamically at runtime
    lambda_is_handling_api_gateway_request: bool = False
    lambda_context: LambdaContext | None = None

    # The length limit is more or less arbitrary. It was determined a few years
    # ago by looking at the resource name length limits for various types of AWS
    # resources. We've since increased the length limit from 30 to 40 and will
    # deal with any API errors resulting from situations which we generate a
    # qualified resource name that is too long for AWS.
    term_re = re.compile(r'[a-z][a-z0-9_]{1,38}[a-z0-9]')

    def _term_from_env(self, env_var_name: str, optional=False) -> str:
        value = self.environ.get(env_var_name, '')
        if value == '' and optional:
            return value
        else:
            self._validate_term(value, name=env_var_name)
            return value

    @classmethod
    def _validate_term(cls, term: str, name: str = 'Term') -> None:
        assert cls._is_valid_term(term), R(
            f"{name} is either too short, too long or contains invalid characters: '{term}'")

    @classmethod
    def _is_valid_term(cls, term):
        return cls.term_re.fullmatch(term) is not None

    @classmethod
    def validate_qualifier(cls, qualifier: str) -> None:
        cls._validate_term(qualifier, name='qualifier')

    def secret_path(self, *args, stage: str | None = None):
        """
        The fully qualified name of a secret in AWS Secrets Manager. Internally,
        we use the term "secret path" for this in order to better distinguish
        fully qualified names ("paths") from unqualified ones ("names"). Also
        note that AWS Secrets Manager uses the term "secret ID" as well. These
        can be either a fully qualified name or the ARN of a secret. The latter
        is made up of the secrets's account ID, its fully qualified name and an
        optional suffix consisting of a dash followed by six characters. We
        don't use ARNs in Azul to refer to secrets.

        The path is qualified with the name of the current deployment, unless
        the name of another deployment is given.
        """
        if stage is None:
            stage = self.deployment_stage
        return '/'.join(['dcp', 'azul', stage, *args])

    def hmac_secret_path(self):
        return self.secret_path('indexer', 'hmac')

    def oauth2_client_secret_path(self):
        return self.secret_path('service', 'google_oauth2_client_secret',
                                stage=self.effective_stage)

    def enable_gcp(self):
        return self.google_project() is not None

    def google_project(self) -> str | None:
        return self.environ.get('GOOGLE_PROJECT')

    class ServiceAccount(Enum):
        indexer = ''
        public = '_public'
        unregistered = '_unregistered'

        def id(self, config: Config) -> str:
            return config.environ['AZUL_GOOGLE_SERVICE_ACCOUNT' + self.value.upper()]

        @property
        def secret_name(self) -> str:
            return 'google_service_account' + self.value

    manifest_sfn = 'manifest'

    def _concurrency(self, value: str, retry: bool) -> int:
        """
        >>> config._concurrency('123', False)
        123
        >>> config._concurrency('123', True)
        123
        >>> config._concurrency('123/456', False)
        123
        >>> config._concurrency('123/456', True)
        456
        >>> config._concurrency('foo', False)
        Traceback (most recent call last):
        ...
        ValueError: invalid literal for int() with base 10: 'foo'
        >>> config._concurrency('123/foo', False)
        Traceback (most recent call last):
        ...
        ValueError: invalid literal for int() with base 10: 'foo'
        >>> config._concurrency('123/', False)
        Traceback (most recent call last):
        ...
        ValueError: invalid literal for int() with base 10: ''
        >>> config._concurrency('123/456/789', False)
        Traceback (most recent call last):
        ...
        ValueError: invalid literal for int() with base 10: '456/789'
        """
        value, sep, retry_value = value.partition('/')
        if sep == '':
            assert retry_value == ''
            retry_value = value
        # Using eager iif so that both values are validated with int()
        return iif(retry, int(retry_value), int(value))

    def contribution_concurrency(self, *, retry: bool) -> int:
        return self._concurrency(self.environ['AZUL_CONTRIBUTION_CONCURRENCY'], retry)

    def aggregation_concurrency(self, *, retry: bool) -> int:
        return self._concurrency(self.environ['AZUL_AGGREGATION_CONCURRENCY'], retry)

    @property
    def mirroring_concurrency(self) -> int:
        return int(self.environ['AZUL_MIRRORING_CONCURRENCY'])

    @property
    def max_bundle_partition_size(self) -> int:
        return int(self.environ['AZUL_MAX_BUNDLE_PARTITION_SIZE'])

    @property
    def bigquery_reserved_slots(self) -> int:
        """
        The number of BigQuery slots to reserve when reindexing a catalog from a
        repository that stores its data in Google BigQuery.
        """
        # Slots must be purchased in intervals of 100
        min_slots = 100
        concurrency = self.contribution_concurrency(retry=False)
        return max(1, round(concurrency / min_slots)) * min_slots

    @property
    def bigquery_batch_mode(self) -> bool:
        return self._boolean(self.environ['AZUL_BIGQUERY_BATCH_MODE'])

    @frozen(kw_only=False)
    class Queue:
        basename: str
        retry: bool = field(default=False, kw_only=True)
        fail: bool = field(default=False, kw_only=True)
        fifo: bool = field(default=False, kw_only=True)

        def __attrs_post_init__(self):
            assert not (self.retry and self.fail), self

        @property
        def unqual_name(self) -> str:
            parts = [self.basename]
            if self.retry:
                parts.append('retry')
            elif self.fail:
                parts.append('fail')
            return '_'.join(parts)

        @property
        def name(self) -> str:
            return config.qualified_resource_name(self.unqual_name,
                                                  **({'suffix': '.fifo'} if self.fifo else {}))

        @property
        def to_retry(self) -> Self:
            return self.derive(retry=True)

        @property
        def to_fail(self) -> Self:
            return self.derive(fail=True)

        def derive(self, *, retry: bool = False, fail: bool = False) -> Self:
            return evolve(self, retry=retry, fail=fail)

    notifications_queue = Queue('notifications')
    tallies_queue = Queue('tallies', fifo=True)
    mirror_queue = Queue('mirror', fifo=True)

    @property
    def all_queue_names(self) -> list[str]:
        return self.work_queue_names + self.fail_queue_names

    @property
    def work_queue_names(self) -> list[str]:
        return [
            *self.indexer_work_queue_names,
            *(self.mirror_work_queue_names if self.enable_mirroring else []),
        ]

    @property
    def fail_queue_names(self) -> list[str]:
        return [
            *self.indexer_fail_queue_names,
            *(self.mirror_fail_queue_names if self.enable_mirroring else []),
        ]

    @property
    def indexer_queue_names(self) -> list[str]:
        return self.indexer_work_queue_names + self.indexer_fail_queue_names

    @property
    def indexer_work_queue_names(self) -> list[str]:
        return [
            q.derive(retry=retry).name
            for q in [self.notifications_queue, self.tallies_queue]
            for retry in (False, True)
        ]

    @property
    def indexer_fail_queue_names(self) -> list[str]:
        return [
            self.tallies_queue.to_fail.name,
            self.notifications_queue.to_fail.name
        ]

    @property
    def mirror_queue_names(self) -> list[str]:
        return self.mirror_work_queue_names + self.mirror_fail_queue_names

    @property
    def mirror_work_queue_names(self) -> list[str]:
        return [
            self.mirror_queue.name
        ]

    @property
    def mirror_fail_queue_names(self):
        return [
            self.mirror_queue.to_fail.name
        ]

    url_shortener_whitelist = [
        r'([^.]+\.)*humancellatlas\.org',
        r'([^.]+\.)*singlecell\.gi\.ucsc\.edu'
    ]

    @property
    def opensearch_refresh_interval(self) -> int:
        """
        Integral number of seconds between index refreshes in OpenSearch
        """
        return 1

    # FIXME: Should depend on ES instance size
    #        https://github.com/DataBiosphere/azul/issues/2903
    #        https://docs.aws.amazon.com/elasticsearch-service/latest/developerguide/aes-limits.html#network-limits
    max_chunk_size = 10 * 1024 * 1024

    #: The maximum number of contributions to read in a single request during
    #: aggregation. A value that's too large could cause the response to be
    #: truncated by AWS, resulting a SerializationError. A value that's too
    #: small will result in poor performance due to latency accruing from an
    #: excessive number of requests being made.
    #:
    contribution_page_size = 100

    @property
    def terraform_component(self):
        return self._term_from_env('azul_terraform_component', optional=True)

    @property
    def terraform_keep_unused(self):
        return self._boolean(self.environ['azul_terraform_keep_unused'])

    permissions_boundary_name = 'azul-boundary'

    @property
    def github_project(self) -> str:
        return self.environ['azul_github_project']

    @property
    def github_access_token(self) -> str:
        return self.environ['azul_github_access_token']

    @property
    def gitlab_access_token(self) -> str | None:
        return self.environ.get('azul_gitlab_access_token')

    @property
    def gitlab_data_volume_id(self) -> str | None:
        return self.environ.get('azul_gitlab_data_volume_id')

    @property
    def dynamo_sources_cache_table_name(self) -> str:
        return self.qualified_resource_name('sources_cache_by_auth')

    @property
    def dynamo_user_table_name(self) -> str:
        return self.qualified_resource_name('users', stage=self.effective_stage)

    @property
    def dynamo_access_token_table_name(self) -> str:
        return self.qualified_resource_name('access_tokens', stage=self.effective_stage)

    @property
    def dynamo_object_cache_table_name(self) -> str:
        return self.qualified_resource_name('object_cache')

    @property
    def current_sources(self) -> list[str] | None:
        try:
            sources = self.environ['azul_current_sources']
        except KeyError:
            return None
        else:
            sources = shlex.split(sources)
            assert bool(sources), R('Sources cannot be empty', sources)
            return sources

    terms_aggregation_size = 99999

    precision_threshold = 40000

    minimum_compression_size = 0

    @property
    def google_oauth2_client_id(self) -> str:
        return self.environ['AZUL_GOOGLE_OAUTH2_CLIENT_ID']

    @property
    def reauthorization_limit(self) -> int:
        return int(self.environ['AZUL_REAUTHORIZATION_LIMIT'])

    @property
    def registered_access_limited_to(self) -> Set[str] | None:
        """
        The identities of the users to whom registered access is offered, or
        None if it is offered to every user.
        """
        value = self.environ.get('AZUL_REGISTERED_ACCESS_LIMITED_TO')
        if value is None:
            return None
        else:
            return frozenset(value.split())

    @property
    def monitoring_email(self) -> str:
        return self.environ['AZUL_MONITORING_EMAIL']

    @property
    def cloudwatch_dashboard_template(self) -> str:
        return f'{config.project_root}/terraform/cloudwatch_dashboard.template.json.py'

    class SecurityContact(TypedDict):
        name: str
        title: str
        email_address: str
        phone_number: str

    @property
    def security_contact(self) -> SecurityContact | None:
        value = self.environ.get('azul_security_contact')
        if value is None:
            return None
        else:
            return json.loads(value)

    @property
    def contact_us(self) -> str:
        email = self.monitoring_email
        return format_and_dedent(f'''

            ## Contact us

            For technical support please file an issue at
            [GitHub](https://github.com/DataBiosphere/azul/issues) or email
            `{email}`. To report a security concern or misconduct please email
            `{email}`.
        ''')

    @frozen(kw_only=True)
    class SlackIntegration:
        workspace_id: str
        channel_id: str

    @property
    def slack_integration(self) -> SlackIntegration | None:

        slack_integration = self.environ.get('azul_slack_integration')
        if slack_integration is None:
            return None
        else:
            return self.SlackIntegration(**json.loads(slack_integration))

    manifest_column_joiner = '||'

    @property
    def docker_registry(self) -> str:
        name = 'azul_docker_registry'
        value = self.environ[name]
        if len(value) > 0:
            assert value[-1] == '/', R('Variable %r must be empty or end in /', name)
            value = value[:-1]
        return value

    @property
    def terraform_version(self) -> str:
        return self.environ['azul_terraform_version']

    class ImageSpec(TypedDict):
        """
        Captures key information about a Docker image used in Azul
        """
        #: Fully qualified image reference, registry/repository/user/name:tag
        ref: str

        #: URL of a human-readable description of the image
        url: str

        #: True, if we build the image ourselves
        is_custom: NotRequired[bool]

    @property
    def docker_images(self) -> dict[str, ImageSpec]:
        return json.loads(self.environ['azul_docker_images'])

    docker_platforms = [
        'linux/arm64',
        'linux/amd64'
    ]

    @property
    def lambda_image_platforms(self) -> list[str]:
        return self.environ['azul_lambda_image_platforms'].split()

    @property
    def docker_image_gists_path(self) -> Path:
        return Path(config.project_root) / 'docker_images.json'

    blocked_v4_ips_term = 'blocked_v4_ips'

    allowed_v4_ips_term = 'allowed_v4_ips'

    it_ips_term = 'it_v4_ips'

    blocked_user_agents_regex_term = 'blocked_user_agents'

    blocked_user_agents_custom_regex_term = 'blocked_user_agents_custom'

    aws_ip_reputation_list_term = 'aws_amazon_ip_reputation_list'

    #: The WAF rules whose matching requests will neither be logged in the WAF
    #: log group, nor trip the corresponding Cloudwatch alarm
    #:
    waf_rules_not_logged = [
        blocked_v4_ips_term,
        blocked_user_agents_regex_term,
        aws_ip_reputation_list_term
    ]

    waf_rate_rule_name = 'rate_limit'

    waf_rate_alarm_rule_name = 'rate_limit_alarm'

    @frozen(kw_only=True)
    class RateLimit:
        #: Name of the WAF rule
        name: str

        #: Number of requests per evaluation window
        value: int

        #: WAF rate limit evaluation window in seconds
        period: int

        #: Value of the Retry-After response header in seconds
        retry_after: int

        def __attrs_post_init__(self):
            # Allowed range of the rate limit mandated by AWS
            assert 10 <= self.value <= 2_000_000_000, R(
                'Rate limit out of range', self)
            # Valid values for the evaluation window mandated by AWS
            assert self.period in [60, 120, 300, 600], R(
                'Invalid period', self)

    #: The rate limit per IP before WAF starts rejecting requests
    #:
    waf_rate_limit = RateLimit(name='rate_limit',
                               value=1000,
                               period=5 * 60,
                               retry_after=30)

    #: The rate limit per IP before a CloudWatch alarm is raised
    #:
    waf_rate_limit_alarm = evolve(waf_rate_limit,
                                  name='rate_limit_alarm',
                                  value=waf_rate_limit.value * 2)

    #: The rate limit per IP for requests that trigger a manifest generation
    #:
    waf_rate_limit_manifests = RateLimit(name='rate_limit_manifests',
                                         value=10,
                                         period=10 * 60,
                                         retry_after=30)

    #: The rate limit for file download requests.
    #:
    #: Now that most files are mirrored, we can serve them at the general rate.
    #:
    waf_rate_limit_files = evolve(waf_rate_limit,
                                  name='rate_limit_files')

    @property
    def waf_bot_control(self) -> bool:
        return self._boolean(self.environ['azul_waf_bot_control'])

    @property
    def waf_blocked_alarm_threshold(self) -> int:
        return int(self.environ['azul_waf_blocked_alarm_threshold'])

    @property
    def vpc_cidr(self) -> str:
        return self.environ['azul_vpc_cidr']

    @property
    def vpn_subnet(self) -> str:
        return self.environ['azul_vpn_subnet']

    @property
    def it_flags(self) -> set[str]:
        return set(self.environ.get('azul_it_flags', '').split())

    @property
    def enable_mirroring(self) -> bool:
        return self._boolean(self.environ['AZUL_ENABLE_MIRRORING'])

    @property
    def mirror_bucket(self) -> str | None:
        return self.environ.get('AZUL_MIRROR_BUCKET')

    @property
    def ma_mirror_bucket(self) -> str | None:
        return self.environ.get('AZUL_MANAGED_ACCESS_MIRROR_BUCKET')

    @property
    def enable_bundle_notifications(self):
        return self._boolean(self.environ['AZUL_ENABLE_BUNDLE_NOTIFICATIONS'])


config = Config()


@frozen(kw_only=False, slots=False)
class Deployment:
    name: str

    test_name: ClassVar[str] = 'dummy'

    def __attrs_post_init__(self):
        """
        >>> Deployment('anvilprod.base')
        Traceback (most recent call last):
        ...
        AssertionError: R("Deployment name 'anvilprod.base' is too short, too long or contains invalid characters.")
        """
        Config.validate_deployment_name(self.name)

    @cached_property
    def is_shared(self) -> bool:
        """
        ``True`` if this deployment is a shared deployment, or ``False`` if
        it is a personal deployment.
        """
        return self in set(chain.from_iterable(config._shared_deployments.values()))

    #: The set of branches that are used for development and that are
    #: usually deployed to personal, lower and main deployments, but never
    #: stable ones. The set member ``None`` represents a feature branch or
    #: detached HEAD.
    #:
    unstable_branches: ClassVar[frozenset[str | None]] = frozenset({'develop', None})

    @cached_property
    def is_stable(self) -> bool:
        """
        ``True`` if this deployment must be kept functional for public use
        at all times.
        """
        if self.is_sandbox:
            return False
        else:
            branches = set(
                branch
                for branch, deployments in config._shared_deployments.items()
                if self in deployments
            )
            return bool(branches) and branches.isdisjoint(self.unstable_branches)

    @property
    def is_sandbox(self) -> bool:
        """
        ``True`` if this deployment is a shared deployment primarily used
        for testing branches prior to merging.
        """
        return 'box' in self.name

    @property
    def is_personal(self) -> bool:
        """
        ``True`` if this deployment is managed by an individual developer.
        """
        return not self.is_shared

    @property
    def is_sandbox_or_personal(self) -> bool:
        """
        ``True`` if this deployment is managed by an individual developer or
        is a shared deployment primarily used for testing branches prior to
        merging.
        """
        return self.is_sandbox or self.is_personal

    @property
    def is_main(self) -> bool:
        """
        ``True`` if this deployment is a main deployment.

        Main deployments are deployed from long-lived (as opposed to
        feature) branches and serve some public-facing purpose, be that
        testing (a lower deployment) or production (a stable deployment).
        """
        return not self.is_sandbox_or_personal

    @property
    def is_lower(self) -> bool:
        """
        ``True`` if this deployment is an unstable main deployment.
        """
        return self.is_main and not self.is_stable

    @cached_property
    def is_lower_sandbox(self) -> bool:
        """
        ``True`` if this deployment is a sandbox for a lower deployment.

        Note: This method currently only works for the current deployment,
              i.e., the one created obtained from ``config.deployment``
        """
        if self.name != config.deployment_stage:
            raise NotImplementedError
        else:
            return (
                self.is_sandbox
                and Deployment(config.main_deployment_stage).is_lower
            )

    @property
    def is_unit_test(self):
        return self.name == self.test_name

    #: The suffix of the name of the directory of a personal deployment
    #:
    local_suffix: ClassVar[str] = '.local'

    @classmethod
    def all(cls) -> list[Self]:
        """
        Every deployment with a directory in the `deployments` directory of
        the project. The directory of a shared deployment is named after
        it, that of a personal deployment has an additional `.local`
        suffix, as in `hannes.local`. The directories of components, such
        as `anvilprod.base` or `hannes.base.local`, are skipped.

        >>> deployments = Deployment.all()
        >>> {'anvilprod', 'dev', 'prod'} <= {d.name for d in deployments}
        True
        """
        path = Path(config.project_root) / 'deployments'
        deployments = [
            cls(name)
            for child in sorted(path.iterdir())
            if child.is_dir()
            for name in [child.name.removesuffix(cls.local_suffix)]
            if config._is_valid_qualifier(name)
        ]
        assert len(set(deployments)) == len(deployments), R(
            'A personal deployment has the name of a shared one', deployments)
        return deployments

    @property
    def directory(self) -> Path:
        """
        The directory in the `deployments` directory of the project that
        contains the configuration of this deployment.

        >>> Deployment('anvilprod').directory.name
        'anvilprod'
        """
        path = Path(config.project_root) / 'deployments'
        return one(
            directory
            for directory in [path / self.name, path / (self.name + self.local_suffix)]
            if directory.is_dir()
        )

    def environment(self) -> dict[str, str]:
        """
        The environment of this deployment, as compiled from the
        `environment.py` files that make up its configuration. Unlike
        ``config.environ``, which is the environment of the current
        deployment, this works for any deployment that has a directory in
        the `deployments` directory of the project.

        >>> Deployment('anvilprod').environment()['AZUL_DEPLOYMENT_STAGE']
        'anvilprod'
        """
        from azul.modules import (
            load_script,
        )
        script = load_script('export_environment')
        env, warning = script.load_env(self.directory.name)
        assert warning is None, R('Unexpected warning', warning)
        return script.filter_env(script.resolve_env(env))

    @property
    def config(self) -> Config:
        """
        The configuration of this deployment. Unlike the global ``config``,
        which is that of the current deployment, this works for any
        deployment that has a directory in the `deployments` directory of
        the project.

        >>> Deployment('anvilprod').config.deployment_stage
        'anvilprod'
        """
        return Config(environ=self.environment())

    @cached_property
    def blue_green_mode(self) -> bool:
        """
        ``True`` if this deployment is configured to be in blue-green mode.
        For the current deployment, the value comes from the environment,
        for any other deployment, from the `environment.py` files that make
        up its configuration. The Lambda functions have neither, but get
        the value of the current deployment through :meth:`render`.

        >>> Deployment('anvilprod').blue_green_mode
        True
        """
        if self.name == config.deployment_stage:
            return config.blue_green_mode
        else:
            return self.config.blue_green_mode

    @property
    def alias(self) -> Self | None:
        """
        None, if this deployment is stand-alone. Otherwise, the alias of the
        deployment in blue-green mode that this deployment belongs to, which is
        this deployment itself if it is the alias.

        >>> Deployment('prod').alias is None
        True

        >>> Deployment('anvilprod1').alias.name
        'anvilprod'

        >>> Deployment('anvilprod').alias.name
        'anvilprod'
        """
        if self.blue_green_mode:
            # instance or alias
            match = re.fullmatch(r'(.*\D)(\d+)', self.name)
            if match is None:
                # alias
                return self
            else:
                # instance
                alias, number = match.groups()
                assert number in ('1', '2'), R(
                    'The number of an instance must be 1 or 2', self.name)
                return type(self)(alias)
        else:
            # stand-alone
            return None

    @property
    def alias_of_instance(self) -> Self | None:
        """
        Like :meth:`alias` but returns None if self is an alias.
        """
        alias = self.alias
        return None if alias is self else alias

    @property
    def is_alias(self) -> bool:
        """
        ``True`` if this deployment is the alias of a deployment in
        blue-green mode, ``False`` otherwise. The alias is the deployment
        in blue-green mode whose name has no numeric suffix.

        >>> Deployment('anvilprod').is_alias
        True

        >>> Deployment('anvilprod1').is_alias
        False

        >>> Deployment('prod').is_alias
        False
        """
        return self.alias == self

    @property
    def is_instance(self) -> bool:
        """
        ``True`` if this deployment is an instance of a deployment in
        blue-green mode, ``False`` otherwise.

        >>> Deployment('anvilprod').is_instance
        False

        >>> Deployment('anvilprod1').is_instance
        True
        """
        return self.alias_of_instance is not None

    @property
    def instance_info(self) -> tuple[Self, int] | None:
        """
        The alias of the deployment in blue-green mode that this deployment is
        an instance of, and the number of this instance, or ``None`` if this
        deployment isn't an instance.

        >>> Deployment('anvilprod2').instance_info
        (Deployment(name='anvilprod'), 2)

        >>> Deployment('anvilprod').instance_info is None
        True
        """
        alias = self.alias_of_instance
        if alias is None:
            return None
        else:
            return alias, int(self.name.removeprefix(alias.name))

    def render(self) -> JSON:
        """
        >>> original = config.deployment
        >>> rendered = original.render()
        >>> reconstituted = Deployment.reconstitute(name=original.name,
        ...                                                rendered=rendered)

        >>> rendered.keys()
        dict_keys(['blue_green_mode', 'is_lower_sandbox', 'is_shared', 'is_stable'])

        >>> reconstituted.is_shared == original.is_shared
        True
        >>> reconstituted.is_stable == original.is_stable
        True
        >>> reconstituted.is_lower_sandbox == original.is_lower_sandbox
        True
        >>> reconstituted.blue_green_mode == original.blue_green_mode
        True
        """
        cls = type(self)
        rendered: MutableJSON = {}
        # Invoke each cached property getter and capture its value
        for attribute in dir(cls):
            descriptor = getattr(cls, attribute)
            if isinstance(descriptor, cached_property):
                rendered[attribute] = descriptor.fget(self)
        return rendered

    @classmethod
    def reconstitute(cls, *, name: str, rendered: JSON) -> Self:
        self = cls(name)
        # Prime all cached properties so that the getter won't be invoked
        for attribute in dir(cls):
            descriptor = getattr(cls, attribute)
            if isinstance(descriptor, cached_property):
                descriptor.fset(self, rendered[attribute])
        return self


def _check_submodule_conflicts():
    file_path = Path(__file__)
    assert file_path.name == '__init__.py', file_path
    dir_path = file_path.parent
    modules = {p.stem for p in dir_path.glob('*.py')}
    for k, v in globals().items():
        if k in modules:
            expected_path = dir_path.joinpath(k + '.py')
            try:
                actual_path = v.__file__
            except AttributeError:
                raise AssertionError('Module entry collides with submodule',
                                     k, expected_path)
            else:
                actual_path = Path(actual_path)
                if not actual_path.samefile(expected_path):
                    raise AssertionError('Module import collides with submodule',
                                         k, expected_path, actual_path)


_check_submodule_conflicts()

del _check_submodule_conflicts
