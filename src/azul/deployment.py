from collections.abc import (
    Iterable,
    Mapping,
)
from contextlib import (
    contextmanager,
)
from functools import (
    wraps,
)
import inspect
from ipaddress import (
    IPv4Address,
)
import json
import logging
import os
from pathlib import (
    Path,
)
import re
import subprocess
import tempfile
import threading
import time
from typing import (
    Any,
    Callable,
    Literal,
    TYPE_CHECKING,
    cast,
)
from unittest.mock import (
    patch,
)

import boto3
from botocore.awsrequest import (
    AWSPreparedRequest,
    AWSResponse,
)
import botocore.credentials
import botocore.session
import botocore.utils
from furl import (
    furl,
)
from more_itertools import (
    one,
)

from azul import (
    Netloc,
    config,
)
from azul.http import (
    HasCachedHttpClient,
    http_client,
)
from azul.lib import (
    R,
    cache,
    cached_property,
)
from azul.lib.types import (
    JSONs,
)
from azul.logging import (
    azul_boto3_log as boto3_log,
    http_body_log_message,
)

if TYPE_CHECKING:
    from mypy_boto3_apigateway import (
        APIGatewayClient,
    )
    from mypy_boto3_cloudwatch import (
        CloudWatchClient,
    )
    from mypy_boto3_dynamodb import (
        DynamoDBClient,
    )
    from mypy_boto3_ec2 import (
        EC2Client,
    )
    from mypy_boto3_ecr import (
        ECRClient,
    )
    from mypy_boto3_iam import (
        IAMClient,
    )
    from mypy_boto3_kms import (
        KMSClient,
    )
    from mypy_boto3_lambda import (
        LambdaClient,
    )
    from mypy_boto3_opensearch import (
        OpenSearchServiceClient,
    )
    from mypy_boto3_opensearch.type_defs import (
        DomainStatusTypeDef,
    )
    from mypy_boto3_s3 import (
        S3Client,
        S3ServiceResource,
    )
    from mypy_boto3_secretsmanager import (
        SecretsManagerClient,
    )
    from mypy_boto3_secretsmanager.type_defs import (
        GetSecretValueResponseTypeDef,
    )
    from mypy_boto3_securityhub import (
        SecurityHubClient,
    )
    from mypy_boto3_sns import (
        SNSClient,
    )
    from mypy_boto3_sqs import (
        SQSClient,
    )
    from mypy_boto3_sqs.service_resource import (
        Queue,
        SQSServiceResource,
    )
    from mypy_boto3_ssm import (
        SSMClient,
    )
    from mypy_boto3_stepfunctions import (
        SFNClient,
    )
    from mypy_boto3_sts import (
        STSClient,
    )

    from azul import (
        Config,
        Deployment,
    )

log = logging.getLogger(__name__)


def _cache[R](func: Callable[..., R]) -> Callable[..., R]:
    """
    Methods and properties whose return values depend on the currently active
    AWS credentials must be cached under the currently active Boto3 session.
    This session is local to the current thread and, within a thread, may
    temporarily change to a session that uses the credentials of another role
    (see self.assumed_role_credentials()). To cache such methods and properties,
    use this @_cache instead of @cached_property, @lru_cache or @cache.
    """

    @cache
    def cached_func(_session, self, *args, **kwargs):
        return func(self, *args, **kwargs)

    # We wrap the func again so that the boto3 session is included in the cache
    # key. Changing the session should result in a new cache line. We use @wraps
    # so that we can reach through to the .clear_cache attribute of the cache
    # wrapper (see AWS.clear_caches below)

    @wraps(cached_func)
    def wrapper(self, *args, **kwargs):
        return cached_func(self.boto3_session, self, *args, **kwargs)

    return wrapper


class AWS:
    class _PerThread(threading.local):
        session: boto3.session.Session | None = None

    def __init__(self) -> None:
        super().__init__()
        self._per_thread = self._PerThread()

    def discard_all_sessions(self):
        self._per_thread = self._PerThread()

    def discard_current_session(self):
        self._per_thread.session = None

    def clear_caches(self):
        # Find all methods and properties wrapped with lru_cache and reset
        # their cache.
        for attribute in inspect.classify_class_attrs(type(self)):
            if attribute.kind == 'method':
                method = attribute.object
            elif attribute.kind == 'property':
                method = cast(property, attribute.object).fget
            else:
                continue
            # `cache_clear` is a documented method of the lru_cache wrapper that
            # wraps the cached method/property. This wrapper is wrapped again so
            # need to reach through that outer wrapper. For flexibility we do
            # this recursively.
            while True:
                if hasattr(method, 'cache_clear'):
                    log.debug('Clearing cache of %r', attribute.name)
                    method.cache_clear()
                    break
                elif hasattr(method, '__wrapped__'):
                    method = method.__wrapped__
                else:
                    break

    @cached_property
    def profile(self):
        session = botocore.session.Session()
        profile_name = session.get_config_variable('profile')
        return {} if profile_name is None else session.full_config['profiles'][profile_name]

    @property
    @_cache
    def region_name(self):
        return self.sts.meta.region_name

    @property
    def s3(self) -> S3Client:
        return self.client('s3', azul_logging=True)

    @property
    def s3_resource(self) -> S3ServiceResource:
        return self.resource('s3', azul_logging=True)

    #: https://docs.aws.amazon.com/AmazonS3/latest/dev/qfacts.html
    #:
    s3_min_part_size = 5 * 1024 ** 2
    s3_max_part_size = 5 * 1024 ** 3
    s3_max_num_parts = 10000

    @property
    def securityhub(self) -> SecurityHubClient:
        return self.client('securityhub')

    @property
    def sns(self) -> SNSClient:
        return self.client('sns')

    @property
    def sts(self) -> STSClient:
        return self.client('sts')

    @property
    def lambda_(self) -> LambdaClient:
        return self.client('lambda')

    @property
    def cloudwatch(self) -> CloudWatchClient:
        return self.client('cloudwatch')

    @property
    def apigateway(self) -> APIGatewayClient:
        return self.client('apigateway')

    @property
    def ecr(self) -> ECRClient:
        return self.client('ecr')

    @property
    def account(self):
        # See also `make check_aws`
        return config.aws_account_id

    @property
    def account_name(self):
        return one(self.iam.list_account_aliases()['AccountAliases'])

    @property
    def opensearch(self) -> OpenSearchServiceClient:
        return self.client('opensearch')

    @property
    def stepfunctions(self) -> SFNClient:
        return self.client('stepfunctions', azul_logging=True)

    @property
    def iam(self) -> IAMClient:
        return self.client('iam')

    @property
    def kms(self) -> KMSClient:
        return self.client('kms')

    @property
    def secretsmanager(self) -> SecretsManagerClient:
        return self.client('secretsmanager')

    @property
    def ssm(self) -> SSMClient:
        return self.client('ssm')

    @property
    def ec2(self) -> EC2Client:
        return self.client('ec2')

    @property
    def dynamodb(self) -> DynamoDBClient:
        return self.client('dynamodb', azul_logging=True)

    @property
    def opensearch_endpoint(self) -> Netloc:
        endpoint = config.opensearch_endpoint
        if endpoint is None:
            return self._opensearch_domain_status['Endpoints']['vpc'], 443
        else:
            return endpoint

    @property
    def opensearch_instance_count(self) -> int:
        if config.opensearch_endpoint:
            return config.opensearch_instance_count
        else:
            status = self._opensearch_domain_status
            return status['ClusterConfig']['InstanceCount']

    @property
    @_cache
    def opensearch_domain(self) -> str:
        """
        The name of the OpenSearch domain that the current deployment uses. A
        deployment that shares the domain of the main deployment, while the
        latter is in blue-green mode, uses the domain of the live instance,
        since the alias has no domain of its own.
        """
        domain = config.opensearch_domain
        if config.share_opensearch_domain:
            alias = config.main_deployment_stage
            number = DeploymentService().live_instance_number(alias)
            if number is None:
                return domain
            else:
                assert domain.endswith(alias), R(
                    'The name of the shared OpenSearch domain must end in that '
                    'of the main deployment', domain, alias)
                return domain + str(number)
        else:
            return domain

    @property
    @_cache
    def _opensearch_domain_status(self) -> DomainStatusTypeDef:
        """
        Return the status of the current deployment's OpenSearch domain
        """
        response = self.opensearch.describe_domain(
            DomainName=self.opensearch_domain
        )
        return response['DomainStatus']

    def get_lambda_arn(self, function_name, suffix):
        return f'arn:aws:lambda:{self.region_name}:{self.account}:function:{function_name}-{suffix}'

    @property
    @_cache
    def permissions_boundary_arn(self) -> str:
        return f'arn:aws:iam::{self.account}:policy/{config.permissions_boundary_name}'

    @property
    @_cache
    def permissions_boundary(self):
        try:
            return self.iam.get_policy(PolicyArn=self.permissions_boundary_arn)['Policy']
        except self.iam.exceptions.NoSuchEntityException:
            return None

    @property
    @_cache
    def permissions_boundary_tf(self) -> Mapping[str, str]:
        return {} if self.permissions_boundary is None else {
            'permissions_boundary': self.permissions_boundary['Arn']
        }

    @_cache
    def get_hmac_key_and_id(self) -> tuple[bytes, str]:
        # Note: dict contains 'key' and 'key_id' as keys and is provisioned in
        # scripts/provision_credentials.py
        secret_id = config.hmac_secret_path()
        response = self.secretsmanager.get_secret_value(SecretId=secret_id)
        secret_dict = json.loads(response['SecretString'])
        return secret_dict['key'].encode(), secret_dict['key_id']

    def dss_main_bucket(self, dss_endpoint: str) -> str:
        return self._dss_bucket(dss_endpoint, lambda_name='indexer')

    # Remove once https://github.com/HumanCellAtlas/data-store/issues/1837 is resolved

    def dss_checkout_bucket(self, dss_endpoint: str) -> str:
        return self._dss_bucket(dss_endpoint, 'checkout', lambda_name='service')

    @_cache
    def _dss_bucket(self,
                    dss_endpoint: str,
                    *qualifiers: str,
                    lambda_name: str
                    ) -> str:
        with self.direct_access_credentials(dss_endpoint, lambda_name):
            stage = config.dss_deployment_stage(dss_endpoint)
            name = f'/dcp/dss/{stage}/environment'
            # FIXME: make region configurable (https://github.com/DataBiosphere/azul/issues/1560)
            ssm = aws.client('ssm', region_name='us-east-1')
            dss_parameter = ssm.get_parameter(Name=name)
        dss_config = json.loads(dss_parameter['Parameter']['Value'])
        bucket_key = '_'.join(['dss', 's3', *qualifiers, 'bucket']).upper()
        return dss_config[bucket_key]

    @_cache
    def _service_account_creds(self, secret_name: str) -> GetSecretValueResponseTypeDef:
        sm = self.secretsmanager
        creds = sm.get_secret_value(SecretId=secret_name)
        return creds

    @contextmanager
    def service_account_credentials(self, service_account: Config.ServiceAccount):
        """
        A context manager that provides a temporary file containing the
        credentials of the Google service account that represents the Azul
        deployment. The returned context is the path to the file.

        While the context manager is active, accidental usage of the default
        credentials is prevented by patching the environment variable
        GOOGLE_APPLICATION_CREDENTIALS to the empty string.
        """
        secret_name = config.secret_path(service_account.secret_name)
        secret = self._service_account_creds(secret_name)['SecretString']
        with tempfile.NamedTemporaryFile(mode='w+') as f:
            f.write(secret)
            f.flush()
            with patch.dict(os.environ, GOOGLE_APPLICATION_CREDENTIALS=''):
                yield f.name

    def direct_access_credentials(self, dss_endpoint: str, lambda_name: str):
        """
        A context manager that causes the client() method to return boto3
        clients that use credentials suitable for accessing the DSS bucket
        directly.

        :param dss_endpoint: The URL of the REST API endpoint of the DSS
                             instance whose bucket is to be accessed directly

        :param lambda_name: The name of the lambda wishing to access the bucket
                            directly. If direct access is gained by assuming a
                            role and if the role name is parameterized with the
                            lambda name, the specified value will be
                            interpolated into the role name. See
                            AZUL_DSS_DIRECT_ACCESS_ROLE for details
        """
        if dss_endpoint == config.dss_endpoint:
            role_arn = config.dss_direct_access_role(lambda_name)
        else:
            role_arn = None
        return self.assumed_role_credentials(role_arn)

    @contextmanager
    def assumed_role_credentials(self, role_arn: str | None):
        """
        A context manager that causes the client() method to return boto3
        clients that use credentials obtained by assuming the given role as long
        as that method is invoked in context i.e., the body of the `with`
        statement.

        This context manager is thread-safe in that it doesn't affect clients
        obtained by other threads, even when the context manager is active in
        one thread.

        It can be nested as long as the outer context's role has permission to
        assume the inner context's role. It is not reentrant in that two nested
        contexts cannot use the same role, since a role cannot assume itself.

        The given role is assumed using currently active credentials, either the
        default ones or those from another assumed_role_credentials context.

        :param role_arn: the ARN of the role to assume. If None, the context
                         manager does nothing and calls to the .client() method
                         in context will use the same credentials as calls out
                         of context
        """
        if role_arn is None:
            # FIXME: make this CM reentrant by taking this branch if the given
            #        role is already assumed
            yield
        else:
            sts = self.sts
            identity = sts.get_caller_identity()
            # If we used the current identity's ARN to derive the session name,
            # we'd quickly risk exceeding the maximum 64 character limit on the
            # session name, especially when nesting this context manager.
            # Instead we use the user ID, something like AKIAIOSFODNN7EXAMPLE),
            # as the session name and log it along with the ARN. That way we
            # can at least string things back together forensically.
            #
            # FIXME: Eliminate .sub() and only parse out the AROA
            #        https://github.com/DataBiosphere/azul/issues/3890
            session_name = self.invalid_session_name_re.sub('.', identity['UserId'])
            log.info('Identity %s with ARN %s is about to assume role %s using session name %s.',
                     identity['UserId'], identity['Arn'], role_arn, session_name)
            response = sts.assume_role(RoleArn=role_arn,
                                       RoleSessionName=session_name)
            credentials = response['Credentials']
            new_session = boto3.session.Session(aws_access_key_id=credentials['AccessKeyId'],
                                                aws_secret_access_key=credentials['SecretAccessKey'],
                                                aws_session_token=credentials['SessionToken'])
            old_session = self._per_thread.session
            self._per_thread.session = new_session
            try:
                yield
            finally:
                self._per_thread.session = old_session

    invalid_session_name_re = re.compile(r'[^\w+=,.@-]')

    @property
    def boto3_session(self) -> boto3.session.Session:
        """
        The Boto3 session for the current thread.
        """
        session = self._per_thread.session
        if session is None:
            session = self._create_boto3_session()
            self._per_thread.session = session
        return session

    def _create_boto3_session(self) -> boto3.session.Session:
        session = botocore.session.get_session()
        cli_cache = Path('~', '.aws', 'cli', 'cache').expanduser()
        if cli_cache.exists():
            # Get the AssumeRole credential provider
            resolver = session.get_component('credential_provider')
            provider = resolver.get_provider('assume-role')
            # Make the provider use the same cache as the AWS CLI
            provider.cache = botocore.utils.JSONFileCache(cli_cache)
            # Remove the provider that reads from environment variables. By
            # default, it precedes the assume-role provider so its presence will
            # defeat the CLI cache sharing if credentials are present in the
            # environment, as is the case for Python processes started from a
            # shell in which the _login or, more specifically, the _login_aws
            # shell functions were invoked.
            resolver.remove('env')
        return boto3.session.Session(botocore_session=session)

    @_cache
    def client(self,
               service_name: str,
               *,
               region_name: str | None = None,
               azul_logging: bool = False):
        """
        Outside of a context established by `.assumed_role_credentials()` this
        method returns a Boto3 client object of the same type as that of
        `boto3.client()` except that the client object only shares its session
        with clients created in the same thread.

        Within such a context, the returned Boto3 client uses a session with
        temporary credentials for the assumed role. That session is only shared
        with clients created in the same thread and context. When the context is
        exited, the thread reverts to a session that uses default credentials
        but is still only shared with clients created in the current thread.

        Note that direct_access_credentials() uses assumed_role_credentials()
        and therefore affects the return value in the same way.

        Caching the result of this function is not necessary and will be harmful
        if the cached value is used by a thread other than the one that called
        this function.

        :param service_name: The name of an AWS service, e.g. 's3' or 'ec2'.

        :param region_name: The name of the AWS region for the client to use
                            when requesting the service

        :param azul_logging: Whether to log the client's requests and
                             responses. Note that using DEBUG level will
                             enable logging of request bodies, which could
                             contain sensitive or secret information.
        """
        client = self.boto3_session.client(service_name, region_name=region_name)
        log.info('Allocated new Boto3 client for %r with ID %r',
                 service_name, id(client))
        if azul_logging:
            events = client.meta.events
            events.register_last(self._request_event_name, self._log_client_request)
            events.register_first(self._response_event_name, self._log_client_response)
        return client

    _request_event_name = 'before-send'
    _response_event_name = 'response-received'

    def _log_client_request(self,
                            event_name: str,
                            request: AWSPreparedRequest,
                            **_kwargs: Any
                            ) -> AWSResponse | None:
        event_name = self._shorten_event_name(event_name, self._request_event_name)
        boto3_log.info('%s:\tMaking %s request to %s',
                       event_name,
                       request.method,
                       request.url)
        message = http_body_log_message('request', request.body)
        boto3_log.info('%s:\t%s', event_name, message)
        return None

    def _log_client_response(self,
                             *,
                             event_name: str,
                             **kwargs: Any
                             ) -> AWSResponse | None:
        event_name = self._shorten_event_name(event_name, self._response_event_name)
        response, exception = kwargs['response_dict'], kwargs['exception']
        if exception is None:
            if response is None:
                boto3_log.info('%s:\tGot no response', event_name)
            else:
                boto3_log.info('%s:\tGot %s response', event_name, response['status_code'])
                message = http_body_log_message('response', response['body'])
                boto3_log.info('%s:\t%s', event_name, message)
        else:
            if response is None:
                pass  # assuming that an exception will be raised, with a traceback in the logs
            else:
                assert False, (exception, type(response))
        return None

    def _shorten_event_name(self, event_name: str, rm_prefix: str) -> str:
        prefix, _, suffix = event_name.partition('.')
        assert prefix == rm_prefix, event_name
        return suffix

    @_cache
    def resource(self, *args, azul_logging: bool = False, **kwargs):
        """
        Same as `self.client()` but for `boto3.resource()` instead of
        `boto3.client()`.
        """
        resource = self.boto3_session.resource(*args, **kwargs)
        if azul_logging:
            events = resource.meta.client.meta.events
            events.register_last(self._request_event_name, self._log_client_request)
            events.register_first(self._response_event_name, self._log_client_response)
        return resource

    def qualified_bucket_name(self,
                              bucket_name: str,
                              *,
                              deployment_name: str | None = None
                              ) -> str:
        return config.qualified_bucket_name(account_name=config.aws_account_name,
                                            region_name=self.region_name,
                                            bucket_name=bucket_name,
                                            deployment_name=deployment_name)

    @property
    def shared_bucket(self):
        return self.qualified_bucket_name(config.shared_term)

    @property
    def logs_bucket(self):
        return self.qualified_bucket_name(config.logs_term)

    @property
    def storage_bucket(self):
        """
        The bucket for manifests and the cached health status. In blue-green
        mode, both instances share the bucket of the alias.
        """
        return self.qualified_bucket_name(config.storage_term,
                                          deployment_name=config.effective_stage)

    @property
    def storage_bucket_arn(self) -> str:
        return f'arn:aws:s3:::{self.storage_bucket}'

    @property
    def mirror_bucket(self):
        return self.qualified_bucket_name(config.mirror_term,
                                          deployment_name=config.deployment_stage)

    @property
    def ma_mirror_bucket(self):
        return self.qualified_bucket_name(config.ma_mirror_term,
                                          deployment_name=config.deployment_stage)

    # An ELB account ID, which varies depending on region, is needed to specify
    # the principal in bucket policies for buckets storing LB access logs.
    #
    # https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html#access-logging-bucket-permissions
    #
    elb_region_account_id = {
        'us-east-1': '127311923021',
        'us-east-2': '033677994240',
        'us-west-1': '027434742980',
        'us-west-2': '797873946194',
        'af-south-1': '098369216593',
        'ca-central-1': '985666609251',
        'eu-central-1': '054676820928',
        'eu-west-1': '156460612806',
        'eu-west-2': '652711504416',
        'eu-south-1': '635631232127',
        'eu-west-3': '009996457667',
        'eu-north-1': '897822967062',
        'ap-east-1': '754344448648',
        'ap-northeast-1': '582318560864',
        'ap-northeast-2': '600734575887',
        'ap-northeast-3': '383597477331',
        'ap-southeast-1': '114774131450',
        'ap-southeast-2': '783225319266',
        'ap-south-1': '718504428378',
        'me-south-1': '076674570225',
        'sa-east-1': '507241528517'
    }

    def elb_access_log_bucket_policy(self,
                                     *,
                                     bucket_arn: str,
                                     path_prefix: str
                                     ) -> JSONs:
        """
        The S3 bucket policy statements needed for ELB load balancers to write
        access logs to a bucket. Note that this method returns only policy
        statements to allow for easier merging of policies.

        :param bucket_arn: the ARN of the bucket or a Terraform (TF) expression
                           yielding it. If a TF expression is passed the
                           return value of this method must be used inside TF
                           config and won't work as a plain policy.

        :param path_prefix: the path prefix of log objects, relative to the
                            bucket root. ELB appends additional prefix elements
                            at the end of the given prefix. Must not begin or
                            end in a slash.
        """
        self._validate_bucket_path_prefix(path_prefix)
        path = f'{path_prefix}/AWSLogs/{aws.account}'
        return [
            {
                'Effect': 'Allow',
                'Principal': {
                    'AWS': f'arn:aws:iam::{self.elb_region_account_id[self.region_name]}:root'
                },
                'Action': 's3:PutObject',
                'Resource': f'{bucket_arn}/{path}/*'
            },
        ]

    def s3_access_log_bucket_policy(self,
                                    *,
                                    source_bucket_arn: str,
                                    target_bucket_arn: str,
                                    path_prefix: str
                                    ) -> JSONs:
        """
        The S3 bucket policy statements needed for S3 to write server access
        logs to a bucket. Note that this method returns only policy
        statements to allow for easier merging of policies.

        :param source_bucket_arn: the ARN of the bucket that is generating logs
                                  or a Terraform (TF) expression yielding it.
                                  If a TF expression is passed, the return value
                                  of this method must be used inside TF config
                                  and won't work as a plain policy. The ARN may
                                  contain wildcards but only buckets owned by
                                  the current AWS account will match.

        :param target_bucket_arn: the ARN of the bucket to write the logs to
                                  or a Terraform (TF) expression yielding it.
                                  If a TF expression is passed, the return value
                                  of this method must be used inside TF config
                                  and won't work as a plain policy.

        :param path_prefix: the path prefix of log objects, relative to the
                            target bucket root. ELB appends additional prefix
                            elements at the end of the given prefix. Must not
                            begin or end in a slash.
        """
        self._validate_bucket_path_prefix(path_prefix)
        return [
            {
                'Effect': 'Allow',
                'Principal': {
                    'Service': 'logging.s3.amazonaws.com'
                },
                'Action': [
                    's3:PutObject'
                ],
                'Resource': f'{target_bucket_arn}/{path_prefix}/*',
                'Condition': {
                    'ArnLike': {
                        'aws:SourceArn': source_bucket_arn
                    },
                }
            }
        ]

    def _validate_bucket_path_prefix(self, prefix: str) -> None:
        assert not (prefix.startswith('/') or prefix.endswith('/')), R(
            'Path prefix must not start or end in slash', prefix)

    @property
    def monitoring_topic_name(self):
        return config.qualified_resource_name('monitoring',
                                              stage=config.main_deployment_stage)

    @property
    def sqs(self) -> SQSClient:
        return self.client('sqs', azul_logging=config.is_in_lambda)

    @property
    def sqs_resource(self) -> SQSServiceResource:
        return self.resource('sqs', azul_logging=config.is_in_lambda)

    @_cache
    def sqs_queue(self, queue_name: str) -> Queue:
        return self.sqs_resource.get_queue_by_name(QueueName=queue_name)

    #: The maximum number of SendMessage, ReceiveMessage, or DeleteMessage API
    #: calls per second supported for normal-throughput (as opposed to high-
    #: throughput) FIFO queues.
    #:
    #: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html
    #:
    sqs_fifo_rate_limit = 300

    #: In 2025, the message size limit was increased from 256 KiB to 1 MiB.
    #:
    #: https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html
    #:
    sqs_max_message_size = 1 * 1024 ** 2


aws = AWS()
del AWS
del _cache


def public_ip() -> IPv4Address:
    """
    Return the public IPv4 address of the machine running this code.
    """
    url = furl('https://checkip.amazonaws.com')
    http = http_client(log)
    response = http.request('GET', str(url))
    assert response.status == 200, R('Unexpected response', response)
    ip_address = response.data.decode().strip()
    return IPv4Address(ip_address)


class DeploymentService(HasCachedHttpClient):
    """
    A service for managing the selected deployment.
    """

    #: The number of seconds between two rounds of requests. With two apps,
    #: this keeps the requests well below the WAF's rate limit of 1,000
    #: requests per IP in five minutes.
    #:
    poll_interval = 2

    #: The number of consecutive rounds in which every response must come from
    #: the deployment. While a base path mapping propagates, a request may fail,
    #: or be answered by the API that the mapping pointed at previously.
    #:
    required_rounds = 15

    #: API Gateway's name for the empty base path of a base path mapping
    #:
    _root_base_path = '(none)'

    @cached_property
    def stage(self) -> str:
        return config.deployment_stage

    def _check_instance(self) -> tuple[Deployment, int]:
        """
        The alias and number of the selected deployment, which must be an
        instance of a deployment in blue-green mode.
        """
        deployment = config.deployment
        instance_info = deployment.instance_info
        assert instance_info is not None, R(
            'Not an instance of a deployment in blue-green mode', deployment.name)
        return instance_info

    def wait_ready(self, timeout: float):
        """
        Wait until the deployment answers at its own custom domain names.
        """
        urls = [
            f'https://{domain}/health/basic'
            for app_name in config.app_names()
            for domain in [
                config.api_lambda_domain(app_name),
                *config.api_lambda_domain_aliases(app_name)
            ]
        ]
        self._await(urls, timeout)
        log.info('The deployment %r answers at %r', self.stage, urls)

    def _await(self, urls: list[str], timeout: float):
        """
        Wait until the deployment consistently answers requests to the given
        URLs.
        """
        deadline = time.time() + timeout
        rounds = 0
        while rounds < self.required_rounds:
            assert time.time() < deadline, R(
                'Timed out waiting for the deployment to answer', self.stage, urls)
            answers = {url: self._answer(url) for url in urls}
            if all(answer == self.stage for answer in answers.values()):
                rounds += 1
            else:
                if rounds:
                    log.info('Answers reverted after %i rounds: %r', rounds, answers)
                rounds = 0
            time.sleep(self.poll_interval)

    def _answer(self, url: str) -> str | None:
        """
        The name of the deployment that answered a request to the given URL, or
        `None` if the request failed.
        """
        response = self._http_client.request('GET', url)
        if response.status == 200:
            return response.headers.get('X-Azul-Deployment')
        else:
            return None

    @cached_property
    def _alias_config(self) -> Config:
        alias, number = self._check_instance()
        return alias.config

    def go_live(self, timeout: float):
        alias, number = self._check_instance()
        api_ids = {
            app_name: self._rest_api_id(app_name)
            for app_name in config.app_names()
        }
        self._check_go_live(api_ids)
        log.info('Recording %r as the live instance', self.stage)
        aws.ssm.put_parameter(Name=config.live_instance_parameter,
                              Value=str(number),
                              Type='String',
                              Overwrite=True)
        for app_name, api_id in api_ids.items():
            for domain in self._floating_domains(app_name):
                self._map(domain, api_id)
        self._await_switch(timeout)

    def _check_go_live(self, api_ids: dict[str, str]):
        problems = []
        for app_name in config.app_names():
            for domain in self._floating_domains(app_name):
                try:
                    aws.apigateway.get_domain_name(domainName=domain)
                except aws.apigateway.exceptions.NotFoundException:
                    problems.append(f'The custom domain name {domain!r} does not exist')
        problems.extend(self._index_problems())
        for app_name in config.app_names():
            url = config.lambda_endpoint(app_name).set(path='/health/basic')
            response = self._http_client.request('GET', str(url))
            if response.status != 200:
                problems.append(f'{str(url)!r} responded with status {response.status}')
        assert not problems, R('Refusing to go live', problems)

    def _index_problems(self) -> Iterable[str]:
        # These modules import this one
        from azul.indexer.index_service import (
            IndexService,
        )
        from azul.opensearch import (
            OpenSearchClientFactory,
        )
        from azul.queues import (
            Queues,
        )
        opensearch = OpenSearchClientFactory.get()
        index_service = IndexService()
        for catalog in config.catalogs:
            for index_name in index_service.index_names(catalog):
                if not opensearch.indices.exists(index=str(index_name)):
                    yield f'Index {str(index_name)!r} does not exist'
        queues = Queues()
        total, lengths = queues.get_queue_lengths(queues.get_queues(config.indexer_queue_names))
        if total:
            yield f'The indexer queues are not empty: {lengths!r}'

    def _map(self, domain: str, api_id: str):
        current = self._mapping(domain)
        if current == (api_id, self.stage):
            log.info('%r already points at %r', domain, current)
        elif current is None:
            log.info('Creating mapping of %r to %r', domain, (api_id, self.stage))
            aws.apigateway.create_base_path_mapping(domainName=domain,
                                                    restApiId=api_id,
                                                    stage=self.stage)
        else:
            log.info('Changing mapping of %r from %r to %r',
                     domain, current, (api_id, self.stage))
            aws.apigateway.update_base_path_mapping(
                domainName=domain,
                basePath=self._root_base_path,
                patchOperations=[
                    {'op': 'replace', 'path': '/restapiId', 'value': api_id},
                    {'op': 'replace', 'path': '/stage', 'value': self.stage}
                ]
            )

    def _await_switch(self, timeout: float):
        """
        Wait until the aliases point at the instance.
        """
        urls = [
            f'https://{domain}/health/basic'
            for app_name in config.app_names()
            for domain in self._floating_domains(app_name)
        ]
        self._await(urls, timeout)
        log.info('The floating names lead to %r', self.stage)

    def detach(self, app_name: str, api_id: str, stage: str):
        """
        If the instance is live, remove the floating base path mappings of the
        given app that point at the given stage, so that the stage can be
        deleted.
        """
        if self._is_live():
            for domain in self._floating_domains(app_name):
                mapping = self._mapping(domain)
                if mapping == (api_id, stage):
                    log.info('Removing mapping of %r to %r', domain, mapping)
                    aws.apigateway.delete_base_path_mapping(domainName=domain,
                                                            basePath=self._root_base_path)
                else:
                    log.info('Leaving mapping of %r to %r', domain, mapping)
        else:
            log.info('%r is not the live instance, leaving the floating mappings alone',
                     self.stage)

    def attach(self, app_name: str, api_id: str, stage: str):
        """
        If the instance is live, create the missing floating base path mappings
        of the given app, pointing at the given stage. Existing mappings are
        left alone.
        """
        if self._is_live():
            for domain in self._floating_domains(app_name):
                mapping = self._mapping(domain)
                if mapping is None:
                    log.info('Creating mapping of %r to %r', domain, (api_id, stage))
                    aws.apigateway.create_base_path_mapping(domainName=domain,
                                                            restApiId=api_id,
                                                            stage=stage)
                else:
                    log.info('Leaving mapping of %r to %r', domain, mapping)
        else:
            log.info('%r is not the live instance, leaving the floating mappings alone',
                     self.stage)

    @property
    def live_instance(self) -> str | None:
        """
        The name of the live instance of the deployment in blue-green mode that
        the selected deployment belongs to, either as its alias or as one of its
        instances, or ``None`` if the selected deployment is stand-alone or no
        instance has been made live yet.
        """
        live_instance_info = self._live_instance_info()
        if live_instance_info is None:
            return None
        else:
            alias, number = live_instance_info
            return alias.name + str(number)

    @property
    def other_instance_state(self) -> Literal['resting', 'standby'] | None:
        """
        The state of the instance that isn't live, in the triad that the
        selected deployment belongs to, either as its alias or as one of its
        instances, or ``None`` if the selected deployment is stand-alone or no
        instance has been made live yet. The instance is standby if its
        OpenSearch domain exists, and resting otherwise.
        """
        live_instance_info = self._live_instance_info()
        if live_instance_info is None:
            return None
        else:
            alias, number = live_instance_info
            other_number = one({1, 2} - {number})
            domain = config.instance_opensearch_domains[other_number]
            try:
                response = aws.opensearch.describe_domain(DomainName=domain)
            except aws.opensearch.exceptions.ResourceNotFoundException:
                return 'resting'
            else:
                # A domain that is being deleted is still described
                return 'resting' if response['DomainStatus']['Deleted'] else 'standby'

    def _live_instance_info(self) -> tuple[Deployment, int] | None:
        """
        The alias of the triad that the selected deployment belongs to and the
        number of its live instance, or ``None`` if the selected deployment is
        stand-alone or no instance has been made live yet.
        """
        alias = config.deployment.alias
        if alias is None:
            return None
        else:
            number = self.live_instance_number(alias.name)
            return None if number is None else (alias, number)

    def live_instance_number(self, alias: str) -> int | None:
        """
        The number of the live instance of the deployment in blue-green mode
        with the given alias, or ``None`` if no instance of it has been made
        live yet, or if that deployment is stand-alone.
        """
        name = config.live_instance_parameter_for(alias)
        try:
            parameter = aws.ssm.get_parameter(Name=name)
        except aws.ssm.exceptions.ParameterNotFound:
            return None
        else:
            return int(parameter['Parameter']['Value'])

    def _is_live(self) -> bool:
        return self.live_instance == self.stage

    def rest(self):
        self._check_instance()
        assert not config.share_opensearch_domain, R(
            'The instance does not have an OpenSearch domain of its own')
        self._check_rest()
        cwd = Path(config.project_root) / 'terraform'
        subprocess.run(['make', 'validate'], cwd=cwd, check=True)
        subprocess.run(
            ['terraform', 'destroy', '-auto-approve'] + [
                arg
                for target in [
                    'aws_cloudwatch_metric_alarm.indexercachehealth',
                    'aws_cloudwatch_metric_alarm.servicecachehealth',
                    'aws_opensearch_domain.index'
                ]
                for arg in ['-target', target]
            ],
            cwd=cwd,
            check=True
        )

    def _check_rest(self):
        assert not self._is_live(), R(
            'Refusing to rest the live instance', config.live_instance_parameter)
        # A resting instance has no REST APIs, so that resting it again only
        # completes an interrupted run, if any
        api_ids = {
            api_id
            for app_name in config.app_names()
            for api_id in self._rest_api_ids(app_name)
        }
        live_domains = []
        for app_name in config.app_names():
            for domain in self._floating_domains(app_name):
                try:
                    mapping = self._mapping(domain)
                except aws.apigateway.exceptions.NotFoundException:
                    mapping = None
                if mapping is not None and mapping[0] in api_ids:
                    live_domains.append(domain)
        assert not live_domains, R(
            'Refusing to rest a live instance', live_domains)

    def _floating_domains(self, app_name: str) -> list[str]:
        """
        The floating custom domain names of the given app, as configured for
        the alias. During the migration of a deployment into blue-green mode,
        these are the domain names of the legacy instance.
        """
        alias_config = self._alias_config
        return [
            alias_config.api_lambda_domain(app_name),
            *alias_config.api_lambda_domain_aliases(app_name)
        ]

    def _rest_api_id(self, app_name: str) -> str:
        ids = self._rest_api_ids(app_name)
        assert len(ids) == 1, R(
            'Expected exactly one REST API', config.qualified_resource_name(app_name), ids)
        return ids[0]

    def _rest_api_ids(self, app_name: str) -> list[str]:
        name = config.qualified_resource_name(app_name)
        paginator = aws.apigateway.get_paginator('get_rest_apis')
        return [
            api['id']
            for page in paginator.paginate()
            for api in page['items']
            if api['name'] == name
        ]

    def _mapping(self, domain: str) -> tuple[str, str] | None:
        """
        The ID of the REST API and the name of the stage that the root base
        path mapping of the given custom domain name points at, or `None` if
        there is no such mapping.
        """
        mappings = aws.apigateway.get_base_path_mappings(domainName=domain)
        matches = [
            (mapping['restApiId'], mapping['stage'])
            for mapping in mappings.get('items', [])
            if mapping['basePath'] == self._root_base_path
        ]
        assert len(matches) <= 1, R('Ambiguous base path mappings', domain, matches)
        return matches[0] if matches else None
