import base64
from collections import (
    defaultdict,
)
from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
    Set,
)
from concurrent.futures.thread import (
    ThreadPoolExecutor,
)
from contextlib import (
    contextmanager,
)
import csv
from datetime import (
    datetime,
    timezone,
)
import gzip
import hashlib
from http.server import (
    BaseHTTPRequestHandler,
    HTTPServer,
)
from io import (
    BytesIO,
    TextIOWrapper,
)
import itertools
import json
import os
from pathlib import (
    PurePath,
)
from random import (
    Random,
    randint,
)
import re
import subprocess
import sys
import tempfile
import threading
import time
from typing import (
    Any,
    Callable,
    ClassVar,
    ContextManager,
    IO,
    Protocol,
    cast,
)
from unittest import (
    mock,
)
import uuid
import webbrowser

import attrs
import chalice.cli
from chalice.local import (
    LocalDevServer,
)
import fastavro
from fastavro.types import (
    AvroMessage,
)
from furl import (
    furl,
)
from google.cloud import (
    storage,
)
from google.oauth2 import (
    service_account,
)
import jsonschema
from more_itertools import (
    first,
    grouper,
    one,
    only,
)
from openapi_spec_validator import (
    validate,
)
import opensearchpy
import urllib3
from urllib3 import (
    BaseHTTPResponse,
)

from azul import (
    CatalogName,
    Config,
    config,
)
from azul.azulclient import (
    AzulClient,
    AzulClientNotificationError,
)
from azul.chalice import (
    AzulChaliceApp,
)
from azul.csp import (
    CSP,
)
from azul.deployment import (
    aws,
    public_ip,
)
from azul.drs import (
    AccessMethod,
    CompactDRSURI,
    DRSURI,
    HostBasedDRSURI,
)
from azul.http import (
    DefaultRetryHttpClient,
    HasCachedHttpClient,
    HttpClient,
    HttpClientDecorator,
    http_client,
    raise_on_status,
)
from azul.indexer import (
    SourcedBundleFQID,
)
from azul.indexer.cache_service import (
    CacheService,
    ConcurrentCacheFetchError,
    RateLimitingCacheService,
    RetryingCacheService,
    UrlCacheService,
)
from azul.indexer.document import (
    EntityReference,
    EntityType,
)
from azul.indexer.index_service import (
    IndexService,
)
from azul.indexer.mirror_service import (
    MirrorService,
)
from azul.lib import (
    cache,
    cached_property,
    false,
    mutable_furl,
)
from azul.lib.collections import (
    alist,
    lookup,
)
from azul.lib.iterators import (
    find_range,
)
from azul.lib.json_freeze import (
    freeze,
)
from azul.lib.strings import (
    redact,
)
from azul.lib.time import (
    parse_dcp2_datetime,
)
from azul.lib.types import (
    JSON,
    JSONs,
    json_bool,
    json_dict,
    json_element_dicts,
    json_element_mappings,
    json_element_strings,
    json_float,
    json_int,
    json_list,
    json_mapping,
    json_sequence,
    json_sequence_of_mappings,
    json_str,
    not_none,
    optional,
)
from azul.logging import (
    configure_test_logging,
    get_test_logger,
)
from azul.modules import (
    load_app_module,
    load_script,
)
from azul.oauth2 import (
    CredentialedClient,
    OAuth2Client,
)
from azul.opensearch import (
    OpenSearchClientFactory,
)
from azul.plugins import (
    File,
    ManifestFormat,
    MetadataPlugin,
    RepositoryPlugin,
)
from azul.plugins.metadata.anvil.bundle import (
    EntityLink,
)
from azul.plugins.repository.tdr_anvil import (
    BundleType,
    TDRAnvilBundleFQID,
)
from azul.queues import (
    SQSMessage,
)
from azul.service.async_manifest_service import (
    AsyncManifestService,
    Token,
)
from azul.service.manifest_controller import (
    ManifestController,
)
from azul.service.manifest_service import (
    CurlManifestGenerator,
    ManifestGenerator,
)
from azul.service.user_service import (
    UserService,
)
from azul.source import (
    Prefix,
    Source,
    SourceConfig,
    SourceRef,
    SourceSpec,
)
from azul.terra import (
    ServiceAccountCredentialsProvider,
    TDRClient,
    TDRSourceRef,
    TDRSourceSpec,
)
from azul_test_case import (
    AzulTestCase,
)

log = get_test_logger(__name__)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging(log)
    IndexingIntegrationTest.early_setup()


class ReadableFileObject(Protocol):

    def read(self, amount: int) -> bytes: ...

    def seek(self, amount: int) -> Any: ...


def avro_record(message: AvroMessage) -> dict[str, Any]:
    assert isinstance(message, dict), type(message)
    assert all(isinstance(k, str) for k in message.keys()), message.keys()
    return message


GET = 'GET'
HEAD = 'HEAD'
PUT = 'PUT'
POST = 'POST'
PATCH = 'PATCH'


class IntegrationTestCase(AzulTestCase, HasCachedHttpClient):

    def _create_http_client(self) -> HttpClient:
        # Since integration tests use deployed application infrastructure, we do
        # expect transient I/O errors and rely on urllib3's defaults for
        # handling those. However, we do not typically expect 5xx status errors
        # as these often indicate situations in which a 4xx response would be
        # warranted. We accept the occassional IT failure due to legitimate,
        # transient 5xx responses. ITs are required to explicitly assert the
        # expected response so we don't rely on the client raising an exception.
        #
        # A 307 is different. The service returns one when an internal request
        # to Terra times out, as an instruction to repeat the request. Like any
        # other client of the service, the IT honors that instruction.
        #
        return DefaultRetryHttpClient(
            super()._create_http_client(),
            retries=urllib3.util.Retry(status=5,
                                       status_forcelist={307},
                                       raise_on_status=False)
        )

    @cached_property
    def azul_client(self):
        return AzulClient()

    def setUp(self) -> None:
        super().setUp()
        pinned_seed = only(
            int(m.group(1))
            for flag in config.it_flags
            if (m := re.fullmatch(r'seed=(.*)', flag)) is not None
        )
        if pinned_seed is None:
            self.random_seed = randint(0, sys.maxsize)
            log.info('Using random seed %r', self.random_seed)
        else:
            self.random_seed = pinned_seed
            log.info('Using pinned seed %r', self.random_seed)
        # All random operations should be made using this seed so that test
        # results are deterministically reproducible
        self.random = Random(self.random_seed)


class SourceSelectingIntegrationTest(IntegrationTestCase):

    def repository_plugin(self, catalog: CatalogName) -> RepositoryPlugin:
        return self.azul_client.repository_plugin(catalog)

    def _ma_sources(self, catalog: CatalogName) -> set[SourceSpec]:
        return set()

    def _select_source(self,
                       catalog: CatalogName,
                       *,
                       public: bool | None = None,
                       mirror: bool = False,
                       ) -> Source | None:
        """
        Choose an indexed source at random.

        :param catalog: The name of the catalog to select a source from.

        :param public: If none (as by default), allow the source to be either
                       public or non-public. If true, choose a public source, or
                       raise an `AssertionError` if the catalog contains no
                       public sources. If false, choose a non-public source, or
                       return `None` if the catalog contains no non-public
                       sources.

        :param mirror: If true, choose a source where the `no_mirror` flag is
                       not present, or return `None` if the catalog contains no
                       such source. If false, choose a source regardless of
                       whether this flag is present.
        """
        plugin = self.repository_plugin(catalog)
        sources = plugin.sources

        ma_sources = self._ma_sources(catalog)
        self.assertIsSubset(ma_sources, sources.keys())

        def _filter(source: tuple[SourceSpec, SourceConfig]) -> bool:
            if public is None:
                valid = True
            elif public is True:
                valid = source[0] not in ma_sources
            elif public is False:
                valid = source[0] in ma_sources
            else:
                assert False, public
            if mirror:
                valid &= source[1].mirror
            return valid

        sources = dict(filter(_filter, sources.items()))

        if len(sources) == 0:
            assert public is False, 'An IT catalog must contain at least one public source'
            return None
        else:
            source, config = self.random.choice(sorted(sources.items()))
            return Source(ref=plugin.resolve_source(source), config=config)


class IndexingIntegrationTest(SourceSelectingIntegrationTest):
    """
    An integration test case that tests indexing of public and managed-access
    metadata from a random selection of bundles, and the expected effects on the
    service API. This is our main integration test case.
    """

    #: A vanilla urllib3 HTTP client without authentication or any of the
    #: special retry behaviour that we employ for Terra services. Note that
    #: IT-specific retries are configured explicitly for each request, no matter
    #: which client is used, in the :py:meth:`_get_url_unchecked` method.
    #:
    _plain_http: HttpClient

    #: Depending on the authorization context, this is either the same client as
    #: the one refered to by the attribute above, or a client that sends an
    #: access token — whose access token also depends on the context. Note that
    #: IT-specific retries are configured explicitly for each request, no matter
    #: which client is used, in the :py:meth:`_get_url_unchecked` method.
    #:
    _http: HttpClient

    _user_access_token: ClassVar[str]

    #: The identity of the user the above access token belongs to, as defined
    #: by :class:`UserService`
    #:
    _user_identity: ClassVar[str]

    @classmethod
    def early_setup(cls) -> None:
        # Getting a user access token requires user intervention. We'll get it
        # out of the way early so that the rest of the IT can run unattended.
        # See the documentation on the `unattended` flag in environment.py for
        # more information.
        if 'unattended' not in config.it_flags:
            cls._user_access_token = cls.__user_access_token()
            token_info = OAuth2Client().token_info(cls._user_access_token)
            cls._user_identity = UserService()._token_identity(token_info)

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        # On GitLab, the runner's NAT gateway IPs are already in the WAF IP set
        # by virtue of Terraform, so no on-the-fly exemption is needed.
        if 'CI_JOB_TOKEN' not in os.environ:
            cls.enterClassContext(IntegrationTestRateLimitExemption())

    def setUp(self) -> None:
        super().setUp()
        self._plain_http = self._http_client
        self._http = self._plain_http

    @property
    def index_queue_service(self):
        return self.azul_client.index_queue_service

    @property
    def repository_service(self):
        return self.azul_client.repository_service

    @cache
    def metadata_plugin(self, catalog: CatalogName) -> MetadataPlugin:
        return MetadataPlugin.load(catalog).create()

    @cached_property
    def _tdr_client(self) -> TDRClient:
        return TDRClient.for_indexer()

    @cached_property
    def _public_tdr_client(self) -> TDRClient:
        return TDRClient.for_anonymous_user()

    @cached_property
    def _unregistered_tdr_client(self) -> TDRClient:
        tdr = TDRClient(
            credentials_provider=ServiceAccountCredentialsProvider(
                service_account=config.ServiceAccount.unregistered
            )
        )
        email = tdr.service_account_credentials.service_account_email
        self.assertFalse(tdr.is_registered(),
                         f'The "unregistered" service account ({email!r}) has '
                         f'been registered')
        # The unregistered service account should not have access to any sources
        with self.assertRaises(AssertionError) as cm:
            tdr.list_snapshots()
        msg = str(cm.exception)
        expected_msg_prefix = f'The service account (SA) {email!r} is not authorized'
        self.assertEqual(expected_msg_prefix, msg[:len(expected_msg_prefix)])
        return tdr

    @cached_property
    def managed_access_sources_by_catalog(self
                                          ) -> dict[CatalogName, set[TDRSourceRef]]:
        public_sources = self._public_tdr_client.list_snapshots()
        all_sources = self._tdr_client.list_snapshots()
        configured_sources = {
            catalog: self.repository_plugin(catalog).sources
            for catalog in config.integration_test_catalogs
            if config.is_tdr_enabled(catalog)
        }
        managed_access_sources: dict[CatalogName, set[TDRSourceRef]] = {
            catalog: set() for catalog in config.catalogs
        }
        for catalog, sources in configured_sources.items():
            for spec, _ in sources.items():
                assert isinstance(spec, TDRSourceSpec), spec
                source_id = one(
                    id
                    for id, snapshot in all_sources.items()
                    if snapshot['name'] == spec.name
                )
                if source_id not in public_sources:
                    ref = TDRSourceRef(id=source_id, spec=spec, prefix=None)
                    managed_access_sources[catalog].add(ref)
        return managed_access_sources

    def _ma_sources(self, catalog: CatalogName) -> set[SourceSpec]:
        return {
            source.spec
            for source in self.managed_access_sources_by_catalog[catalog]
        }

    @contextmanager
    def subTest(self, msg: Any = None, **params: Any):
        log.info('Beginning sub-test [%s] %r', msg, params)
        with super().subTest(msg, **params):
            try:
                yield
            except BaseException:
                log.info('Failed sub-test [%s] %r', msg, params)
                raise
            else:
                log.info('Successful sub-test [%s] %r', msg, params)

    def test_catalog_listing(self):
        response = self._check_endpoint(GET, '/index/catalogs')
        response = json.loads(response)
        self.assertEqual(config.default_catalog, response['default_catalog'])
        self.assertIn(config.default_catalog, response['catalogs'])
        # Test the classification of catalogs as internal or not, other
        # response properties are covered by unit tests.
        expected = {
            catalog.name: catalog.internal
            for catalog in config.catalogs.values()
        }
        actual = {
            catalog_name: catalog['internal']
            for catalog_name, catalog in response['catalogs'].items()
        }
        self.assertEqual(expected, actual)

    def test_snapshot_listing(self):
        """
        Test with small page sizes to make sure paging works.
        """
        # Without a filter, the test takes so long that there's a real risk of
        # failure due to new snapshots being added mid-test.
        snapshot_filters_by_deployment = {
            'tempdev': 'anvil_',  # ~5 snapshots
            'anvildev': 'anvil_',  # ~5 snapshots
            'dev': 'hca_dev_5',  # ~10 snapshots
            'anvilprod': 'anvil_page_',  # ~13 snapshots
            'prod': '_dcp37'  # ~13 snapshots
        }
        filter = snapshot_filters_by_deployment[config.main_deployment_stage]
        for page_size in 1, 2:
            with self.subTest(page_size=page_size):
                with mock.patch.object(TDRClient, 'page_size', page_size):
                    paged_snapshots = self._tdr_client.list_snapshots(filter=filter)
                snapshots = self._tdr_client.list_snapshots(filter=filter)
                self.assertLess(len(snapshots), 20)
                # Show that multiple pages were fetched, via the pigeonhole
                # principle, and under the assumption that the TDR client
                # correctly implements paging, and doesn't, for example, ignore
                # the page size parameter. This test is designed to detect
                # problems in the server-side implementation of paging, or our
                # understanding of it. There is a unit test
                # (test_list_snapshots_paging) dedicated to ensuring that the
                # client-side implementation of paging is correct.
                self.assertGreater(len(paged_snapshots), page_size)
                self.assertEqual(snapshots, paged_snapshots)

    def test_indexing(self):
        @attrs.define(kw_only=True)
        class Catalog:
            name: CatalogName
            bundles: set[SourcedBundleFQID]
            notifications: list[SQSMessage]
            public_source: SourceRef
            ma_source: SourceRef | None

        flags = config.it_flags
        index, delete, mirror = [
            'no_' + flag not in flags
            for flag in ['index', 'delete', 'mirror']
        ]

        self._assert_queues_empty(config.indexer_fail_queue_names)
        if index:
            self._reset_indexer()
        else:
            log.warning('Will skip indexing due to overriding IT flag.')

        catalogs: list[Catalog] = []
        for catalog in config.integration_test_catalogs.values():
            if index:
                public_source = not_none(self._select_source(
                    catalog.name,
                    public=True,
                    # If test_mirroring is run for the catalog, ensure that the
                    # source is not flagged as no_mirror so that we can test
                    # downloading a mirrored file
                    mirror=mirror and self._mirror_service(catalog.name).may_mirror()
                )).ref
                ma_source = self._select_source(catalog.name, public=False)
                ma_source = None if ma_source is None else ma_source.ref
                sources = alist(public_source, ma_source)
                notifications, fqids = self._prepare_notifications(catalog.name, sources)
            else:
                with self._service_account_credentials:
                    fqids = self._get_indexed_bundles(catalog.name)
                indexed_sources = {fqid.source for fqid in fqids}
                ma_sources = self.managed_access_sources_by_catalog[catalog.name]
                ma_source_ids = {s.id for s in ma_sources}
                public_source = one(s for s in indexed_sources if s.id not in ma_source_ids)
                ma_source = only(s for s in indexed_sources if s.id in ma_source_ids)
                notifications = []
            catalogs.append(Catalog(name=catalog.name,
                                    bundles=fqids,
                                    notifications=notifications,
                                    public_source=public_source,
                                    ma_source=ma_source))

        if index:
            service = self.index_queue_service
            for catalog in catalogs:
                service.queue_notifications(catalog.notifications)
            self.azul_client.wait_for_indexer()
            self._assert_queues_empty(config.indexer_fail_queue_names)
            for catalog in catalogs:
                self._assert_catalog_complete(catalog=catalog.name,
                                              bundle_fqids=catalog.bundles)
                self._test_single_entity_response(catalog=catalog.name)

        # Mirroring precedes the tests that download files because a file from
        # a requester-pays source can only be downloaded once it is mirrored.
        if mirror and config.enable_mirroring:
            mirror_states = self._test_mirroring(delete=delete)
        else:
            mirror_states = {}

        requester_pays = config.tdr_requester_pays_project is not None

        for catalog in catalogs:
            self._test_manifest(catalog.name)
            self._test_manifest_tagging_race(catalog.name)
            # The only way this test knows to fail a generation is to fail the
            # Lambda function that performs it, which trips the alarm on that
            # function's CloudWatch error metric. Luckily, the alarm only
            # exists where monitoring is enabled so we can run this test in the
            # deployments where it isn't.
            if config.disable_monitoring:
                self._test_transient_manifest_failure(catalog.name)
            mirror_state = mirror_states.get(catalog.name)
            mirrored_file = None if mirror_state is None else mirror_state.file
            if mirrored_file is None and requester_pays:
                # FIXME: Cover the curl manifest when nothing was mirrored
                #        https://github.com/DataBiosphere/azul/issues/8095
                pass
            else:
                self._test_curl_manifest(catalog.name, mirrored_file)
            self._test_drs(catalog.name)
            self._test_repository_files(catalog.name)
            self._test_summary(catalog.name)
            self._test_managed_access(catalog=catalog.name,
                                      public_source=catalog.public_source,
                                      ma_source=catalog.ma_source)

        if mirror and config.enable_mirroring:
            self._sweep_mirrored_files(mirror_states)
            if delete:
                self._delete_mirrored_files(mirror_states)

        if index and delete:
            # FIXME: Test delete notifications
            #        https://github.com/DataBiosphere/azul/issues/3548
            if false() and config.enable_bundle_notifications:
                with self._service_account_credentials:
                    for catalog in catalogs:
                        self._assert_catalog_empty(catalog.name)
        else:
            log.warning('Will skip deletions due to overriding IT flag')

        self._test_other_endpoints()
        self._test_concurrent_cache()

    def _reset_indexer(self):
        # While it's OK to erase the integration test catalog, the queues are
        # shared by all catalogs and we can't afford to trash them in a stable
        # deployment like production.
        self.azul_client.reset_indexer(catalogs=config.integration_test_catalogs,
                                       # Can't purge the queues in stable deployment as
                                       # they may contain work for non-IT catalogs.
                                       purge_queues=not config.deployment.is_stable,
                                       delete_indices=True,
                                       create_indices=True)

    def _test_other_endpoints(self):
        catalog = config.default_catalog
        if config.is_hca_enabled(catalog):
            bundle_index, project_index = 'bundles', 'projects'
        elif config.is_anvil_enabled(catalog):
            bundle_index, project_index = 'biosamples', 'datasets'
        else:
            assert False, catalog
        service_paths = {
            '/': None,
            '/openapi.json': None,
            # the version endpoint is tested separately
            '/index/summary': None,
            f'/index/{bundle_index}': {
                'filters': json.dumps(self._fastq_filter(catalog))
            },
            f'/index/{project_index}': {'size': 25}
        }
        service_routes = (
            (config.service_endpoint, path, args)
            for path, args in service_paths.items()
        )
        health_endpoints = (
            config.service_endpoint,
            config.indexer_endpoint
        )
        health_paths = (
            '',  # default keys for lambda
            '/',  # all keys
            '/basic',
            '/opensearch',
            '/queues',
            '/progress',
            '/api_endpoints',
            '/other_lambdas'
        )
        health_routes = (
            (endpoint, '/health' + path, None)
            for endpoint in health_endpoints
            for path in health_paths
        )
        for endpoint, path, args in [*service_routes, *health_routes]:
            with self.subTest('other_endpoints', endpoint=endpoint, path=path, args=args):
                self._check_endpoint(GET, path, args=args, endpoint=endpoint)

    def _test_concurrent_cache(self):
        with self.subTest('concurrent_cache'):
            catalog = first(config.integration_test_catalogs)
            entity_types = list(self.metadata_plugin(catalog).exposed_indices)
            num_threads_per_endpoint = 8

            rate_limiting: bool
            retrying: bool
            for rate_limiting, retrying in itertools.product([False, True], repeat=2):
                with self.subTest(rate_limiting=rate_limiting, retrying=retrying):
                    cache = CacheService(expiration=60, lock_expiration=30)
                    if rate_limiting:
                        cache = RateLimitingCacheService(inner=cache, max_slots=1)
                    if retrying:
                        cache = RetryingCacheService(inner=cache, num_retries=13, retry_delay=10.0)
                    service = UrlCacheService(inner=cache, http_client=self._http_client)

                    assignments: list[tuple[EntityType, furl]] = []
                    for entity_type in entity_types:
                        url = config.service_endpoint.set(path=('index', entity_type),
                                                          args=dict(catalog=catalog,
                                                                    size='1',
                                                                    filters=json.dumps({})))
                        for _ in range(num_threads_per_endpoint):
                            assignments.append((entity_type, url))
                    self.random.shuffle(assignments)
                    # Isolate this subtest's cache entries from those of the
                    # previous subtests and runs, which request the same URLs
                    headers = {'X-Azul-Test-Nonce': str(uuid.uuid4())}

                    def worker(url: furl) -> BaseHTTPResponse:
                        while True:
                            try:
                                return service.get_url(url, headers)
                            except ConcurrentCacheFetchError:
                                if retrying:
                                    self.assertFalse(retrying, 'Unexpected ConcurrentCacheFetchError')
                                time.sleep(5)

                    results: dict[EntityType, list[BaseHTTPResponse]] = defaultdict(list)
                    errors: list[BaseException] = []
                    executor = ThreadPoolExecutor(max_workers=len(assignments))
                    try:
                        futures = [
                            (entity_type, executor.submit(worker, url))
                            for entity_type, url in assignments
                        ]
                        for entity_type, future in futures:
                            e = future.exception(timeout=120)
                            if e is None:
                                results[entity_type].append(future.result())
                            else:
                                errors.append(e)
                    except BaseException:
                        executor.shutdown(wait=False, cancel_futures=True)
                        raise
                    else:
                        executor.shutdown()
                    self.assertEqual([], errors)
                    for entity_type, responses in results.items():
                        with self.subTest(entity_type=entity_type):
                            self.assertEqual(len(responses), num_threads_per_endpoint)
                            request_ids = {r.headers['x-amzn-RequestId'] for r in responses}
                            self.assertEqual(len(request_ids), 1)

    def _test_manifest(self, catalog: CatalogName):
        supported_formats = self.metadata_plugin(catalog).manifest_formats
        assert supported_formats
        for format in [None, *supported_formats]:
            filters = self._manifest_filters(catalog)
            execution_ids = set()
            coin_flip = bool(self.random.getrandbits(1))
            for i, fetch in enumerate([coin_flip, coin_flip, not coin_flip]):
                with self.subTest('manifest', catalog=catalog, format=format, i=i, fetch=fetch):
                    args = dict(catalog=catalog, filters=json.dumps(filters))
                    if format is None:
                        format = first(supported_formats)
                    else:
                        args['format'] = format.value

                    # Wrap self._get_url to collect the responses received by
                    # _check_endpoint as it follows the redirect dance resulting
                    # from the initial manifest request
                    _get_url = self._get_url
                    responses = list()

                    def get_url(*args, **kwargs):
                        response = _get_url(*args, **kwargs)
                        # Stash the response for later validation. Validating
                        # the response immediately would risk re-entering the
                        # wrapper if the validator made some other request.
                        responses.append(response)
                        return response

                    with mock.patch.object(self, '_get_url', new=get_url):
                        # Make multiple identical concurrent requests to test
                        # the idempotence of manifest generation, and its
                        # resilience against DOS attacks.

                        def worker(_):
                            return self._check_endpoint(PUT, '/manifest/files', args=args, fetch=fetch)

                        num_workers = 3
                        with ThreadPoolExecutor(max_workers=num_workers) as tpe:
                            manifests = list(tpe.map(worker, range(num_workers)))

                    self.assertEqual(num_workers, len(manifests))
                    for manifest in manifests:
                        self._manifest_validators[format](catalog, manifest)

                    execution_ids.update(self._manifest_execution_ids(responses))
                    bucket, key = one(self._manifest_objects(responses))
                    if i == 0:
                        aws.s3.delete_object(Bucket=bucket, Key=key)
                        # One execution to generate the manifest
                        self.assertEqual(1, len(execution_ids))
                    elif i == 1:
                        # One more execution to re-generate the manifest
                        self.assertEqual(2, len(execution_ids))
                    elif i == 2:
                        # Only fetch mode changed, cached manifest will be used,
                        # and no additional executions are expectect
                        self.assertEqual(2, len(execution_ids))
                    else:
                        assert False

    def _manifest_filters(self, catalog: CatalogName, lower_bound: int = 0) -> JSON:
        # IT catalogs with just one public source are always indexed completely
        # if that source contains less than the minimum number of bundles
        # required. So regardless of any randomness employed by this test,
        # manifests derived from these catalogs will always be based on the same
        # content hash. Since the resulting reuse of cached manifests interferes
        # with this test, we need another means of randomizing the manifest key:
        # a random but all-inclusive filter. The default lower bound keeps the
        # filter all-inclusive; a negative one selects the same files while
        # sabotaging the generation.
        tibi_byte = 1024 ** 4
        return {
            self._file_size_facet(catalog): {
                'within': [[lower_bound, tibi_byte + self.random.randint(0, tibi_byte)]]
            }
        }

    def _test_transient_manifest_failure(self, catalog: CatalogName):
        """
        A manifest generation that failed transiently, e.g. due to a network
        outage, must be recoverable. Requesting the manifest again should start
        another execution, which should succeed and yield the manifest, instead
        of handing out a token for the execution that failed, as that would fail
        the request again for as long as the manifest key stays the same.
        """
        format = first(self.metadata_plugin(catalog).manifest_formats)
        # The sentinel lower bound causes the first generation to fail
        sentinel = ManifestController.integration_test_sabotage_sentinel
        filters = self._manifest_filters(catalog, lower_bound=sentinel)
        args = {
            'catalog': catalog,
            'format': format.value,
            'filters': json.dumps(filters)
        }
        url = mutable_furl(url=config.service_endpoint,
                           path='/manifest/files',
                           args=args)
        url.path.segments.insert(0, 'fetch')
        with self.subTest('transient_manifest_failure', catalog=catalog):
            token = self._await_manifest_failure(url)
            self.assertEqual(0, token.iteration)

            # Only the first attempt is sabotaged, so the next request must
            # produce the manifest, by way of another execution
            responses: list[urllib3.HTTPResponse] = []
            _get_url = self._get_url

            def get_url(*args, **kwargs):
                response = _get_url(*args, **kwargs)
                responses.append(response)
                return response

            with mock.patch.object(self, '_get_url', new=get_url):
                manifest = self._check_endpoint(PUT,
                                                '/manifest/files',
                                                args=args,
                                                fetch=True)
            self._manifest_validators[format](catalog, manifest)
            self.assertEqual({(token.generation_id, 1)},
                             self._manifest_execution_ids(responses))

    def _await_manifest_failure(self, url: furl) -> Token:
        """
        Request the manifest at the given URL of the `fetch` variant of the
        endpoint and wait for the execution that the request started to fail.
        Returns the token naming that execution.

        The failure is observed on the execution instead of by polling the
        token, because a client polling the token of a failed execution still
        gets a 500. That part is unchanged by the fix under test, and the HTTP
        client used here retries and then raises on a 500 anyway.
        """
        response = self._get_url(PUT, url)
        body = json.loads(response.data)
        self.assertEqual(301, body['Status'], body)
        token = Token.decode(furl(body['Location']).path.segments[-1])
        service = AsyncManifestService()
        execution_name = service.execution_name(token.generation_id,
                                                token.iteration)
        execution_arn = service.execution_arn(execution_name)
        status, deadline = 'RUNNING', time.time() + 60
        while status == 'RUNNING':
            self.assertLess(time.time(), deadline, execution_arn)
            time.sleep(1)
            execution = aws.stepfunctions.describe_execution(executionArn=execution_arn)
            status = execution['status']
        self.assertEqual('FAILED', status)
        return token

    @cached_property
    def _manifest_validators(self) -> dict[ManifestFormat, Callable[[str, bytes], None]]:
        return {
            ManifestFormat.compact: self._check_compact_manifest,
            ManifestFormat.terra_pfb: self._check_terra_pfb_manifest,
            ManifestFormat.curl: self._check_curl_manifest,
            ManifestFormat.verbatim_jsonl: self._check_jsonl_manifest,
            ManifestFormat.verbatim_pfb: self._check_terra_pfb_manifest
        }

    def _manifest_formats(self, catalog: CatalogName) -> Sequence[ManifestFormat]:
        supported_formats = self.metadata_plugin(catalog).manifest_formats
        assert supported_formats
        return supported_formats

    def _test_manifest_tagging_race(self, catalog: CatalogName):
        supported_formats = self._manifest_formats(catalog)
        for format in [ManifestFormat.compact, ManifestFormat.curl]:
            if format in supported_formats:
                with self.subTest('manifest_tagging_race', catalog=catalog, format=format):
                    filters = self._manifest_filters(catalog)
                    manifest_url = config.service_endpoint.set(path='/manifest/files',
                                                               args=dict(catalog=catalog,
                                                                         filters=json.dumps(filters),
                                                                         format=format.value))
                    method = PUT
                    responses = []
                    while True:
                        response = self._get_url(method, manifest_url)
                        if response.status == 301:
                            responses.append(response)
                            # Request the same manifest without following the
                            # redirect in order to expose a potential race
                            # condition that causes an untagged manifest object.
                            # The race condition could happen when a step
                            # function execution has finished generating a
                            # manifest object but is still in the process of
                            # tagging it.
                            #
                            # The more often we make these requests, the more
                            # likely it is that we catch the execution in this
                            # racy state. However, we still have to throttle the
                            # requests in order to prevent tripping the WAF rate
                            # limit.
                            rate_limit = config.waf_rate_limit
                            time.sleep(rate_limit.period / rate_limit.value)
                        elif response.status == 302:
                            responses.append(response)
                            method, manifest_url = GET, furl(response.headers['Location'])
                        else:
                            assert response.status == 200, response
                            self._manifest_validators[format](catalog, response.data)
                            break

                    execution_ids = self._manifest_execution_ids(responses)
                    self.assertEqual(1, len(execution_ids))

    def _manifest_execution_ids(self,
                                responses: list[urllib3.HTTPResponse]
                                ) -> set[tuple[uuid.UUID, int]]:
        urls = self._manifest_urls(responses, status=301)
        tokens = {Token.decode(url.path.segments[-1]) for url in urls}
        execution_ids = {token.execution_id for token in tokens}
        return execution_ids

    def _manifest_objects(self,
                          responses: list[urllib3.HTTPResponse]
                          ) -> set[tuple[str, str]]:
        urls = self._manifest_urls(responses, status=302)
        return {
            (url.path.segments[0], '/'.join(url.path.segments[1:]))
            for url in urls
            if url.netloc == 's3.amazonaws.com' and url.scheme == 'https'
        }

    def _manifest_urls(self,
                       responses: list[urllib3.HTTPResponse],
                       *,
                       status: int
                       ) -> list[furl]:
        urls: list[furl] = []
        for response in responses:
            if response.status == 200:
                if response.headers['Content-Type'] == 'application/json':
                    body = json.loads(response.data)
                    if body['Status'] == status:
                        urls.append(furl(body['Location']))
            elif response.status == status:
                urls.append(furl(response.headers['Location']))
        return urls

    def _test_curl_manifest(self,
                            catalog: CatalogName,
                            inner_file: JSON | None
                            ) -> None:
        supported_formats = self._manifest_formats(catalog)
        if ManifestFormat.curl in supported_formats:
            with self.subTest('curl_manifest', catalog=catalog):
                if 'unattended' in config.it_flags:
                    credentials = self._service_account_credentials
                else:
                    credentials = self._user_credentials
                with credentials:
                    if inner_file is None:
                        max_size = 512 * 2 ** 20
                        outer_file, inner_file = self._get_one_file(catalog,
                                                                    max_size=max_size,
                                                                    downloadable=True)
                    file_uuid = lookup(inner_file, 'document_id', 'uuid')
                    special_fields = self.metadata_plugin(catalog).special_fields
                    filters = {special_fields.file_uuid.name: {'is': [file_uuid]}}
                    if config.is_anvil_enabled(catalog):
                        expected_path = self._file_download_path(catalog, filters)
                    else:
                        expected_path = None
                    manifest_url = mutable_furl(
                        url=config.service_endpoint,
                        path='/manifest/files',
                        args=dict(catalog=catalog,
                                  filters=json.dumps(filters),
                                  format=ManifestFormat.curl.value)
                    )
                    method = PUT
                    while True:
                        response = self._get_url_unchecked(method, manifest_url)
                        if response.status == 302:
                            break
                        else:
                            self.assertEqual(response.status, 301)
                            time.sleep(float(response.headers['Retry-After']))
                            manifest_url = furl(response.headers['Location'])
                            method = GET
                command_lines = self._curl_manifest_command_lines(response.data)
                bash_command = command_lines[-1]
                with tempfile.TemporaryDirectory() as tmpdir:
                    log.info('Running %r in %r', redact(bash_command), tmpdir)
                    result = subprocess.run(bash_command,
                                            shell=True,
                                            executable='bash',
                                            cwd=tmpdir,
                                            timeout=600)
                    self.assertEqual(0, result.returncode)
                    paths = [
                        os.path.relpath(os.path.join(dirpath, filename), tmpdir)
                        for dirpath, _, filenames in os.walk(tmpdir)
                        for filename in filenames
                    ]
                    self.assertEqual(1, len(paths))
                    if expected_path is not None:
                        self.assertEqual(expected_path, one(paths))

    def _file_download_path(self, catalog: CatalogName, filters: JSON) -> str:
        """
        The path the file matching the given filters is expected to be
        downloaded to, relative to the directory `curl` is run in. The filter
        must match exactly one file entity.
        """
        hit = one(self._get_entities(catalog, 'files', filters=filters))
        dataset = one(json_element_mappings(hit['datasets']))
        title = one(json_element_strings(dataset['title']))
        file_path = json_str(one(json_element_mappings(hit['files']))['file_path'])
        return CurlManifestGenerator._sanitize_path('/'.join([title, file_path]))

    def _get_one_mirrorable_file(self,
                                 catalog: CatalogName
                                 ) -> tuple[File, SourceRef, JSON]:
        plugin = self.repository_plugin(catalog)
        with self._public_service_account_credentials:
            # This depends on the indexing test choosing a public source that
            # is not flagged as no_mirror. It's possible that we selected a
            # source with no files below the mirror limit, in which case the
            # test will fail. For now, we consider that to be an acceptable risk
            # given the cost associated with mirroring larger files.
            max_size = config.catalogs[catalog].mirror_limit
            outer_file, inner_file = self._get_one_file(catalog, max_size=max_size)
        # Order matters here because sha256 is present in the file response for
        # AnVIL, but is always set to the empty string
        file_digest = json_str(lookup(inner_file, 'file_md5sum', 'sha256'))
        source = one(json_element_mappings(outer_file['sources']))
        # In principle, we could use the entire digest here, but Prefix only
        # allows up to 8 chars because it can be used with UUIDs
        prefix = Prefix(common=file_digest[:8], partition=0)
        source = self._source_from_response(catalog, source)
        # FIXME: Avoid use of plugin, instantiate file from hit instead
        #        https://github.com/DataBiosphere/azul/issues/7615
        files = plugin.list_files(source.with_prefix(prefix), prefix=prefix.common)
        # Multiple files may have the same contents and therefore the same
        # digest. In AnVIL snapshot `CMG_Sample_1_20230225_ANV5_20251203111`,
        # *every* file has the same digest.
        file = first(file for file in files if file.digest.value == file_digest)
        return file, source, inner_file

    def _get_one_file(self,
                      catalog: CatalogName,
                      *,
                      max_size: int | None = None,
                      downloadable: bool | None = None
                      ) -> tuple[JSON, JSON]:
        # Try to filter for an easy-to-parse format to verify its contents
        file_size_facet = self._file_size_facet(catalog)
        for s1, filters in [('FASTQ', self._fastq_filter(catalog)), ('any', {})]:
            if max_size is None:
                s2 = 'of any size'
            else:
                s2 = f'up to {max_size} bytes in size'
                filters = {
                    **filters,
                    file_size_facet: {
                        'within': [[1, max_size]],
                    }
                }
            log.info('Looking for %s files %s', s1, s2)
            response = self._check_endpoint(method=GET,
                                            path='/index/files',
                                            args=dict(catalog=catalog,
                                                      filters=json.dumps(filters),
                                                      size=1 if downloadable is None else 100,
                                                      order='asc',
                                                      sort=file_size_facet))
            for outer_file in json.loads(response)['hits']:
                inner_files: JSONs = outer_file['files']
                inner_file = one(inner_files)
                if downloadable is None:
                    return outer_file, inner_file
                else:
                    if downloadable == self._downloadable(inner_file):
                        return outer_file, inner_file
        self.fail('No files found')

    def _downloadable(self, inner_file: JSON) -> bool:
        drs_uri = DRSURI.parse(json_str(inner_file['drs_uri']))
        if isinstance(drs_uri, HostBasedDRSURI):
            return drs_uri.server == config.tdr_service_url.netloc
        elif isinstance(drs_uri, CompactDRSURI):
            # As of May 2026, this namespace resolves to TDR, but this may
            # change. For that reason, …
            #
            # FIXME: … we shouldn't hard-code compact identifier namespaces
            #        https://github.com/DataBiosphere/azul/issues/8236
            return drs_uri.namespace == 'drs.anv0'
        else:
            assert False, inner_file

    def _source_spec(self, catalog: CatalogName, entity: JSON) -> SourceSpec:
        source = one(json_element_mappings(entity['sources']))
        source = self._source_from_response(catalog, source)
        return source.spec

    def _file_size_facet(self, catalog: CatalogName) -> str:
        return self.metadata_plugin(catalog).special_fields.file_size.name

    def _fastq_filter(self, catalog: CatalogName) -> JSON:
        if config.is_hca_enabled(catalog):
            facet = 'fileFormat'
            prefix = ''
        elif config.is_anvil_enabled(catalog):
            facet = 'files.file_format'
            prefix = '.'
        else:
            assert False, catalog
        return {facet: {'is': [f'{prefix}fastq', f'{prefix}fastq.gz']}}

    def _bundle_type(self, catalog: CatalogName) -> EntityType:
        if config.is_hca_enabled(catalog):
            return 'bundles'
        elif config.is_anvil_enabled(catalog):
            return 'biosamples'
        else:
            assert False, catalog

    def _project_type(self, catalog: CatalogName) -> EntityType:
        if config.is_hca_enabled(catalog):
            return 'projects'
        elif config.is_anvil_enabled(catalog):
            return 'datasets'
        else:
            assert False, catalog

    def _uuid_column_name(self, catalog: CatalogName) -> str:
        if config.is_hca_enabled(catalog):
            return 'bundle_uuid'
        elif config.is_anvil_enabled(catalog):
            return 'bundles.bundle_uuid'
        else:
            assert False, catalog

    def _test_drs(self, catalog: CatalogName):
        if config.is_dss_enabled(catalog) and config.dss_direct_access:
            outer_file, inner_file = self._get_one_file(catalog)
            source = self._source_spec(catalog, outer_file)
            repository_plugin = self.azul_client.repository_plugin(catalog)
            file_uuid = lookup(inner_file, 'document_id', 'uuid')
            drs_uri = f'drs://{config.api_lambda_domain("service")}/{file_uuid}'
            drs_object = repository_plugin.drs_object(drs_uri)
            for access_method in AccessMethod:
                with self.subTest('drs', catalog=catalog, access_method=AccessMethod.https):
                    log.info('Resolving file %r with DRS using %r', file_uuid, access_method)
                    access = drs_object.get(access_method)
                    self.assertIsNone(access.headers)
                    if access.method is AccessMethod.https:
                        response = self._get_url(GET, furl(access.url), stream=True)
                        self._validate_file_response(response, source, inner_file)
                    elif access.method is AccessMethod.gs:
                        content = self._get_gs_url_content(furl(access.url), size=self.num_fastq_bytes)
                        self._validate_file_content(content, inner_file)
                    else:
                        self.fail(access_method)

    @property
    def _service_account_credentials(self) -> ContextManager:
        http = self._service_account_client._http_client
        return self._authorization_context(http)

    @cached_property
    def _service_account_client(self):
        provider = self._tdr_client.credentials_provider
        return CredentialedClient(credentials_provider=provider)

    @property
    def _public_service_account_credentials(self) -> ContextManager:
        http = self._public_service_account_client._http_client
        return self._authorization_context(http)

    @cached_property
    def _public_service_account_client(self):
        provider = self._public_tdr_client.credentials_provider
        return CredentialedClient(credentials_provider=provider)

    @property
    def _unregistered_service_account_credentials(self) -> ContextManager:
        http = self._unregistered_service_account_client._http_client
        return self._authorization_context(http)

    @cached_property
    def _unregistered_service_account_client(self):
        provider = self._unregistered_tdr_client.credentials_provider
        return CredentialedClient(credentials_provider=provider)

    @property
    def _user_credentials(self) -> ContextManager:
        http = self._user_client
        return self._authorization_context(http)

    @cached_property
    def _user_client(self) -> HttpClient:
        return BearerTokenHttpClient(self._plain_http,
                                     self._user_access_token)

    def _authorization_context(self, http: HttpClient) -> ContextManager:
        return mock.patch.object(self, '_http', http)

    @classmethod
    def __user_access_token(cls) -> str:
        # The host name of the redirect URL must resolve to a local interface.
        # The port should be free. The URL must be set as an authorized redirect
        # URI in the OAuth client of the selected deployment. Note that the URL
        # is duplicated in README.md as well.
        redirect_url = furl('http://localhost:8088')
        auth_url = furl(url='https://accounts.google.com/o/oauth2/v2/auth',
                        args=dict(client_id=config.google_oauth2_client_id,
                                  redirect_uri=str(redirect_url),
                                  response_type='code',
                                  scope='openid email',
                                  access_type='offline',
                                  prompt='consent'))
        auth_code: str | None = None

        class Handler(BaseHTTPRequestHandler):

            def do_GET(self):
                nonlocal auth_code
                # self.path is the path plus the query
                url = furl(self.path)
                if str(url.path) != '/':
                    self.send_error(404)
                elif 'code' not in url.query.params:
                    self.send_error(400)
                else:
                    auth_code = url.query.params['code']
                    self.send_response(200)
                    self.send_header('Content-Type', 'text/html')
                    self.end_headers()
                    self.wfile.write(b'Authorization successful. You may close this tab.')

            def log_message(self, format, *args):
                log.info(format, *args)

        address = (not_none(redirect_url.host), not_none(redirect_url.port))
        server = HTTPServer(address, Handler)
        log.info('Opening web browser for OAuth2 authorization: %s', auth_url)
        webbrowser.open(str(auth_url))
        while auth_code is None:
            server.handle_request()
        server.server_close()

        authorize_url = str(furl(url=config.service_endpoint,
                                 path='/user/authorize'))
        fields = dict(code=auth_code, redirect_uri=str(redirect_url))
        http = http_client(log)
        response = http.request_encode_body('POST',
                                            authorize_url,
                                            fields=fields,
                                            encode_multipart=False)
        assert response.status == 200, response.status
        return json.loads(response.data)['access_token']

    def _check_endpoint(self,
                        method: str,
                        path: str,
                        *,
                        args: Mapping[str, Any] | None = None,
                        endpoint: furl | None = None,
                        fetch: bool = False
                        ) -> bytes:
        if endpoint is None:
            endpoint = config.service_endpoint
        args = {} if args is None else {k: str(v) for k, v in args.items()}
        url = mutable_furl(url=endpoint, path=path, args=args)
        if fetch:
            url.path.segments.insert(0, 'fetch')
            while True:
                response = self._get_url(method, url)
                self.assertEqual(200, response.status)
                response = json.loads(response.data)
                status = response['Status']
                self.assertIn(status, {301, 302})
                method, url = GET, furl(response['Location'])
                retry_after = response.get('Retry-After')
                if retry_after is not None:
                    log.info('Sleeping %.3fs to honor Retry-After property', retry_after)
                    time.sleep(retry_after)
                if status == 302:
                    break
        return self._get_url_content(method, url)

    def _get_url_json(self, method: str, url: furl) -> JSON:
        return json.loads(self._get_url_content(method, url))

    def _get_url_content(self, method: str, url: furl) -> bytes:
        while True:
            response = self._get_url(method, url)
            if response.status in [301, 302]:
                retry_after = response.headers.get('Retry-After')
                if retry_after is not None:
                    retry_after = float(retry_after)
                    log.info('Sleeping %.3fs to honor Retry-After header', retry_after)
                    time.sleep(retry_after)
                url = furl(response.headers['Location'])
                method = GET
            else:
                return response.data

    def _get_url(self,
                 method: str,
                 url: furl,
                 stream: bool = False
                 ) -> urllib3.HTTPResponse:
        response = self._get_url_unchecked(method, url, stream=stream)
        self._assertResponseStatus(response, 200, 301, 302)
        return response

    #: Hosts that require an OAuth 2.0 bearer token via the Authorization header

    authenticating_hosts = {
        config.sam_service_url.host,
        config.tdr_service_url.host,
        config.indexer_endpoint.host,
        config.service_endpoint.host
    }

    def _get_url_unchecked(self,
                           method: str,
                           url: furl,
                           *,
                           stream: bool = False
                           ) -> urllib3.HTTPResponse:
        method, url, body, headers = self._hoist_parameters(method, url)
        # The type of client used will be evident from the logger name in the
        # log message. Authenticated requests will be logged by the azul.oauth2
        # module, plain ones will be logged by this module's logger.
        if url.host in self.authenticating_hosts:
            http = self._http
        else:
            http = self._plain_http
        url = str(url)
        response = http.request(method=method,
                                url=url,
                                body=body,
                                headers=headers,
                                timeout=float(config.api_gateway_lambda_timeout + 1),
                                preload_content=not stream)
        assert isinstance(response, urllib3.HTTPResponse)
        return response

    def _hoist_parameters(self,
                          method: str,
                          url: furl
                          ) -> tuple[str, furl, bytes | None, dict | None]:
        """
        Pass filters in the body of a POST if passing them in the URL of a GET
        makes the URL longer than what AWS allows for edge-optimized APIs.

        https://docs.aws.amazon.com/apigateway/latest/developerguide/limits.html
        """
        body: bytes | None = None
        headers: dict | None = None
        if method in {GET, PUT, POST} and url.netloc == config.service_endpoint.netloc:
            limit = 8192
            if len(str(url)) > limit:
                url = url.copy()
                filters = url.args.pop('filters')
                assert len(str(url)) <= limit, (url, limit)
                body = json.dumps({'filters': filters}).encode()
                headers = {'Content-Type': 'application/json'}
                if method == GET:
                    method = POST
        return method, url, body, headers

    def _assertResponseStatus(self,
                              response: urllib3.HTTPResponse,
                              expected_status: int,
                              /,
                              *expected_statuses: int):
        # Using assert to avoid tampering with response content prematurely
        # (in case the response is streamed)
        assert response.status in [expected_status, *expected_statuses], (
            response.status,
            response.reason,
            (
                response.data[:1204]
                if response.isclosed() else
                next(response.stream(amt=1024))
            )
        )

    def _check_compact_manifest(self, catalog: CatalogName, response: bytes):
        rows = self.__check_csv_manifest(BytesIO(response),
                                         self._uuid_column_name(catalog))
        if config.is_anvil_enabled(catalog):
            self._check_download_paths(rows)

    def _check_download_paths(self, rows: Sequence[Mapping[str, str]]) -> None:
        """
        Assert that no two files whose contents differ are downloaded to the
        same path. Two files that are identical may share a path, since
        whichever of them is downloaded second is a copy of the first.
        """
        digests_by_path = defaultdict(set)
        for row in rows:
            path = (row['datasets.title'], row['files.file_path'])
            digests_by_path[path].add(row['files.file_md5sum'])
        collisions = {
            path: digests
            for path, digests in digests_by_path.items()
            if len(digests) > 1
        }
        self.assertEqual({}, collisions)

    def _check_terra_pfb_manifest(self, _catalog: CatalogName, response: bytes):
        # A PFB is an Avro Object Container File, i.e., a stream of Avro objects
        # preceded by a schema describing these objects. The internals of the
        # format are slightly more complicated and are described in
        #
        # https://avro.apache.org/docs/1.11.1/specification/#object-container-files
        #
        reader = fastavro.reader(BytesIO(response))
        # The schema is also an Avro object, specifically a Avro record which
        # FastAVRO exposes to us as a JSON object, i.e., a `dict` with string
        # keys
        record_schema = json_dict(reader.writer_schema)
        # Each object in a PFB is also of type 'record'
        self.assertEqual('record', record_schema['type'])
        # PFB calls the records *entities*. Unfortunately, the PFB standard is
        # afflicted with confusing terminology, so bear with us.
        self.assertEqual('Entity', record_schema['name'])
        # Each entity record has four fields: `id`, `name`, `object` and
        # `relations`. The `object` field holds the actual entity. The `name`
        # field, is a string denoting the type of entity. Entities records with
        # the same value in the `name` field are expected to contain entities of
        # the same shape. Here we extract the declaration of the `object` field
        # from the schema:
        object_field = one(
            f
            for f in json_element_dicts(record_schema['fields'])
            if f['name'] == 'object'
        )
        # The different shapes, i.e., entity types are defined as members of a
        # union type, which manifests in Avro simply as an array of schemas.
        # Here we extract each union member and index it into a dictionary for
        # easy access by name.
        entity_types = {
            json_str(e['name']): e
            for e in json_element_dicts(object_field['type'])
        }
        self.assertEqual(len(entity_types), len(json_list(object_field['type'])))
        # The `id` field is a string uniquely identifying an entity among all
        # entities of the same shape, i.e., with the same value in the `name`
        # field of the containing record. The `relations` field holds references
        # to other entities, as an array of nested Avro records, each record
        # containing the `name` and `id` of the referenced entity.
        record_fqids = set()
        relations = set()
        for record in map(avro_record, reader):
            # Every record must follow the schema. Since each record's `object`
            # field contains an entity, the schema check therefore extends to
            # the various entity types.
            fastavro.validate(record, record_schema)
            object = json_dict(record['object'])
            record_id, record_name = record['id'], record['name']
            record_fqids.add((record_name, record_id))
            if len(record_fqids) == 1:
                # PFB requires a special `Metadata` entity to occur first. It is
                # used to declare the relations between entity types, thereby
                # expressing additional constraints on the `relations` field.
                self.assertEqual('Metadata', record_name)
                self.assertIsNone(record_id)
                nodes = json_element_dicts(object['nodes'])
                for node in nodes:
                    for link in json_element_dicts(node['links']):
                        self.assertIn(link['dst'], entity_types)
            # The following is redundant given the schema validation above but
            # we'll leave it in for illustration.
            fields = json_element_dicts(entity_types[record_name]['fields'])
            fields_present = set(object.keys())
            fields_expected = set(f['name'] for f in fields)
            self.assertEqual(fields_present, fields_expected)
            for relation in json_element_dicts(record['relations']):
                relations.add((
                    json_str(relation['dst_name']),
                    json_str(relation['dst_id'])
                ))
        # We expect to observe the special `Metadata` entity record and at least
        # one additional entity record
        self.assertGreater(len(record_fqids), 1)
        # Terra will reject the handover if a relation references a record that
        # isn't present in the manifest
        self.assertIsSubset(relations, record_fqids)

    def _read_csv_manifest(self, file: IO[bytes]) -> csv.DictReader:
        text = TextIOWrapper(file)
        return csv.DictReader(text, delimiter='\t')

    def __check_csv_manifest(self,
                             file: IO[bytes],
                             uuid_column_name: str
                             ) -> Sequence[Mapping[str, str]]:
        reader = self._read_csv_manifest(file)
        rows = list(reader)
        log.info(f'Manifest contains {len(rows)} rows.')
        self.assertGreater(len(rows), 0)
        self.assertIn(uuid_column_name, not_none(reader.fieldnames))
        bundle_uuids = rows[0][uuid_column_name].split(ManifestGenerator.padded_joiner)
        self.assertGreater(len(bundle_uuids), 0)
        for bundle_uuid in bundle_uuids:
            self.assertEqual(bundle_uuid, str(uuid.UUID(bundle_uuid)))
        return rows

    def _check_curl_manifest(self, catalog: CatalogName, response: bytes):
        text = TextIOWrapper(BytesIO(response))
        # Skip over empty lines, comments and curl configurations to count and
        # verify that all the remaining lines are pairs of 'url=' and 'output='
        # lines.
        lines = (
            line
            for line in text
            if not (line == '\n' or line.startswith('--') or line.startswith('#'))
        )
        paths = []
        for url, output in grouper(lines, 2):
            self.assertTrue(url.startswith('url='), url)
            self.assertTrue(output.startswith('output='), output)
            path = output.removeprefix('output=').rstrip('\n')
            paths.append(path.removeprefix('"').removesuffix('"'))
        log.info(f'Manifest contains {len(paths)} files.')
        self.assertGreater(len(paths), 0)
        if config.is_anvil_enabled(catalog):
            self._check_download_directories(catalog, paths)

    def _check_download_directories(self,
                                    catalog: CatalogName,
                                    paths: list[str]
                                    ) -> None:
        """
        Assert that every file is downloaded into a directory named after the
        dataset it belongs to, and to a name below that directory.
        """
        sanitize = CurlManifestGenerator._sanitize_path
        expected_dataset_directories = {
            sanitize(json_str(one(json_element_mappings(hit['datasets']))['title']))
            for hit in self._get_entities(catalog, self._project_type(catalog))
        }
        for path in paths:
            directory, _, name = path.partition('/')
            self.assertIn(directory, expected_dataset_directories)
            self.assertNotEqual('', name)

    def _check_jsonl_manifest(self, _catalog: CatalogName, response: bytes):
        text = TextIOWrapper(BytesIO(response))
        num_replicas = 0
        for line in text:
            json.loads(line)
            num_replicas += 1
        log.info('Manifest contains %d replicas', num_replicas)
        self.assertGreater(num_replicas, 0)

    def _test_summary(self, catalog: CatalogName):
        if config.is_anvil_enabled(catalog):
            with self.subTest('summary', catalog=catalog):
                url = config.service_endpoint.set(path='/index/summary',
                                                  args=dict(catalog=catalog))
                summary = self._get_url_json(GET, url)
                dataset_count = json_int(summary['datasetCount'])
                for entity_type in ['donor', 'file']:
                    groups = json_sequence_of_mappings(summary[entity_type + 'Datasets'])
                    datasets = {json_str(group['dataset']) for group in groups}
                    # A group per dataset, and every entity in exactly one of
                    # them, so the groups add up to the total
                    self.assertEqual(len(datasets), len(groups), groups)
                    self.assertEqual(summary[entity_type + 'Count'],
                                     sum(json_int(group['count']) for group in groups),
                                     groups)
                    # A dataset without entities of this type has no group
                    self.assertGreaterEqual(dataset_count, len(datasets), groups)

    def _test_repository_files(self, catalog: CatalogName):
        with self.subTest('repository_files', catalog=catalog):
            outer_file, inner_file = self._get_one_file(catalog)
            file_url = inner_file['azul_url']
            if file_url:
                source = self._source_spec(catalog, outer_file)
                self._test_file_download(source, inner_file)
            else:
                # Phantom files lack DRS URIs and cannot be downloaded
                self.assertIsNone(file_url, inner_file)
                self.assertEqual('lungmap', config.catalogs[catalog].atlas, inner_file)

    def _test_file_download(self, source: SourceSpec, file: JSON) -> mutable_furl | None:
        file_url = mutable_furl(json_str(file['azul_url']))
        # FIXME: Use _check_endpoint() instead
        #        https://github.com/DataBiosphere/azul/issues/7373
        self.assertEqual(file_url.path.segments[0], 'repository')
        file_url.path.segments.insert(0, 'fetch')
        response = self._get_url_unchecked(GET, file_url)
        if response.status == 401:
            msg = json.loads(response.data)['Message']
            prefix = 'Unexpected response from '
            self.assertEqual(prefix, msg[:len(prefix)])
            self.assertNotIn(str(config.tdr_service_url), msg)
            return None
        elif response.status == 403:
            self._assert_requester_pays_denial(response)
            return None
        else:
            self.assertEqual(200, response.status)
            response = json.loads(response.data)
            self.assertEqual(302, response['Status'])
            final_file_url = mutable_furl(response['Location'])
            response = self._get_url(GET, final_file_url, stream=True)
            self._validate_file_response(response, source, file)
            return final_file_url

    def _assert_requester_pays_denial(self, response: urllib3.HTTPResponse) -> None:
        """
        Assert that the given response is evidence of Azul relaying the DRS
        server's refusal to mint a download URL for a file in a requester-pays
        snapshot. Also assert that a requester-pays project is configured.

        Azul includes the `x-user-project` header in a DRS file resolution
        request only when it's mirroring a file. It intentionally omits the
        header for user-initiated downloads that can't be served by the mirror.
        The DRS server's refusal to mint a download URL is therefore expected
        for a file that has yet to be mirrored, and the best we can do is assert
        that Azul *will* be able to mirror the file.
        """
        msg = json.loads(response.data)['Message']
        prefix = 'DRS server requires requester-pays for '
        self.assertEqual(prefix, msg[:len(prefix)])
        if config.tdr_requester_pays_project is None:
            self.fail(msg)

    def _file_ext(self, file: JSON) -> str:
        # We believe that the file extension is a more reliable indicator than
        # the `format` metadata field. Note that this method preserves multipart
        # extensions and includes the leading '.', so the extension of
        # "foo.fastq.gz" is ".fastq.gz" instead of "gz"
        file_name = json_str(lookup(file, 'file_name', 'name'))
        suffixes = PurePath(file_name).suffixes
        return ''.join(suffixes).lower()

    def _validate_file_content(self, content: ReadableFileObject, file: JSON):
        file_ext = self._file_ext(file)
        if file_ext == '.fastq':
            self._validate_fastq_content(content)
        elif file_ext == '.fastq.gz':
            with gzip.open(content) as buf:
                self._validate_fastq_content(buf)
        else:
            file_size = json_int(lookup(file, 'file_size', 'size'))
            self.assertEqual(1 if file_size > 0 else 0, len(content.read(1)))

    def _validate_file_response(self,
                                response: urllib3.HTTPResponse,
                                source: SourceSpec,
                                file: JSON):
        """
        Note: The response object must have been obtained with stream=True
        """
        try:
            special = 'ANVIL_1000G_2019_Dev_20230609_ANV5_202306121732'
            if isinstance(source, TDRSourceSpec) and source.name == special:
                # All files in this snapshot were truncated to zero bytes by the
                # Broad to save costs. The metadata is not a reliable indication
                # of these files' actual size.
                self.assertEqual(response.headers['Content-Length'], '0')
            else:
                self._validate_file_content(response, file)
        finally:
            response.close()

    def _get_gs_url_content(self,
                            url: furl,
                            size: int | None = None
                            ) -> BytesIO:
        self.assertEqual('gs', url.scheme)
        path = os.environ['GOOGLE_APPLICATION_CREDENTIALS']
        credentials = service_account.Credentials.from_service_account_file(path)
        storage_client = storage.Client(credentials=credentials)
        content = BytesIO()
        storage_client.download_blob_to_file(str(url), content, start=0, end=size)
        return content

    num_fastq_bytes = 1024 * 1024

    def _validate_fastq_content(self, content: ReadableFileObject):
        # Check signature of FASTQ file.
        fastq = content.read(self.num_fastq_bytes)
        lines = fastq.splitlines()
        # Assert first character of first and third line of file (see https://en.wikipedia.org/wiki/FASTQ_format).
        self.assertTrue(lines[0].startswith(b'@'))
        self.assertTrue(lines[2].startswith(b'+'))

    def _prepare_notifications(self,
                               catalog: CatalogName,
                               sources: Iterable[SourceRef]
                               ) -> tuple[list[SQSMessage], set[SourcedBundleFQID]]:
        plugin = self.repository_plugin(catalog)
        queue_service = self.index_queue_service
        repository_service = self.repository_service
        bundle_fqids, notifications = set(), []
        for source in sources:
            source = plugin.partition_source_for_indexing(catalog, source)
            # Some partitions may be empty, but we include them anyway to
            # ensure test coverage for handling multiple partitions per source
            for prefix in not_none(source.prefix).partition_prefixes():
                partition = repository_service.list_bundles(catalog, source, prefix)
                bundle_fqids.update(partition)
                message = queue_service.index_partition_message(catalog, source, prefix)
                notifications.append(message)
        # Index some bundles again to test that we handle duplicate additions.
        # Note: random.choices() may pick the same element multiple times so
        # some notifications may end up being sent three or more times.
        num_duplicates = len(bundle_fqids) // 2
        duplicate_bundles = [
            queue_service.index_bundle_message(catalog, bundle.to_json())
            for bundle in self.random.choices(sorted(bundle_fqids), k=num_duplicates)
        ]
        notifications.extend(duplicate_bundles)
        return notifications, bundle_fqids

    def _source_from_response(self, catalog: CatalogName, source_json: JSON) -> SourceRef:
        special_fields = self.metadata_plugin(catalog).special_fields
        source = dict(id=source_json[special_fields.source_id.name_in_hit],
                      spec=source_json[special_fields.source_spec.name_in_hit],
                      prefix=source_json[special_fields.source_prefix.name_in_hit])
        return self.repository_plugin(catalog).source_ref_cls.from_json(source)

    def _get_indexed_bundles(self,
                             catalog: CatalogName,
                             filters: JSON | None = None
                             ) -> set[SourcedBundleFQID]:
        indexed_fqids = set()
        hits = self._get_entities(catalog, 'bundles', filters)
        special_fields = self.metadata_plugin(catalog).special_fields
        bundle_uuid_field = special_fields.bundle_uuid.name_in_hit
        bundle_version_field = special_fields.bundle_version.name_in_hit
        for hit in hits:
            source = one(json_element_mappings(hit['sources']))
            bundle = one(json_element_mappings(hit['bundles']))
            source = self._source_from_response(catalog, source)
            bundle_fqid = SourcedBundleFQID(
                uuid=json_str(bundle[bundle_uuid_field]),
                version=json_str(bundle[bundle_version_field]),
                source=source
            )
            indexed_fqids.add(bundle_fqid)
        return indexed_fqids

    def _assert_catalog_complete(self,
                                 catalog: CatalogName,
                                 bundle_fqids: set[SourcedBundleFQID]
                                 ) -> None:
        with self.subTest('catalog_complete', catalog=catalog):
            expected_fqids = bundle_fqids
            if config.is_anvil_enabled(catalog):
                # Replica bundles do not add contributions to the index and
                # therefore do not appear anywhere in the service response
                # FIXME: Integration test does not assert that replica bundles are indexed
                #        https://github.com/DataBiosphere/azul/issues/6647
                replica_fqids = {
                    bundle_fqid
                    for bundle_fqid in expected_fqids
                    if cast(TDRAnvilBundleFQID, bundle_fqid).table_name not in (
                        BundleType.primary.table_name,
                        BundleType.supplementary.table_name,
                    )
                }
                expected_fqids -= replica_fqids
                log.info('Ignoring replica bundles %r', replica_fqids)
            else:
                service = self.repository_service
                expected_fqids = set(service.filter_obsolete_bundle_versions(expected_fqids))
                obsolete_fqids = bundle_fqids - expected_fqids
                if obsolete_fqids:
                    log.debug('Ignoring obsolete bundle versions %r', obsolete_fqids)
            num_bundles = len(expected_fqids)
            timeout = 600
            log.debug('Expecting bundles %s ', sorted(expected_fqids))
            retries = 0
            deadline = time.time() + timeout
            while True:
                with self._service_account_credentials:
                    indexed_fqids = self._get_indexed_bundles(catalog)
                log.info('Detected %i of %i bundles on try #%i.',
                         len(indexed_fqids), num_bundles, retries)
                if len(indexed_fqids) == num_bundles:
                    log.info('Found the expected %i bundles.', num_bundles)
                    break
                elif len(indexed_fqids) > num_bundles:
                    log.error('Found %i bundles, more than the expected %i.',
                              len(indexed_fqids), num_bundles)
                    break
                elif time.time() > deadline:
                    log.error('Only found %i of %i bundles in under %i seconds.',
                              len(indexed_fqids), num_bundles, timeout)
                    break
                else:
                    retries += 1
                    time.sleep(5)
            self.assertSetEqual(indexed_fqids, expected_fqids)

    def _test_single_entity_response(self,
                                     catalog: CatalogName
                                     ) -> None:
        entity_type = 'files'
        with self.subTest('single_entity', entity_type=entity_type, catalog=catalog):
            outer_file, inner_file = self._get_one_file(catalog)
            entity_id = json_str(outer_file['entryId'])
            url = config.service_endpoint.set(path=('index', entity_type, entity_id),
                                              args=dict(catalog=catalog))
            hit = self._get_url_json(GET, url)
            self.assertEqual(entity_id, hit['entryId'])

    entity_types = ['files', 'projects', 'samples', 'bundles']

    def _assert_catalog_empty(self, catalog: CatalogName):
        for entity_type in self.entity_types:
            with self.subTest('catalog_empty',
                              catalog=catalog,
                              entity_type=entity_type):
                hits = self._get_entities(catalog, entity_type)
                self.assertEqual([], [hit['entryId'] for hit in hits])

    def _assert_queues_empty(self, queue_names: list[str]) -> None:
        for queue_name in queue_names:
            self.assertTrue(self.azul_client.is_queue_empty(queue_name))

    def _get_entities(self,
                      catalog: CatalogName,
                      entity_type: EntityType,
                      filters: JSON | None = None
                      ) -> JSONs:
        entities: list[JSON] = []
        indices = self.metadata_plugin(catalog).exposed_indices
        size = min(100, indices[entity_type].max_page_size)
        params = dict(catalog=catalog,
                      size=str(size),
                      filters=json.dumps(filters if filters else {}))
        url = config.service_endpoint.set(path=('index', entity_type),
                                          args=params)
        while True:
            body = self._get_url_json(GET, url)
            entities.extend(json_element_mappings(body['hits']))
            next_url = json_mapping(body['pagination'])['next']
            if next_url is None:
                return entities
            else:
                url = furl(json_str(next_url))

    def _assert_indices_exist(self, catalog: CatalogName):
        """
        Aside from checking that all indices exist this method also asserts
        that we can instantiate a local ES client pointing at a real, remote
        ES domain.
        """
        opensearch = OpenSearchClientFactory.get()
        service = IndexService()
        for index_name in service.index_names(catalog):
            self.assertTrue(opensearch.indices.exists(index=str(index_name)))

    def _test_managed_access(self,
                             catalog: CatalogName,
                             public_source: SourceRef,
                             ma_source: SourceRef | None,
                             ) -> None:
        with self.subTest('managed_access', catalog=catalog):
            if ma_source is None:
                if config.deployment_stage in ('dev', 'sandbox'):
                    # There should always be at least one managed-access source
                    # indexed and tested on the default catalog for these deployments
                    self.assertNotEqual(catalog, config.it_catalog_for(config.default_catalog))
                self.skipTest(f'No managed access sources found in catalog {catalog!r}')
            with self.subTest('managed_access_indices', catalog=catalog):
                self._test_managed_access_indices(catalog, public_source, ma_source)
            with self.subTest('managed_access_repository_files', catalog=catalog):
                files = self._test_managed_access_repository_files(catalog, ma_source)
                with self.subTest('managed_access_summary', catalog=catalog):
                    self._test_managed_access_summary(catalog, files)
                with self.subTest('managed_access_repository_sources', catalog=catalog):
                    self._test_managed_access_repository_sources(catalog,
                                                                 public_source,
                                                                 ma_source)
                with self.subTest('managed_access_manifest', catalog=catalog):
                    self._test_managed_access_manifest(catalog, files, public_source)

    def _test_managed_access_repository_sources(self,
                                                catalog: CatalogName,
                                                public_source: SourceRef,
                                                ma_source: SourceRef
                                                ) -> None:
        """
        Test the managed access controls for the /repository/sources endpoint
        :return: the set of public sources
        """
        url = config.service_endpoint.set(path='/repository/sources',
                                          query={'catalog': catalog})

        def list_source_ids() -> set[str]:
            response = self._get_url_json(GET, url)
            return {
                json_str(source['sourceId'])
                for source in json_element_mappings(response['sources'])
            }

        with self._service_account_credentials:
            self.assertIsSubset({public_source.id, ma_source.id}, list_source_ids())
        with self._public_service_account_credentials:
            public_source_ids = list_source_ids()
            self.assertIn(public_source.id, public_source_ids)
            self.assertNotIn(ma_source.id, public_source_ids)
        self.assertEqual(public_source_ids, list_source_ids())
        invalid_client = BearerTokenHttpClient(self._plain_http, 'ya29.invalid')
        with self._unregistered_service_account_credentials:
            self.assertEqual(401, self._get_url_unchecked(GET, url).status)
        with self._authorization_context(invalid_client):
            self.assertEqual(401, self._get_url_unchecked(GET, url).status)

    def _test_managed_access_indices(self,
                                     catalog: CatalogName,
                                     public_source: SourceRef,
                                     ma_source: SourceRef
                                     ) -> JSONs:
        """
        Test the managed-access controls for the /index/bundles and
        /index/projects endpoints

        :return: hits for the managed-access bundles
        """

        special_fields = self.metadata_plugin(catalog).special_fields
        source_id_field = special_fields.source_id.name_in_hit
        accessible_field = special_fields.accessible.name_in_hit
        bundle_type = self._bundle_type(catalog)
        project_type = self._project_type(catalog)

        unfiltered_hits = None
        for accessible in None, False, True:
            with self.subTest(accessible=accessible):
                filters = None if accessible is None else {
                    special_fields.accessible.name: {'is': [accessible]}
                }
                hits = self._get_entities(catalog, project_type, filters=filters)
                if accessible is None:
                    unfiltered_hits = hits
                for hit in hits:
                    source = one(json_element_mappings(hit['sources']))
                    source_id = json_str(source[source_id_field])
                    source_accessible = {public_source.id: True, ma_source.id: False}[source_id]
                    project = one(json_element_mappings(hit[project_type]))
                    hit_accessible = json_bool(project[accessible_field])
                    self.assertEqual(source_accessible, hit_accessible, hit['entryId'])
                    if accessible is not None:
                        self.assertEqual(accessible, hit_accessible)
        self.assertIsNotNone(unfiltered_hits, 'Cannot recover from subtest failure')

        bundle_fqids = self._get_indexed_bundles(catalog)
        hit_source_ids = {fqid.source.id for fqid in bundle_fqids}
        self.assertEqual(hit_source_ids, {public_source.id})

        source_filter = {
            special_fields.source_id.name: {
                'is': [ma_source.id]
            }
        }
        params = {
            'filters': json.dumps(source_filter),
            'catalog': catalog
        }
        url = config.service_endpoint.set(path=('index', bundle_type), args=params)
        response = self._get_url_unchecked(GET, url)
        self.assertEqual(403, response.status)

        with self._service_account_credentials:
            bundle_fqids = self._get_indexed_bundles(catalog, filters=source_filter)
        hit_source_ids = {fqid.source.id for fqid in bundle_fqids}
        self.assertEqual({ma_source.id}, hit_source_ids)

        return not_none(unfiltered_hits)

    def _test_managed_access_repository_files(self,
                                              catalog: CatalogName,
                                              ma_source: SourceRef
                                              ) -> JSONs:
        """
        Test the managed access controls for the /repository/files endpoint
        :return: Managed access file hits
        """
        special_fields = self.metadata_plugin(catalog).special_fields
        with self._service_account_credentials:
            files = self._get_entities(catalog, 'files', filters={
                special_fields.source_id.name: {
                    'is': [ma_source.id]
                }
            })
        inner_files = [one(json_element_mappings(file['files'])) for file in files]
        mirror_service = self._mirror_service(catalog)
        for file in inner_files:
            mirror_uri = optional(json_str, file['azul_mirror_uri'])
            file_size = json_int(lookup(file, 'file_size', 'size'))
            if mirror_service.will_mirror(ma_source.spec, file_size):
                self.assertIsNotNone(mirror_uri)
                mirror_uri = furl(mirror_uri)
                self.assertEqual(aws.ma_mirror_bucket, mirror_uri.host)
            else:
                self.assertIsNone(mirror_uri)
        managed_access_file_urls = {
            json_str(file['azul_url'])
            for file in inner_files
        }
        file_url = furl(self.random.choice(sorted(managed_access_file_urls)))
        response = self._get_url_unchecked(GET, file_url)
        self.assertEqual(404, response.status)
        with self._service_account_credentials:
            response = self._get_url_unchecked(GET, file_url)
            if response.status == 403:
                self._assert_requester_pays_denial(response)
            else:
                self.assertIn(response.status, (301, 302))
        return files

    def _test_managed_access_summary(self,
                                     catalog: CatalogName,
                                     managed_access_files: JSONs
                                     ) -> None:
        """
        Test the managed access controls for the /index/summary endpoint
        """
        params = {'catalog': catalog}
        summary_url = config.service_endpoint.set(path='/index/summary', args=params)

        def _get_summary_file_count() -> int:
            return json_int(self._get_url_json(GET, summary_url)['fileCount'])

        public_summary_file_count = _get_summary_file_count()
        with self._service_account_credentials:
            auth_summary_file_count = _get_summary_file_count()
        self.assertEqual(auth_summary_file_count,
                         public_summary_file_count + len(managed_access_files))

    def _test_managed_access_manifest(self,
                                      catalog: CatalogName,
                                      files: JSONs,
                                      public_source: SourceRef
                                      ) -> None:
        """
        Test the managed access controls for the /manifest/files endpoint and
        the cURL manifest file download
        """
        endpoint = config.service_endpoint

        metadata_plugin = self.metadata_plugin(catalog)
        special_fields = metadata_plugin.special_fields

        def bundle_uuids(hit: JSON) -> set[str]:
            return {
                json_str(bundle[special_fields.bundle_uuid.name_in_hit])
                for bundle in json_element_mappings(hit['bundles'])
            }

        managed_access_bundles = set.union(*(
            bundle_uuids(file)
            for file in files
            if len(json_sequence(file['sources'])) == 1
        ))
        filters = {special_fields.source_id.name: {'is': [public_source.id]}}
        params = {'size': '1', 'catalog': catalog, 'filters': json.dumps(filters)}
        files_url = furl(url=endpoint, path='index/files', args=params)
        response = self._get_url_json(GET, files_url)
        hit = one(json_element_mappings(response['hits']))
        public_bundle = self.random.choice(sorted(bundle_uuids(hit)))
        self.assertNotIn(public_bundle, managed_access_bundles)
        all_bundles = {public_bundle, *managed_access_bundles}

        filters = {
            special_fields.bundle_uuid.name: {
                'is': list(all_bundles)
            }
        }
        params = {'catalog': catalog, 'filters': json.dumps(filters)}
        manifest_url = furl(url=endpoint, path='/manifest/files', args=params)

        def test_compact_manifest(expected_bundles):
            manifest = BytesIO(self._get_url_content(PUT, manifest_url))
            manifest_rows = self._read_csv_manifest(manifest)
            uuid_column_name = self._uuid_column_name(catalog)
            all_found_bundles = set()
            for row in manifest_rows:
                row_bundles = set(row[uuid_column_name].split(ManifestGenerator.padded_joiner))
                # It's possible for one file to be present in multiple
                # bundles (e.g. due to stitching), so each row may include
                # additional bundles besides those included in the filters.
                # However, we still shouldn't observe any files that don't
                # occur in *any* of the expected bundles.
                found_bundles = row_bundles & expected_bundles
                self.assertNotEqual(set(), found_bundles)
                all_found_bundles.update(found_bundles)
            self.assertEqual(expected_bundles, all_found_bundles)

        # With authorized credentials, all bundles included in the filters
        # should be represented in the manifest
        with self._service_account_credentials:
            test_compact_manifest(all_bundles)

        # Without credentials, only the public bundle should be represented
        test_compact_manifest({public_bundle})

        def read_verbatim_jsonl_manifest(manifest: IO) -> set[JSON]:
            manifest_lines = manifest.readlines()
            manifest_content = {
                json_mapping(freeze(json.loads(replica)))
                for replica in manifest_lines
            }
            self.assertEqual(len(manifest_lines), len(manifest_content))
            return manifest_content

        def read_verbatim_pfb_manifest(manifest: IO) -> set[tuple[str, ...]]:
            entities = list(map(avro_record, fastavro.reader(manifest)))
            is_anvil = config.is_anvil_enabled(catalog)
            manifest_content = {
                # We can't assert the full contents of each entity because the
                # schema changes depending on the filters used.
                #
                # FIXME: Generate Avro schema from AnVIL schema
                #        https://github.com/DataBiosphere/azul/issues/6109
                #
                # The ID of an AnVIL entity is the primary key of the row
                # it represents. Since those keys are only unique within a
                # table of a snapshot, we need to additionally key the
                # assertion on the snapshot of the row, or a proxy thereof. The
                # table can be left out because any two rows from the same
                # snapshot are either both authorized or both unauthorized, so
                # a collision between tables can't affect the assertion.
                #
                # FIXME: Identify an AnVIL entity by its ID alone
                #        https://github.com/DataBiosphere/azul/issues/8364
                (
                    entity['id'],
                    *(
                        [entity['object']['source_datarepo_snapshot_id']]
                        if is_anvil else
                        []
                    )
                )
                for entity in entities
                # The special "Metadata" entity is always present. Dropping it
                # from the result streamlines the set logic used in the
                # assertion below.
                if entity['name'] != 'Metadata'
            }
            return manifest_content

        def get_verbatim_manifest(format: ManifestFormat,
                                  bundles: Iterable[str],
                                  ) -> set:
            manifest_url = furl(url=endpoint, path='/manifest/files', args={
                'catalog': catalog,
                'format': format.value,
                'filters': json.dumps({special_fields.bundle_uuid.name: {'is': list(bundles)}})
            })
            content = BytesIO(self._get_url_content(PUT, manifest_url))
            readers: dict[ManifestFormat, Callable[[IO], set]] = {
                ManifestFormat.verbatim_jsonl: read_verbatim_jsonl_manifest,
                ManifestFormat.verbatim_pfb: read_verbatim_pfb_manifest
            }
            return readers[format](content)

        for format in ManifestFormat.verbatim_jsonl, ManifestFormat.verbatim_pfb:
            if format in metadata_plugin.manifest_formats:
                with self.subTest(format=format):
                    unauthorized = get_verbatim_manifest(format, all_bundles)
                    with self._service_account_credentials:
                        authorized = get_verbatim_manifest(format, all_bundles)
                        private_only = get_verbatim_manifest(format, managed_access_bundles)
                    self.assertSetEqual(private_only, authorized - unauthorized)

        if ManifestFormat.curl in metadata_plugin.manifest_formats:
            # Create a single-file curl manifest and verify that the OAuth2
            # token is present on the command line
            outer_file = self.random.choice(files)
            managed_access_file = one(json_element_mappings(outer_file['files']))
            managed_access_file_id = lookup(managed_access_file, 'document_id', 'uuid')
            filters = {metadata_plugin.special_fields.file_uuid.name: {'is': [managed_access_file_id]}}
            manifest_url = furl(url=endpoint,
                                path='/manifest/files',
                                args=dict(catalog=catalog,
                                          filters=json.dumps(filters),
                                          format='curl'))
            method = PUT
            while True:
                with self._service_account_credentials:
                    response = self._get_url_unchecked(method, manifest_url)
                if response.status == 302:
                    break
                else:
                    self.assertEqual(response.status, 301)
                    time.sleep(float(response.headers['Retry-After']))
                    manifest_url = furl(response.headers['Location'])
                    method = GET
            token = self._tdr_client.credentials.token
            expected_auth_header = f'Authorization: Bearer {token}'
            command_lines = self._curl_manifest_command_lines(response.data)
            for command_line in command_lines:
                self.assertIn(expected_auth_header, command_line)

    def _curl_manifest_command_lines(self, data: bytes) -> list[str]:
        return list(filter(None, data.decode().split('\n')))[1::2]

    @attrs.define
    class MirrorState:
        service: MirrorService
        sources: list[Source] = attrs.field(factory=list)
        file: JSON | None = None

    def _mirror_service(self, catalog: CatalogName) -> MirrorService:
        return MirrorService.for_catalog(catalog)

    def _test_mirroring(self, *, delete: bool) -> dict[CatalogName, MirrorState]:
        """
        Mirror one file per catalog and return the state of each, so that a
        test which can only download mirrored files knows which one that is.
        """
        states = {}
        for catalog in config.catalogs.values():
            if catalog.is_integration_test_catalog:
                service = self._mirror_service(catalog.name)
                if service.may_mirror():
                    states[catalog.name] = self.MirrorState(service=service)
        with self.subTest('mirroring'):
            for catalog, state in states.items():
                state.sources = alist(
                    self._select_source(catalog, public=True, mirror=True),
                    self._select_source(catalog, public=False, mirror=True)
                )

            self._assert_queues_empty([config.mirror_queue.name,
                                       config.mirror_queue.to_fail.name])
            if delete:
                self._delete_mirrored_files(states)

            # The files accumulate across catalogs, so each entry records the
            # catalog it was mirrored for. A file must only ever be passed to the
            # service for that catalog, since the service determines the bucket a
            # file was mirrored to by looking up its source among the public
            # sources of the catalog. A source that's public in one catalog may
            # be absent from another, in which case the file would be mistaken
            # for one from a managed access source.
            indexed_files: dict[File, tuple[CatalogName, SourceRef, JSON]] = {}
            for catalog, state in states.items():
                with self.subTest('mirror_sources_and_files', catalog=catalog):
                    service, sources = state.service, state.sources
                    # _get_one_mirrorable_file uses the public service account,
                    # so the file will always be from the public source
                    repository_file, source, file_response = self._get_one_mirrorable_file(catalog)
                    indexed_files[repository_file] = catalog, source, file_response
                    state.file = file_response
                    service.mirror_sources(sources)
                    service.mirror_file(source, repository_file)
                    self.azul_client.wait_for_mirroring()
                    self._assert_queues_empty([config.mirror_queue.to_fail.name])
                    # Mark phase. If there are two sources, exclude one
                    # from the second pass so its objects become garbage
                    # for the subsequent sweep. The second pass also
                    # verifies mirroring idempotency for the sources
                    # included.
                    expect_garbage = len(sources) > 1
                    service._write_marked()
                    mark_sources = sources[:1] if expect_garbage else sources
                    service._mirror_sources(mark_sources, mark=True)
                    service.mirror_file(source, repository_file)
                    self.azul_client.wait_for_mirroring()
                    self._assert_queues_empty([config.mirror_queue.to_fail.name])

            self.assertGreater(len(indexed_files), 0)

            with self.subTest('download_mirrored_files'):
                for repository_file, (catalog, source, file_response) in indexed_files.items():
                    digest = repository_file.digest
                    expected_url = furl(scheme='https', host='s3.amazonaws.com', path=[
                        aws.mirror_bucket, '_it', 'file', f'{digest.value}.{digest.type}',
                    ])
                    actual_url = self._test_file_download(source.spec, file_response)
                    self.assertIsNotNone(actual_url)
                    not_none(actual_url).set(args=None)
                    self.assertEqual(expected_url, actual_url)

            with self.subTest('validate_info_schemas'):
                info_objects = [
                    states[catalog].service.info(file)
                    for file, (catalog, source, file_response) in indexed_files.items()
                ]
                schema_url = json_str(info_objects[0]['$schema'])
                self.assertTrue(schema_url.endswith(f'/v{MirrorService.info_schema_version}.json'))
                schema_response = self._get_url_json('GET', furl(schema_url))
                self.assertEqual(schema_url, schema_response['$id'])
                for info_object in info_objects:
                    self.assertEqual(schema_url, info_object['$schema'])
                    jsonschema.validate(info_object, schema_response)

        return states

    def _sweep_mirrored_files(self, states: dict[CatalogName, MirrorState]) -> None:
        # All IT catalogs share the mirror prefix, and a sweep covers every
        # storage of the service it is invoked on, so sweeping once suffices.
        # The assertions below only hold for that first sweep, which empties
        # the directory a second one would measure.
        if states:
            catalog, state = first(states.items())
            service, sources = state.service, state.sources
            with self.subTest('sweep', catalog=catalog):
                expect_garbage = len(sources) > 1
                if expect_garbage:
                    dropped_source = sources[1]
                    storage = service._storage_for_source(dropped_source.ref.spec)
                    info_dir = service._mirror_prefix + service.info_prefix + '/'
                    num_before = sum(1 for _ in storage.list_objects(info_dir))
                    self.assertGreater(num_before, 0)
                service._sweep(dry_run=True)
                if expect_garbage:
                    num_after_dry = sum(1 for _ in storage.list_objects(info_dir))
                    self.assertEqual(num_before, num_after_dry)
                service._sweep(dry_run=False)
                if expect_garbage:
                    num_after_wet = sum(1 for _ in storage.list_objects(info_dir))
                    self.assertEqual(0, num_after_wet)

    def _delete_mirrored_files(self,
                               states: dict[CatalogName, MirrorState]
                               ) -> None:
        # Multiple catalogs may share a mirror prefix, so we group by prefix
        # to avoid redundant deletions.
        services_by_prefix: dict[str, MirrorService] = {}
        for state in states.values():
            services_by_prefix.setdefault(state.service._mirror_prefix, state.service)
        for service in services_by_prefix.values():
            service.delete_it_files()

    def test_contracts(self):
        contracts = self._contract_versions()
        # Every contract named by a metadata plugin must have made it into the
        # deployed Lambda function, along with the files of all its versions
        expected = {
                       self.metadata_plugin(catalog).registered_access_contract
                       for catalog in config.catalogs
                   } - {None}
        self.assertIsSubset(expected, contracts.keys())
        for name, contract in contracts.items():
            with self.subTest(contract=name):
                versions = {
                    json_int(version['version']): version
                    for version in json_element_mappings(contract['versions'])
                }
                current = json_int(contract['current'])
                self.assertIn(current, versions)
                for version in versions.values():
                    response = self._get_url(GET, furl(json_str(version['url'])))
                    self.assertEqual(200, response.status)
                    self.assertEqual('text/markdown; charset=utf-8',
                                     response.headers['Content-Type'])
                    digest = hashlib.sha256(response.data).digest()
                    self.assertEqual(version['sha256'], digest.hex())
                    b64_digest = base64.b64encode(digest).decode()
                    self.assertEqual(f'sha-256=:{b64_digest}:',
                                     response.headers['Content-Digest'])
                    self.assertEqual(f'"{version["version"]}-{digest.hex()}"',
                                     response.headers['ETag'])
                url = furl(url=config.service_endpoint, path=f'/contracts/{name}/current')
                response = self._get_url(GET, url)
                self.assertEqual(302, response.status)
                self.assertEqual(versions[current]['url'],
                                 response.headers['Location'])
                # The response to the redirect identifies the current version
                response = self._get_url(GET, furl(response.headers['Location']))
                self.assertEqual(f'"{current}-{versions[current]["sha256"]}"',
                                 response.headers['ETag'])

    def _contract_versions(self) -> dict[str, JSON]:
        """
        Maps the name of each contract to its listing of versions
        """
        url = furl(url=config.service_endpoint, path='/contracts')
        contracts = json_mapping(self._get_url_json(GET, url)['contracts'])
        versions = {}
        for name, versions_url in contracts.items():
            response = self._get_url_json(GET, furl(json_str(versions_url)))
            listing = json_mapping(response['contracts'])[name]
            versions[name] = json_mapping(listing)
        return versions

    def test_user(self):
        with self.subTest('unauthenticated'):
            requests: list[tuple[str, JSON | None]] = [
                (GET, None),
                (PATCH, {'accepted_contracts': {}})
            ]
            for method, body in requests:
                response = self._user_request_unchecked(method, body)
                self.assertEqual(401, response.status)
            for catalog in config.integration_test_catalogs:
                identities = self._registered_access_identities(catalog)
                response = self._registered_access_summary(catalog)
                self.assertEqual(400 if identities == set() else 401, response.status)
        if 'unattended' in config.it_flags:
            log.warning('Will skip testing the user endpoints with an access '
                        'token since the IT is running unattended')
        else:
            with self.subTest('authenticated'), self._user_credentials:
                self._test_user()

    def _test_user(self):
        user = self._user_request(GET)
        self.assertEqual({'email', 'authorized_until', 'accepted_contracts'},
                         user.keys())
        now = datetime.now(timezone.utc)
        self.assertGreater(parse_dcp2_datetime(json_str(user['authorized_until'])), now)
        names = set(filter(None, (
            self.metadata_plugin(catalog).registered_access_contract
            for catalog in config.integration_test_catalogs
        )))
        if names:
            self._test_contract_acceptance(user, one(names))
        else:
            log.warning('Will skip testing the acceptance of contracts since no '
                        'catalog under test offers registered access')

    def _test_contract_acceptance(self, user: JSON, name: str):
        log.info('Testing the acceptance of contract %r', name)
        contract = self._contract_versions()[name]
        current = one(
            version
            for version in json_element_mappings(contract['versions'])
            if version['version'] == contract['current']
        )
        acceptance = {'version': current['version'], 'sha256': current['sha256']}
        # Accepting a contract alters the user's state in the deployment. The
        # IT user is the person running the IT, so their prior acceptance, or
        # lack thereof, is restored afterwards. The time of a prior acceptance
        # can't be restored, only its version.
        accepted_contracts = json_mapping(user['accepted_contracts'])
        original: JSON | None
        if name in accepted_contracts:
            accepted = json_mapping(accepted_contracts[name])
            original = {'version': accepted['version'], 'sha256': accepted['sha256']}
        else:
            original = None
        try:
            wrong_acceptance = {**acceptance, 'sha256': '0' * 64}
            body = {'accepted_contracts': {name: wrong_acceptance}}
            response = self._user_request_unchecked(PATCH, body)
            self.assertEqual(400, response.status)
            body = {'accepted_contracts': {name: acceptance}}
            user = self._user_request(PATCH, body)
            accepted = json_mapping(json_mapping(user['accepted_contracts'])[name])
            self.assertEqual(acceptance, {
                k: v for k, v in accepted.items() if k != 'time'
            })
            parse_dcp2_datetime(json_str(accepted['time']))
            self.assertEqual(user, self._user_request(GET))
            self._test_registered_access(name, accepted=True)
            body = {'accepted_contracts': {name: None}}
            user = self._user_request(PATCH, body)
            self.assertNotIn(name, json_mapping(user['accepted_contracts']))
            self.assertEqual(user, self._user_request(GET))
            self._test_registered_access(name, accepted=False)
        finally:
            self._user_request(PATCH, {'accepted_contracts': {name: original}})

    def _test_registered_access(self, contract: str, *, accepted: bool) -> None:
        for catalog in config.integration_test_catalogs:
            plugin = self.metadata_plugin(catalog)
            identities = self._registered_access_identities(catalog)
            response = self._registered_access_summary(catalog)
            if identities == set():
                self.assertEqual(400, response.status)
            elif identities is not None and self._user_identity not in identities:
                self.assertEqual(403, response.status)
                self.assertEqual({
                    'Code': 'ForbiddenError',
                    'Message': 'This instance does not offer registered '
                               'access to the requesting user'
                }, json.loads(response.data))
            else:
                self.assertEqual(contract, plugin.registered_access_contract)
                if accepted:
                    self._assertResponseStatus(response, 200)
                    summary = json_mapping(json.loads(response.data))
                    url = furl(url=config.service_endpoint,
                               path='/index/summary',
                               args=dict(catalog=catalog))
                    regular = json_mapping(self._get_url_json(GET, url))
                    for field, value in summary.items():
                        if field.endswith('Count'):
                            self._assert_quantized(json_int(value),
                                                   json_int(regular[field]),
                                                   lambda: plugin.registered_access_count_buckets)
                    self._assert_quantized(json_float(summary['totalFileSize']),
                                           json_float(regular['totalFileSize']),
                                           lambda: plugin.registered_access_size_buckets)
                else:
                    self.assertEqual(403, response.status)

    def _assert_quantized(self,
                          quantized: int | float,
                          regular: int | float,
                          buckets: Callable[[], Iterable[int]]
                          ) -> None:
        """
        Assert that the given value from a summary for registered access is
        quantized, and consistent with the corresponding value from a regular
        summary. The latter covers fewer sources, if any, than the former.
        The given callable must return a fresh iterable of bucket boundaries
        whenever it is called.
        """
        # A quantized value is the boundary of a bucket …
        self.assertEqual(quantized, find_range(quantized - 1, buckets()))
        # … at or above that of the bucket the regular value falls into
        self.assertLessEqual(find_range(regular, buckets()), quantized)

    def _registered_access_summary(self, catalog: CatalogName) -> urllib3.HTTPResponse:
        url = furl(url=config.service_endpoint,
                   path='/index/summary',
                   args=dict(catalog=catalog, registered_access='1'))
        return self._get_url_unchecked(GET, url)

    def _registered_access_identities(self,
                                      catalog: CatalogName
                                      ) -> Set[str] | None:
        """
        The identities of the users to whom the deployment offers registered
        access to the given catalog, or None if it is offered to every user.
        """
        plugin = self.metadata_plugin(catalog)
        if plugin.registered_access_contract is None:
            return frozenset()
        else:
            return config.registered_access_limited_to

    def _user_request(self, method: str, body: JSON | None = None) -> JSON:
        response = self._user_request_unchecked(method, body)
        self._assertResponseStatus(response, 200)
        return json.loads(response.data)

    def _user_request_unchecked(self,
                                method: str,
                                body: JSON | None = None
                                ) -> urllib3.HTTPResponse:
        url = str(furl(url=config.service_endpoint, path='/user'))
        if body is None:
            response = self._http.request(method, url)
        else:
            response = self._http.request(method,
                                          url,
                                          body=json.dumps(body).encode(),
                                          headers={'Content-Type': 'application/json'})
        assert isinstance(response, urllib3.HTTPResponse)
        return response


class AzulClientIntegrationTest(IntegrationTestCase):

    def test_azul_client_error_handling(self):
        invalid_notification: JSON = {}
        notifications = [invalid_notification]
        with self.assertRaises(AzulClientNotificationError) as cm:
            self.azul_client.index(catalog=first(config.integration_test_catalogs),
                                   notifications=notifications)
        self.assertEqual('Some notifications could not be sent', cm.exception.args[0])
        expected = 400 if config.enable_bundle_notifications else 403
        self.assertEqual({expected}, cm.exception.args[1])


class OpenAPIIntegrationTest(IntegrationTestCase):

    def test_openapi(self):
        for component, url in [
            ('service', config.service_endpoint),
            ('indexer', config.indexer_endpoint)
        ]:
            with self.subTest(component=component):
                url.set(path='/')
                response = self._http_client.request(GET, str(url), redirect=True)
                self.assertEqual(response.status, 200)
                self.assertEqual(response.headers['content-type'], 'text/html')
                self.assertGreater(len(response.data), 0)
                # validate OpenAPI spec
                url.set(path='/openapi.json')
                response = self._http_client.request(GET, str(url))
                raise_on_status(response)
                spec = response.json()
                validate(spec)


# The tests below query the integration test catalog, whose indices don't exist
# until `IndexingIntegrationTest` creates them, for example in a new OpenSearch
# domain. As a workaround, the name of this class sorts after that of
# `IndexingIntegrationTest`, since unittest runs the test classes of a module in
# alphabetical order.
#
# FIXME: Remove the naming sensitivity
#        https://github.com/DataBiosphere/azul/issues/3520
#
class LocalChaliceIntegrationTest(IntegrationTestCase):
    url: ClassVar[furl]
    server: ClassVar[LocalDevServer]
    server_thread: ClassVar[threading.Thread]

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        app_module = load_app_module('service')
        app_dir = os.path.dirname(app_module.__file__)
        factory = chalice.cli.factory.CLIFactory(app_dir)
        config = factory.create_config_obj()
        cls.server = factory.create_local_server(app_obj=app_module.app,
                                                 config=config,
                                                 host='127.0.0.1',
                                                 port=0)
        host, port = cls.server.server.server_address
        cls.url = furl(scheme='http', host=host, port=port)
        cls.server_thread = threading.Thread(target=cls.server.server.serve_forever)
        cls.server_thread.start()

    @classmethod
    def tearDownClass(cls) -> None:
        cls.server.shutdown()
        cls.server_thread.join()
        super().tearDownClass()

    def test_local_chalice(self):
        response = self._http_client.request(GET, str(self.url), redirect=True)
        self.assertEqual(200, response.status)

    def test_local_chalice_health_endpoint(self):
        url = str(self.url.copy().set(path='health'))
        response = self._http_client.request(GET, url)
        self.assertEqual(200, response.status)

    catalog = first(config.integration_test_catalogs)

    def test_local_chalice_index_endpoints(self):
        url = str(self.url.copy().set(path='repository/sources',
                                      query=dict(catalog=self.catalog)))
        response = self._http_client.request(GET, url)
        self.assertEqual(200, response.status, response.data)

    def test_local_filtered_index_endpoints(self):
        if config.is_hca_enabled(self.catalog):
            species_facet = 'genusSpecies'
        elif config.is_anvil_enabled(self.catalog):
            species_facet = 'donors.organism_type'
        else:
            assert False, self.catalog
        filters = {species_facet: {'is': ['Homo sapiens']}}
        url = str(self.url.copy().set(path='index/files',
                                      query=dict(filters=json.dumps(filters),
                                                 catalog=self.catalog)))
        response = self._http_client.request(GET, url)
        self.assertEqual(200, response.status, response.data)


class CanBundleScriptIntegrationTest(SourceSelectingIntegrationTest):

    def _test_catalog(self, catalog: Config.Catalog):
        fqid = self.bundle_fqid(catalog.name)
        log.info('Canning bundle %r from catalog %r', fqid, catalog.name)
        with tempfile.TemporaryDirectory() as d:
            self._can_bundle(fqid, output_dir=d)
            generated_file = one(os.listdir(d))
            with open(os.path.join(d, generated_file)) as f:
                bundle_json = json.load(f)

            metadata_plugin_name = catalog.plugins['metadata'].name
            if metadata_plugin_name == 'hca':
                self.assertEqual({'manifest',
                                  'metadata',
                                  'links',
                                  'stitched'}, bundle_json.keys())
                manifest = bundle_json['manifest']
                metadata = bundle_json['metadata']
                links = bundle_json['links']
                stitched = bundle_json['stitched']
                self.assertIsInstance(manifest, dict)
                self.assertIsInstance(metadata, dict)
                self.assertIsInstance(links, dict)
                self.assertIsInstance(stitched, list)
                metadata_ids = {
                    EntityReference.parse(ref).entity_id
                    for ref in metadata.keys()
                }
                self.assertIsSubset(set(stitched), metadata_ids)
            elif metadata_plugin_name == 'anvil':
                self.assertEqual({'entities', 'links', 'orphans'}, bundle_json.keys())
                entities, links = bundle_json['entities'], bundle_json['links']
                self.assertIsInstance(entities, dict)
                self.assertIsInstance(links, list)
                entities = set(map(EntityReference.parse, entities.keys()))
                for link in map(EntityLink.from_json, links):
                    # A primary bundle excludes the biosamples other than the
                    # bundle entity, so an activity that uses only such other
                    # biosamples has no inputs in the bundle.
                    if link.activity is None:
                        self.assertGreater(len(link.inputs), 0)
                    self.assertGreater(len(link.outputs), 0)
                    # Since we know the links' outputs are nonempty, this also
                    # validates that bundles containing only orphans contain no
                    # links.
                    self.assertIsSubset(link.all_entities, entities)
            else:
                assert False, metadata_plugin_name

    def test_can_bundle_configured_catalogs(self):
        for catalog_name, catalog in config.catalogs.items():
            if catalog.is_integration_test_catalog:
                with self.subTest(catalog=catalog.name,
                                  repository=catalog.plugins['repository']):
                    self._test_catalog(catalog)

    def bundle_fqid(self, catalog: CatalogName) -> SourcedBundleFQID:
        source = not_none(self._select_source(catalog)).ref
        # The plugin will raise an exception if the source lacks a prefix
        source = source.with_prefix(Prefix.of_everything)
        bundle_fqids = self.azul_client.repository_service.list_bundles(catalog, source, prefix='')
        return self.random.choice(sorted(bundle_fqids))

    def _can_bundle(self,
                    fqid: SourcedBundleFQID,
                    output_dir: str
                    ) -> None:
        args = [
            '--source', str(fqid.source.spec),
            *(
                [
                    '--table-name', fqid.table_name,
                    # An AnVIL bundle is identified by its batch or its bundle
                    # entity, from which its UUID is derived. All AnVIL bundles
                    # share the same version.
                    *(
                        ['--batch-prefix', fqid.batch_prefix]
                        if fqid.is_batched else
                        ['--primary-key', not_none(fqid.primary_key)]
                    )
                ]
                if isinstance(fqid, TDRAnvilBundleFQID) else
                [
                    '--uuid', fqid.uuid,
                    '--version', fqid.version
                ]
            ),
            '--output-dir', output_dir,
        ]
        return self._can_bundle_main(args)

    @cached_property
    def _can_bundle_main(self) -> Callable[[Sequence[str]], None]:
        can_bundle = load_script('can_bundle')
        return can_bundle.main


class SwaggerResourceIntegrationTest(IntegrationTestCase):

    def test(self):
        for component, base_url in [
            ('service', config.service_endpoint),
            ('indexer', config.indexer_endpoint)
        ]:
            for file, expected_status in [
                ('swagger-ui.css', 200),
                ('does-not-exist', 404),
                ('../environ.json', 403),
                ('../does-not-exist', 403),
                # Normally the next two paths would return a 400, however the
                # WAF rule group CommonRuleSet now catches and blocks these
                ('..%2Fenviron.json', 403),
                ('..%2Fdoes-not-exist', 403),
            ]:
                with self.subTest(component=component, file=file):
                    response = self._http_client.request(GET, str(base_url / 'swagger' / file))
                    self.assertEqual(expected_status, response.status)


class DeployedVersionIntegrationTest(IntegrationTestCase):

    def test_version(self):
        local_status = config.git_status
        for component, endpoint in [
            ('service', config.service_endpoint),
            ('indexer', config.indexer_endpoint)
        ]:
            endpoint.set(path='/version')
            response = self._http_client.request(GET, str(endpoint))
            self.assertEqual(response.status, 200)
            lambda_status = response.json()['git']
            self.assertEqual(local_status, lambda_status)


class DisableAutomaticIndexCreationTest(IntegrationTestCase):

    def test(self):
        opensearch = OpenSearchClientFactory.get()
        index_name = 'no-auto-create-' + self.random.randbytes(4).hex() + '-it'
        try:
            with self.assertRaises(opensearchpy.exceptions.NotFoundError) as cm:
                opensearch.index(index=index_name, body={'foo': 'bar'})
            expected = ('no such index [' + index_name + ']')
            self.assertEqual(expected, cm.exception.args[2]['error']['reason'])
        finally:
            if opensearch.indices.exists(index=index_name):
                opensearch.indices.delete(index=[index_name])


class ResponseHeadersTest(IntegrationTestCase):

    def test_response_standard_headers(self):
        no_cache = 'no-store'
        short_cache = 'public, max-age=60, must-revalidate'
        long_cache = 'public, max-age=86400, must-revalidate'
        # The Swagger UI page is the only route that doesn't enable CORS
        test_cases = {
            '/swagger/index.html': (long_cache, False),
            '/swagger/swagger-initializer.js': (short_cache, True),
            '/swagger/swagger-ui.css': (long_cache, True),
            '/openapi.json': (short_cache, True),
            '/health/basic': (no_cache, True)
        }
        for endpoint in (config.service_endpoint, config.indexer_endpoint):
            for path, (cache_control, cors) in test_cases.items():
                with self.subTest(endpoint=endpoint, path=path):
                    response = self._http_client.request(GET, str(endpoint / path))
                    raise_on_status(response)
                    actual_csp = response.headers['Content-Security-Policy']
                    parsed_csp = CSP.parse(actual_csp)
                    parsed_csp.validate()
                    nonce = parsed_csp.nonce()
                    # Currently, we don't expect a CSP nonce in our endpoints.
                    self.assertIs(nonce, None)
                    expected_headers = {
                        # The fact that most headers are hard-coded in
                        # standard_headers() gives us license to use that
                        # method here to compose the expected value, even
                        # though it constitutes code under test. There is
                        # not much that can break in that method, and even
                        # if one of the literals in it had an error, that
                        # error would likely be repeated in a literal here.
                        **AzulChaliceApp.standard_headers(cors=cors),
                        'Cache-Control': cache_control,
                        # The random nonce in the actual CSP makes it hard
                        # to compose an expected value for it. Instead, we
                        # parse and validate the actual CSP, then serialize
                        # it again and interpolate the result into the
                        # expected value.
                        'Content-Security-Policy': str(parsed_csp)
                    }
                    self.assertIsSubset(expected_headers.items(),
                                        set(list(response.headers.items())))

    def test_default_4xx_response_headers(self):
        for endpoint in (config.service_endpoint, config.indexer_endpoint):
            with self.subTest(endpoint=endpoint):
                response = self._http_client.request(GET, str(endpoint / 'does-not-exist'))
                self.assertEqual(403, response.status)
                self.assertIsSubset(AzulChaliceApp.standard_headers().items(),
                                    set(list(response.headers.items())))


class BearerTokenHttpClient(HttpClientDecorator):

    def __init__(self, inner: HttpClient, token: str):
        super().__init__(inner)
        self._token = token

    def urlopen(self, method, url, *args, **kwargs) -> urllib3.BaseHTTPResponse:
        headers = kwargs.get('headers') or {}
        kwargs['headers'] = {**headers, 'Authorization': f'Bearer {self._token}'}
        return super().urlopen(method, url, *args, **kwargs)


class IntegrationTestRateLimitExemption:
    """
    An idempotent context manager that adds the local machine's public IP to
    the WAF IP set exempting integration test runners from the API rate limit
    on entry, and removes it again on exit. Entering an already-entered or
    exiting an already-exited instance is a no-op.
    """

    _scope = 'REGIONAL'

    @property
    def _wafv2(self):
        return aws.client('wafv2')

    @cached_property
    def _address(self) -> str:
        return f'{public_ip()}/32'

    @cached_property
    def _qualified_name(self) -> str:
        return config.qualified_resource_name(config.it_ips_term)

    def __init__(self) -> None:
        response = self._wafv2.list_ip_sets(Scope=self._scope)
        self._set_id = one(
            s['Id'] for s in response['IPSets']
            if s['Name'] == self._qualified_name
        )

    def __enter__(self) -> IntegrationTestRateLimitExemption:
        self._update_ip_set(lambda current: current | {self._address})
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self._update_ip_set(lambda current: current - {self._address})

    type _Updater = Callable[[set[str]], set[str]]

    def _update_ip_set(self, update: _Updater) -> None:
        response = self._wafv2.get_ip_set(Name=self._qualified_name,
                                          Scope=self._scope,
                                          Id=self._set_id)
        current = set(response['IPSet']['Addresses'])
        desired = update(current)
        if current == desired:
            log.info('No need to modify WAF IP set %r as it already is %r',
                     self._qualified_name, desired)
        else:
            additions, deletions = desired - current, current - desired
            log.info('Updating WAF IP set %r, adding %r, removing %r.',
                     self._qualified_name, additions, deletions)
            self._wafv2.update_ip_set(Name=self._qualified_name,
                                      Scope=self._scope,
                                      Id=self._set_id,
                                      Addresses=list(desired),
                                      LockToken=response['LockToken'])
