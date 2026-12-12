import hashlib
from io import (
    BytesIO,
)
import json
import time
from typing import (
    ContextManager,
)
from unittest.mock import (
    MagicMock,
    patch,
)

import attrs
import botocore.exceptions
from chalice.app import (
    SQSRecord,
)
import jsonschema
from more_itertools import (
    one,
)
import urllib3

from app_test_case import (
    LocalAppTestCase,
)
from azul import (
    CatalogName,
    Config,
    config,
)
from azul.auth import (
    Authentication,
)
from azul.deployment import (
    aws,
)
from azul.http import (
    http_client,
)
from azul.indexer import (
    mirror_service,
)
from azul.indexer.mirror_controller import (
    MirrorController,
)
from azul.indexer.mirror_service import (
    FilePart,
    MirrorAction,
    MirrorWorkerService,
)
from azul.lib import (
    R,
    cached_property,
)
from azul.lib.digests import (
    Digest,
)
from azul.lib.json import (
    copy_json,
)
from azul.lib.types import (
    JSON,
    MutableJSON,
    MutableJSONs,
)
from azul.logging import (
    configure_test_logging,
    get_test_logger,
)
from azul.plugins.metadata.hca import (
    HCAFile,
)
from azul.queues import (
    SQSFifoMessage,
)
from azul.service.source_service import (
    SourceService,
)
from azul.source import (
    Prefix,
    SourceConfig,
)
from azul.terra import (
    TDRSourceRef,
    TDRSourceSpec,
)
from azul_test_case import (
    DCP2TestCase,
)
from service import (
    MirrorTestCase,
)
from sqs_test_case import (
    WorkQueueTestCase,
)

log = get_test_logger(__name__)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging(log)


class TestMirrorController(DCP2TestCase,
                           LocalAppTestCase,
                           WorkQueueTestCase,
                           MirrorTestCase):
    ma_source = TDRSourceRef(id='05440319-fb54-4ac6-bff2-95bbf2cac068',
                             spec=TDRSourceSpec.parse('tdr:bigquery:gcp:test_hca_ma_project:hca_ma_snapshot'),
                             prefix=Prefix.parse('/0'))

    @classmethod
    def app_name(cls) -> str:
        return 'indexer'

    _operation_id = 'foo_op'

    @classmethod
    def setUpClass(cls):
        super().setUpClass()

        def list_source_ids(self,
                            catalog: CatalogName,
                            authentication: Authentication
                            ) -> set[str]:
            if authentication is Config.ServiceAccount.public:
                return {cls.source.ref.id}
            elif authentication is Config.ServiceAccount.indexer:
                return {cls.source.ref.id, cls.ma_source.id}
            else:
                assert False, authentication

        cls.addClassPatch(patch.object(SourceService,
                                       'list_source_ids',
                                       new=list_source_ids))
        cls.addClassPatch(patch.object(MirrorAction,
                                       '_operation_id',
                                       return_value=cls._operation_id))

    _file_contents = b'lorem ipsum dolor sit\n'

    _file = HCAFile(uuid='405852c9-a0cc-4cd8-b9ff-7c6296223661',
                    name='foo.txt',
                    version=None,
                    drs_uri='drs://fake-domain.lan/foo',
                    size=len(_file_contents),
                    content_type='text/plain',
                    sha256=hashlib.sha256(_file_contents).hexdigest(),
                    source=DCP2TestCase.source.ref)

    _ma_file_contents = b'Quisque vel dignissim erat\n'

    _ma_file = HCAFile(uuid='92473d77-493d-4735-bd79-0f8557e051d5',
                       name='bar.csv',
                       version=None,
                       drs_uri='drs://fake-domain.lan/bar',
                       size=len(_ma_file_contents),
                       content_type='text/csv',
                       sha256=hashlib.sha256(_ma_file_contents).hexdigest(),
                       source=ma_source)

    def _bucket_name(self, file: HCAFile) -> str:
        if file.source.id == self.source.ref.id:
            return self.mirror_bucket
        elif file.source.id == self.ma_source.id:
            return self.ma_mirror_bucket
        else:
            assert False, file

    def _mirror_file_message(self, file: HCAFile) -> MutableJSON:
        return dict(action='MirrorFileAction',
                    catalog=self.catalog,
                    operation_id=self._operation_id,
                    mark=False,
                    source=file.source.to_json(),
                    prefix='00',
                    file=file.to_json())

    def _read_mirror_queue(self) -> MutableJSONs:
        return self._read_queue(self._service._mirror_queue())

    def _send_mirror_message(self, body: JSON):
        record = self._mock_sqs_record(body, fifo=True)
        message = SQSFifoMessage.from_record(record)
        self.queues.send_messages(self._service._mirror_queue(), [message])

    def _validate_file_contents(self, file: HCAFile, contents: bytes):
        response = self._s3.get_object(Bucket=self._bucket_name(file),
                                       Key=self._service._file_object_key(file))
        file_contents = response['Body'].read()
        self.assertEqual(file_contents, contents)

    def test_mirroring(self):
        self._create_mock_queues(config.mirror_queue_names)
        file = self._file
        with self.subTest('mirror_sources'):
            source_message = self._test_mirror_sources()

            with self.subTest('mirror_source'):
                partition_message = self._test_mirror_source(source_message)

                with self.subTest('mirror_partition'):
                    file_message = self._test_mirror_partition(partition_message, [file])

                    with self.subTest('mirror_file (fresh upload)'):
                        self._test_mirror_file(file, file_message, self._file_contents)

                        with self.subTest('mirror_file (update existing info)'):
                            self._test_content_type_update(file, file_message)

                        with self.subTest('mirror_file (check existing file object)'):
                            self._test_existing_file_object(file, file_message)

                        self._s3.delete_object(Bucket=self._bucket_name(file),
                                               Key=self._service._info_object_key(file))

                        with self.subTest('mirror_file (corrupted contents)'):
                            self._test_corrupted_download(file_message)

                        with self.subTest('mirror_file (exception on overwrite)'):
                            self._test_reuploaded_file(file_message)

    def test_managed_access(self):
        self._create_mock_queues(config.mirror_queue_names)
        file = self._ma_file
        self._test_mirror_file(file,
                               self._mirror_file_message(file),
                               self._ma_file_contents)

    @property
    def _mirror_controller(self) -> MirrorController:
        return self._app.mirror_controller

    @property
    def _service(self) -> MirrorWorkerService:
        return self._mirror_controller.service(self.catalog)

    def _mirror_event(self, body: JSON) -> list[SQSRecord]:
        return [self._mock_sqs_record(body, fifo=True)]

    def _mirror_sources(self, *, enable=True) -> MutableJSONs:
        source_config = SourceConfig(mirror=enable)
        source = attrs.evolve(self.source, config=source_config)
        self._service.mirror_sources([source])
        return self._read_mirror_queue()

    def _patch_download(self, **kwargs) -> ContextManager:
        return patch.object(MirrorWorkerService, '_download', **kwargs)

    def _test_mirror_sources(self):
        source_message = one(self._mirror_sources())
        expected_message = dict(action='MirrorSourceAction',
                                catalog=self.catalog,
                                operation_id=self._operation_id,
                                mark=False,
                                source=self.source.ref.to_json())
        self.assertEqual(expected_message, source_message)
        return source_message

    def _test_mirror_source(self, source_message):
        event = self._mirror_event(source_message)
        self._mirror_controller.mirror(event)
        partition_messages = self._read_mirror_queue()
        partition_message = copy_json(partition_messages[0])
        partitions = []
        for message in partition_messages:
            partitions.append(message.pop('prefix'))
            self.assertEqual(dict(action='MirrorPartitionAction',
                                  catalog=self.catalog,
                                  operation_id=self._operation_id,
                                  mark=False,
                                  source=self.source.ref.to_json()),
                             message)
        self.assertEqual(list(self.source.ref.prefix.partition_prefixes()), partitions)
        return partition_message

    def _test_mirror_partition(self, partition_message, files: list[HCAFile]):
        event = self._mirror_event(partition_message)
        plugin_cls = type(self._service.repository_plugin)
        with patch.object(plugin_cls, 'list_files', return_value=files):
            self._mirror_controller.mirror(event)
        file_message = one(self._read_mirror_queue())
        expected_message = self._mirror_file_message(self._file)
        self.assertEqual(expected_message, file_message)
        return file_message

    def _test_mirror_file(self, file, file_message, file_contents):
        event = self._mirror_event(file_message)
        with self._patch_download(return_value=file_contents):
            with self.assertNoLogs(mirror_service.log, level='WARNING'):
                self._mirror_controller.mirror(event)
        self._validate_file_contents(file, file_contents)
        content_types = self._get_content_types_from_info_object(file)
        self.assertEqual([file.content_type], content_types)

    def _test_corrupted_download(self, file_message):
        event = self._mirror_event(file_message)
        corrupted_contents = self._file_contents[:-1] + b'Q'
        with self._patch_download(return_value=corrupted_contents):
            with self.assertRaises(AssertionError) as e:
                self._mirror_controller.mirror(event)
            self.assertTrue(R.caused(e.exception))

    def _test_reuploaded_file(self, file_message):
        event = self._mirror_event(file_message)
        with self._patch_download(return_value=self._file_contents):
            with self.assertRaises(AssertionError) as e:
                self._mirror_controller.mirror(event)
        self.assertTrue(R.caused(e.exception))
        self.assertEqual(e.exception.args[0].args[0], 'File object is already present')

    def _test_existing_file_object(self, file, file_message):
        def mirror(message):
            self._mirror_controller.mirror(self._mirror_event(message))

        with self.assertNoLogs(mirror_service.log, level='WARNING'):
            mirror(file_message)

        wrong_size = attrs.evolve(file, size=file.size + 1)
        with self.assertLogs(mirror_service.log, level='WARNING') as logs:
            mirror({**file_message, 'file': wrong_size.to_json()})
        object_key = self._service._file_object_key(file)
        expected = [
            f'Size of file object {object_key!r} ({file.size}) differs '
            f'from that in the metadata of {wrong_size!r}'
        ]
        self.assertEqual(expected, [r.getMessage() for r in logs.records])

        self._s3.delete_object(Bucket=self._bucket_name(file), Key=object_key)
        try:
            with self.assertLogs(mirror_service.log, level='WARNING') as logs:
                mirror(file_message)
            expected = [f'File object {object_key!r} not found for {file!r}']
            self.assertEqual(expected, [r.getMessage() for r in logs.records])
        finally:
            self._s3.put_object(Bucket=self._bucket_name(file),
                                Key=object_key,
                                Body=self._file_contents)

    def _test_content_type_update(self, file, file_message):
        for content_type in [
            'application/octet-stream',
            'application/octet-stream',
            'text/csv; charset="utf-8"',
            'application/octet-stream',
            'text/plain',
        ]:
            changed_message = {
                **file_message,
                'file': attrs.evolve(file, content_type=content_type).to_json()
            }
            old_content_types = self._get_content_types_from_info_object(file)
            event = self._mirror_event(changed_message)
            self._mirror_controller.mirror(event)
            new_content_types = self._get_content_types_from_info_object(file)
            if content_type in old_content_types:
                self.assertEqual(old_content_types, new_content_types)
            else:
                self.assertIn(content_type, new_content_types)

    @cached_property
    def _info_schema(self) -> JSON:
        version = self._service.info_schema_version
        schema = self._mirror_controller.get_schema('mirror', 'info', version)
        return schema

    def _get_content_types_from_info_object(self, file) -> list[str]:
        service = self._service
        info = service.info(file)
        jsonschema.validate(info, self._info_schema)
        content_types = info['content-type']
        self.assertIsInstance(content_types, list)
        self.assertEqual(sorted(set(content_types)), content_types)
        return content_types

    def test_info_schema_response(self):
        client = http_client(log)
        file = MagicMock(content_type='text/plain')
        info = self._service._info(file)
        schema_url = info['$schema']
        response = client.request('GET', schema_url)
        self.assertEqual(200, response.status, response.data)
        schema = json.loads(response.data)
        self.assertEqual(self._info_schema, schema)
        jsonschema.validate(info, schema)

    def test_info_schema(self):
        schema = self._info_schema
        instance = {
            'content-type': ['application/binary'],
            '$schema': 'https://localhost/schemas/mirror/info/v2.json'
        }
        jsonschema.validate(instance, schema)
        invalid_instances = [
            {
                'content-type': ['application/binary'],
                '$schema': 'https://localhost/schemas/mirror/info/v0.json'
            },
            {
                'content-type': 'application/binary',
                '$schema': 'https://localhost/schemas/mirror/info/v3.json'
            },
            {
                '$schema': 'https://localhost/schemas/mirror/info/v4.json'
            }
        ]
        for instance in invalid_instances:
            with self.assertRaises(jsonschema.exceptions.ValidationError):
                jsonschema.validate(instance, schema)

    def test_files_not_mirrored(self):
        self._create_mock_queues(config.mirror_queue_names)

        with self.subTest(no_mirror=True):
            messages = self._mirror_sources(enable=False)
            self.assertEqual([], messages)

        with self.subTest(mirror_limit=-1):
            with self._patch_mirror_limit(self.catalog, -1):
                messages = self._mirror_sources()
                self.assertEqual([], messages)

        with self.subTest(mirror_limit=self._file.size):
            too_big = attrs.evolve(self._file,
                                   uuid='2873c8ef-8f76-4ccf-add7-26afe8c62873',
                                   size=self._file.size + 1)
            source_message = self._test_mirror_sources()
            partition_message = self._test_mirror_source(source_message)
            with self._patch_mirror_limit(self.catalog, self._file.size):
                self._test_mirror_partition(partition_message, [too_big, self._file])

    def test_multi_part_upload(self):
        self._create_mock_queues(config.mirror_queue_names)
        min_size = aws.s3_min_part_size
        file_size = min_size + 1

        big_contents = self._file_contents + (b'0' * (file_size - len(self._file_contents)))
        assert len(big_contents) == file_size
        big_file = attrs.evolve(self._file,
                                size=file_size,
                                sha256=hashlib.sha256(big_contents).hexdigest())

        def download(_self, _file, part: FilePart | None = None) -> bytes:
            return big_contents[part.offset:part.offset + part.size]

        # Skip over mirror_source and mirror_partition to keep things simple
        self._send_mirror_message(self._mirror_file_message(big_file))
        with patch.object(FilePart, 'default_size', new=min_size):
            with self._patch_download(new=download):
                for action in ['MirrorFileAction', 'MirrorPartAction', 'FinalizeFileAction']:
                    message = one(self._read_mirror_queue())
                    event = self._mirror_event(message)
                    self.assertEqual(action, json.loads(one(event).body)['action'])
                    with self.assertNoLogs(mirror_service.log, level='WARNING'):
                        self._mirror_controller.mirror(event)
        self._validate_file_contents(big_file, big_contents)

    def test_download_size_mismatch(self):
        file, contents = self._file, self._file_contents
        first_part = FilePart(index=0, offset=0, size=10)
        second_part = first_part.next(file)

        def content_range(part: FilePart, total: int | str) -> JSON:
            return {'Content-Range': f'bytes {part.offset}-{part.offset + part.size - 1}/{total}'}

        too_big = file.size + 1
        for part, headers, warning_size in [
            (None, {'Content-Length': str(file.size)}, None),
            (None, {'Content-Length': str(too_big)}, too_big),
            (None, {}, None),
            (first_part, content_range(first_part, file.size), None),
            (first_part, content_range(first_part, too_big), too_big),
            (first_part, content_range(first_part, '*'), None),
            # Only the first part's response is checked
            (second_part, content_range(second_part, too_big), None)
        ]:
            with self.subTest(part=part, headers=headers):
                if part is None:
                    status, body = 200, contents
                else:
                    status, body = 206, contents[part.offset:part.offset + part.size]
                response = urllib3.HTTPResponse(status=status,
                                                headers=headers,
                                                body=BytesIO(body),
                                                preload_content=False)
                service = self._service
                with (
                    patch.object(MirrorWorkerService, '_repository_url', return_value='https://fake-domain.lan/foo'),
                    patch.object(service._http_client, 'request', return_value=response)
                ):
                    if warning_size is None:
                        with self.assertNoLogs(mirror_service.log, level='WARNING'):
                            service._download(file, part)
                    else:
                        with self.assertLogs(mirror_service.log, level='WARNING') as logs:
                            service._download(file, part)
                        expected = [
                            f'Size of file in repository ({warning_size}) differs '
                            f'from that in the metadata of {file!r}'
                        ]
                        self.assertEqual(expected, [r.getMessage() for r in logs.records])

    def test_multi_part_upload_abort_on_race(self):
        self._create_mock_queues(config.mirror_queue_names)
        min_size = aws.s3_min_part_size
        file_size = min_size + 1

        big_contents = self._file_contents + (b'0' * (file_size - len(self._file_contents)))
        assert len(big_contents) == file_size
        big_file = attrs.evolve(self._file,
                                size=file_size,
                                sha256=hashlib.sha256(big_contents).hexdigest())

        def download(_self, _file, part: FilePart | None = None) -> bytes:
            return big_contents[part.offset:part.offset + part.size]

        self._send_mirror_message(self._mirror_file_message(big_file))
        with patch.object(FilePart, 'default_size', new=min_size):
            with self._patch_download(new=download):
                # Process MirrorFileAction, which starts the multipart upload
                # and uploads the first part
                message = one(self._read_mirror_queue())
                event = self._mirror_event(message)
                self.assertEqual('MirrorFileAction',
                                 json.loads(one(event).body)['action'])
                self._mirror_controller.mirror(event)

                # Simulate another worker completing the upload by creating the
                # file object and the info object before MirrorPartAction is
                # processed
                self._s3.put_object(Bucket=self._bucket_name(big_file),
                                    Key=self._service._file_object_key(big_file),
                                    Body=big_contents)
                self._service._create_info(big_file)

                # Process MirrorPartAction, which should detect the info object
                # and abort the upload instead of continuing
                message = one(self._read_mirror_queue())
                event = self._mirror_event(message)
                self.assertEqual('MirrorPartAction',
                                 json.loads(one(event).body)['action'])
                with self.assertNoLogs(mirror_service.log, level='WARNING'):
                    self._mirror_controller.mirror(event)

        # No further messages should have been queued
        self.assertEqual([], self._read_mirror_queue())

        # The info object should exist and be valid
        content_types = self._get_content_types_from_info_object(big_file)
        self.assertEqual([big_file.content_type], content_types)

    def test_object_key_round_trip(self):
        service = self._service
        digest = Digest(type='sha256', value='abcdef1234567890' * 4)

        with self.subTest('info_key'):
            info_key = service._object_key(service.info_prefix, digest, extension='.json')
            prefix, parsed_digest, extension = service._parse_object_key(info_key)
            self.assertEqual(service.info_prefix, prefix)
            self.assertEqual(digest, parsed_digest)
            self.assertEqual('.json', extension)

        with self.subTest('file_key'):
            file_key = service._object_key(service.file_prefix, digest, extension='')
            prefix, parsed_digest, extension = service._parse_object_key(file_key)
            self.assertEqual(service.file_prefix, prefix)
            self.assertEqual(digest, parsed_digest)
            self.assertEqual('', extension)

        with self.subTest('info_key_to_file_key'):
            info_key = service._object_key(service.info_prefix, digest, extension='.json')
            file_key = service._info_key_to_file_key(info_key)
            expected = service._object_key(service.file_prefix, digest, extension='')
            self.assertEqual(expected, file_key)

    def test_mark(self):
        self._create_mock_queues(config.mirror_queue_names)
        file = self._file

        # First, mirror the file normally
        self._test_mirror_file(file,
                               self._mirror_file_message(file),
                               self._file_contents)

        # Record the info object's LastModified before marking
        info_key = self._service._info_object_key(file)
        bucket = self._bucket_name(file)
        before = self._s3.head_object(Bucket=bucket, Key=info_key)['LastModified']

        # Small delay so that LastModified will differ
        time.sleep(1)

        # Mirror the same file again with mark=True
        mark_message = {**self._mirror_file_message(file), 'mark': True}
        event = self._mirror_event(mark_message)
        self._mirror_controller.mirror(event)

        # The info object should have been touched
        after = self._s3.head_object(Bucket=bucket, Key=info_key)['LastModified']
        self.assertGreater(after, before)

    def _assert_objects_exist(self, bucket: str, *keys: str):
        for key in keys:
            self._s3.head_object(Bucket=bucket, Key=key)

    def _assert_objects_not_found(self, bucket: str, *keys: str):
        for key in keys:
            with self.assertRaises(botocore.exceptions.ClientError) as cm:
                self._s3.head_object(Bucket=bucket, Key=key)
            self.assertEqual('404', cm.exception.response['Error']['Code'])

    def test_sweep(self):
        self._create_mock_queues(config.mirror_queue_names)
        service = self._service
        file = self._file

        # Mirror a file so there's something in the bucket
        self._test_mirror_file(file,
                               self._mirror_file_message(file),
                               self._file_contents)

        # Create a garbage info+file object pair by writing directly to S3
        garbage_digest = Digest(type='sha256', value='00' * 32)
        garbage_info_key = service._object_key(service.info_prefix, garbage_digest, extension='.json')
        garbage_file_key = service._object_key(service.file_prefix, garbage_digest, extension='')
        bucket = self._bucket_name(file)
        self._s3.put_object(Bucket=bucket, Key=garbage_info_key, Body=b'{}')
        self._s3.put_object(Bucket=bucket, Key=garbage_file_key, Body=b'garbage')

        # Small delay, then write the .marked object
        time.sleep(1)
        service._write_marked()

        # Small delay, then touch the live file's info to mark it as live
        time.sleep(1)
        info_key, file_key = service._info_object_key(file), service._file_object_key(file)
        info_data = self._s3.get_object(Bucket=bucket, Key=info_key)['Body'].read()
        self._s3.put_object(Bucket=bucket, Key=info_key,
                            Body=info_data,
                            ContentType='application/json')

        with self.subTest('dry_run'):
            service._sweep(dry_run=True)
            # Garbage should still exist
            self._assert_objects_exist(bucket, garbage_info_key, garbage_file_key)

        with self.subTest('sweep'):
            service._sweep(dry_run=False)
            # Garbage should be deleted
            self._assert_objects_not_found(bucket, garbage_info_key, garbage_file_key)
            # Live file should still exist
            self._assert_objects_exist(bucket, info_key, file_key)
            # .swept marker should exist
            self._assert_objects_exist(bucket, service._swept_key)
