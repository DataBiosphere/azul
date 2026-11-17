from abc import (
    ABCMeta,
    abstractmethod,
)
from collections import (
    defaultdict,
)
from collections.abc import (
    Callable,
)
from datetime import (
    datetime,
)
from functools import (
    partial,
    singledispatchmethod,
)
import json
import logging
import math
import time
from typing import (
    ClassVar,
    Iterable,
    Iterator,
    Protocol,
    Self,
    TYPE_CHECKING,
    cast,
    final,
)
from uuid import (
    UUID,
    uuid4,
    uuid5,
)

import attr
import attrs
from furl import (
    furl,
)
import urllib3

from azul import (
    CatalogName,
    config,
)
from azul.auth import (
    indexer_authentication,
)
from azul.deployment import (
    aws,
)
from azul.http import (
    HasCachedHttpClient,
    read_large_http_response,
)
from azul.lib import (
    R,
    cache,
    cached_property,
    mutable_furl,
)
from azul.lib.attrs import (
    SerializableAttrs,
    devolve,
    serializable,
)
from azul.lib.buffers import (
    BufferReader,
)
from azul.lib.digests import (
    Digest,
    DigestType,
    Hasher,
    get_resumable_hasher,
    hasher_from_json,
    hasher_to_json,
)
from azul.lib.functions import (
    compose,
)
from azul.lib.strings import (
    format_size,
    hex_digits,
)
from azul.lib.types import (
    JSON,
    MutableJSON,
    check_type,
    json_element_strings,
    json_mapping,
)
from azul.plugins import (
    File,
    RepositoryPlugin,
)
from azul.plugins.repository.tdr import (
    TDRPlugin,
)
from azul.queues import (
    Action,
    Queues,
    SQSFifoMessage,
)
from azul.service.source_service import (
    SourceService,
)
from azul.service.storage_service import (
    StorageObjectExists,
    StorageObjectNotFound,
    StorageService,
)
from azul.source import (
    Source,
    SourceRef,
    SourceSpec,
)

if TYPE_CHECKING:
    from mypy_boto3_sqs.service_resource import (
        Queue,
    )

log = logging.getLogger(__name__)


@attrs.frozen(kw_only=True)
class FilePart(SerializableAttrs):
    """
    A part of a mirrored file
    """

    #: The part number, starting at 0 for the first part, unlike S3 API part
    #: numbers, which start at 1.
    #:
    index: int

    #: Offset of the first byte of this part, relative to the start of the file
    #:
    offset: int

    #: The size of this part
    #:
    size: int

    #: Various S3 quotas related to parts and part sizes
    #: https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html
    #:
    min_size: ClassVar[int] = aws.s3_min_part_size
    max_size: ClassVar[int] = aws.s3_max_part_size
    max_num_parts: ClassVar[int] = aws.s3_max_num_parts

    #: In experiments, we observed a download rate of ~25 MB/s for an AWS Lambda
    #: function downloading from GCS. To leave room for network impairments or
    #: other partial outages, the normal download time for a single part should
    #: be one third of the Lambda function timeout. Also, we heuristically
    #: decided for the part size to not exceed 1 GiB in size in stable
    #: deployments, or 256 MiB in elsewhere.
    #:
    default_size: ClassVar[int] = min(
        1024 ** 3 if config.deployment.is_stable else 256 * 1024 ** 2,
        int(config.mirror_lambda_timeout * 25 * 1024 ** 2 / 3)
    )

    assert min_size <= default_size <= max_size

    @classmethod
    def first(cls, file: File) -> Self:
        """
        The first part of the given file, using the given part size.
        """
        part_count = math.ceil(file.size / cls.default_size)
        assert part_count <= cls.max_num_parts, R(
            'Too many parts', part_count, cls.default_size, file)
        return cls(index=0, offset=0, size=min(cls.default_size, file.size))

    def next(self, file: File) -> Self | None:
        """
        The part following this part in the given file, or None if this is the
        last part.
        """
        next_offset = self.offset + self.size
        if next_offset == file.size:
            return None
        elif 0 < next_offset < file.size:
            next_index = self.index + 1
            next_size = min(self.size, file.size - next_offset)
            return attr.evolve(self, index=next_index, offset=next_offset, size=next_size)
        else:
            assert False, R('Part range exceeds file size', self, file)


class SchemaUrlFunc(Protocol):

    def __call__(self, *, name: str, version: int) -> mutable_furl: ...


@attrs.frozen(kw_only=True)
class MirrorAction(Action, metaclass=ABCMeta):
    catalog: CatalogName

    #: When performing a mirror action results in more secondary actions, this
    #: field should be copied from the action being performed to those secondary
    #: actions. When constructing primary actions, this field should be omitted
    #: so that the default is used. The indirection via a class method for the
    #: default factory allows for easy patching during unit tests.
    #:
    operation_id: str = attrs.field(factory=lambda: MirrorAction._operation_id())

    #: When True, info objects are overwritten even if their content hasn't
    #: changed, ensuring their LastModified time is updated. This is used by
    #: the garbage collection mechanism to distinguish referenced objects from
    #: unreferenced ones.
    #:
    mark: bool = False

    @classmethod
    def _operation_id(cls):
        return str(uuid4())

    @property
    @abstractmethod
    def group_id(self) -> tuple[str, ...]:
        """
        The SQS FIFO message group ID of a message about this action. Messages
        in different groups can be handled in parallel. Messages in the same
        group are handled serially. Use this property to prevent concurrent
        actions against a particular resource, by making the ID of that resource
        the group ID of those actions.
        """
        raise NotImplementedError

    @property
    def dedup_id(self) -> tuple[str, ...]:
        """
        The SQS message deduplication ID to use for a message about this action.
        If two messages with the same deduplication ID are sent within 5 min or
        less of each other, the second message will be discarded silently. Use
        this property to avoid redundant work.
        """
        # Since different catalogs may be configured to handle the same file in
        # different ways, we can't conflate two messages that only differ in
        # the catalog they are targeting.
        return str(type(self)), self.catalog, self.operation_id

    def to_sqs(self) -> SQSFifoMessage:
        return SQSFifoMessage(body=json_mapping(self.to_json()),
                              group_id=self._make_id(self.group_id),
                              dedup_id=self._make_id(self.dedup_id))

    dedup_uuid_namespace = UUID('cb3a5301-5ad4-44f4-9020-cd34e7c61d3e')

    def _make_id(self, id: tuple[str, ...]) -> str:
        joiner = ':'
        assert not any(joiner in s for s in id)
        return str(uuid5(self.dedup_uuid_namespace, joiner.join(id)))


@attrs.frozen(kw_only=True)
class MirrorSourceAction(MirrorAction):
    source: SourceRef

    @property
    def group_id(self) -> tuple[str, ...]:
        return self.source.id,

    @property
    def dedup_id(self) -> tuple[str, ...]:
        return *super().dedup_id, self.source.id


@attrs.frozen(kw_only=True)
class MirrorPartitionAction(MirrorSourceAction):
    prefix: str

    @property
    def group_id(self) -> tuple[str, ...]:
        return *super().group_id, self.prefix

    @property
    def dedup_id(self) -> tuple[str, ...]:
        return *super().dedup_id, self.prefix


@attrs.frozen(kw_only=True)
class MirrorFileAction(MirrorPartitionAction):
    file: File

    @property
    @final
    def group_id(self) -> tuple[str, ...]:
        # This method is final because we need to serialize all actions that
        # target a specific file in the mirror bucket.
        digest = self.file.digest
        return digest.type, digest.value

    @property
    def dedup_id(self) -> tuple[str, ...]:
        return *super().dedup_id, self.file.uuid,


@attrs.frozen(kw_only=True)
class FileUpload(SerializableAttrs):
    upload_id: str
    etags: list[str] = serializable(to_json=list,
                                    from_json=compose(list, json_element_strings))
    hasher: Hasher = serializable(to_json=hasher_to_json,
                                  from_json=hasher_from_json)

    def copy(self) -> Self:
        return attrs.evolve(self,
                            etags=self.etags.copy(),
                            hasher=self.hasher.copy())


@attrs.frozen(kw_only=True)
class MultiPartUploadAction(MirrorFileAction):
    upload: FileUpload


@attrs.frozen(kw_only=True)
class MirrorPartAction(MultiPartUploadAction):
    part: FilePart

    @property
    def dedup_id(self) -> tuple[str, ...]:
        return *super().dedup_id, str(self.part.index)


class FinalizeFileAction(MultiPartUploadAction):
    pass


@attrs.frozen(kw_only=True, slots=False)
class MirrorService:
    """
    Service for queuing mirroring work, e.g., sending action messages, and
    reading mirrored files. The most prominent reader of mirrored files is the
    service app.
    """

    catalog: CatalogName

    info_schema_version = 2

    @classmethod
    @cache
    def for_catalog(cls, catalog: CatalogName) -> Self:
        return cls(catalog=catalog)

    @cached_property
    def _queues(self) -> Queues:
        return Queues()

    @property
    def repository_plugin(self) -> RepositoryPlugin:
        return self._source_service.repository_plugin(self.catalog)

    @cached_property
    def _storage(self) -> StorageService:
        bucket = config.mirror_bucket
        if bucket is None or self.catalog in config.integration_test_catalogs:
            bucket = aws.mirror_bucket
        return StorageService(bucket)

    @cached_property
    def _ma_storage(self) -> StorageService:
        bucket = config.ma_mirror_bucket
        if bucket is None or self.catalog in config.integration_test_catalogs:
            bucket = aws.ma_mirror_bucket
        return StorageService(bucket)

    def _storage_for_file(self, file: File) -> StorageService:
        return self._storage_for_source(file.source.spec)

    def _storage_for_source(self, source: SourceSpec) -> StorageService:
        if self._is_public(source):
            return self._storage
        else:
            return self._ma_storage

    def _is_public(self, source_spec: SourceSpec) -> bool:
        public_sources = self._source_service.list_sources(self.catalog,
                                                           authentication=None)
        return any(
            source_spec == source.ref.spec
            for source in public_sources
        )

    @cached_property
    def _source_service(self) -> SourceService:
        return SourceService()

    def will_mirror(self, source: SourceSpec, file_size: int) -> bool:
        """
        Test whether files from the given source, that are of the given size or
        less, will be mirrored when :meth:`mirror_sources` is invoked with
        that source, or when :meth:`mirror_file` is invoked with such a file.
        """
        if self._may_mirror(file_size):
            source_config = self.repository_plugin.sources[source]
            return source_config.mirror
        else:
            return False

    def may_mirror(self) -> bool:
        """
        Test whether it makes sense to request the mirroring of files from the
        current catalog. If this method returns True, such files may or may not
        be mirrored, depending on their size and source. If this method returns
        False, the service will definitely skip mirroring such files.
        """
        return self._may_mirror(0)

    def _may_mirror(self, file_size: int) -> bool:
        if config.enable_mirroring:
            # A mirror limit of -1 disables mirroring of an entire catalog
            max_size = config.catalogs[self.catalog].mirror_limit
            return max_size is None or file_size <= max_size
        else:
            return False

    @classmethod
    def mirror_catalogs(cls, *, mark: bool, it: bool) -> None:
        """
        Mirror all sources in either all normal catalogs, or all integration
        test (IT) catalogs.

        :param mark: Whether to perform the mark phase of garbage collection.
                     Marking involves touching every info object so it should
                     be used with deliberation.

        :param it: Whether to mirror IT or non-IT catalogs.
        """
        # The scope of garbage collection is everything underneath a mirror
        # prefix, which could be shared by multiple catalogs. We need to group
        # catalogs by that prefix so that we write the marker file exactly once
        # per prefix, before mirroring and marking the first catalog sharing
        # that prefix. When we're not marking, this ordering constraint is
        # irrelevant but it doesn't hurt anything either.
        services: dict[str, list[MirrorService]] = defaultdict(list)
        for catalog in config.catalogs.values():
            if catalog.is_integration_test_catalog == it:
                self = cls.for_catalog(catalog.name)
                if self.may_mirror():
                    services[self._mirror_prefix].append(self)
        assert services, R('No catalogs are configured for mirroring')
        for group in services.values():
            if mark:
                group[0]._write_marked()
            for self in group:
                sources = self._source_service.list_sources(self.catalog, indexer_authentication)
                self._mirror_sources(sources, mark=mark)

    def mirror_sources(self, sources: Iterable[Source]) -> None:
        """
        Of the given sources, mirror those that are configured to be mirrored,
        ignoring those that are not.
        """
        self._mirror_sources(sources, mark=False)

    def _mirror_sources(self, sources: Iterable[Source], *, mark: bool) -> None:
        if self.may_mirror():
            def actions():
                for source in sources:
                    if source.config.mirror:
                        log.info('Mirroring files in source %r from catalog %r',
                                 str(source.ref.spec), self.catalog)
                        yield MirrorSourceAction(catalog=self.catalog,
                                                 source=source.ref,
                                                 mark=mark)
                    else:
                        log.info('Not mirroring any files in source %r from catalog %r because '
                                 'mirroring is explicitly disabled',
                                 str(source.ref.spec), self.catalog)

            self._queue_actions(actions())
        else:
            log.info('Not mirroring any files in catalog %r because the file '
                     'size limit is negative', self.catalog)

    def mirror_file(self, source: SourceRef, file: File):
        def actions():
            yield MirrorFileAction(catalog=self.catalog,
                                   source=source,
                                   prefix='',
                                   file=file)

        self._queue_actions(actions())

    def _mirror_queue(self) -> Queue:
        name = config.mirror_queue.name
        return aws.sqs_queue(name)

    def _queue_actions(self, actions: Iterator[MirrorAction]) -> int:
        rate_limit = float(aws.sqs_fifo_rate_limit)
        if config.is_in_lambda:
            rate_limit /= config.mirroring_concurrency
        return self._queues.send_messages(self._mirror_queue(),
                                          map(MirrorAction.to_sqs, actions),
                                          rate_limit=rate_limit)

    #: Since we track the ETags of all parts of a multipart file in SQS
    #: messages, the maximum file size is primarily constrained by the SQS
    #: message size. We observe ETags to be 32-byte hexadecimal strings which,
    #: if represented in a JSON array, take up 35 bytes per item, 36 if the
    #: comma is followed by a space. This limits the number of ETags we can
    #: store in a message, while leaving room for 64 KiB of other information,
    #: and thereby also limits the maximum size of files we can mirror.
    #:
    max_file_size = (
        FilePart.default_size
        * (aws.sqs_max_message_size - 64 * 1024) / 36
    )

    # We should be able to copy files 1.5 TiB in size or larger. Currently, the
    # largest file in the open-access datasets for AnVIL is 1.3 TiB.
    #
    assert 1.5 * 1024 ** 4 <= max_file_size

    def mirror_uri(self,
                   source: SourceRef,
                   file_cls: type[File],
                   file_json: JSON
                   ) -> str | None:
        """
        Return the URI of the mirror copy of the given file from the current
        catalog. If this method returns None, the file was not mirrored, and no
        such URI exists. Otherwise, a mirror copy of the file may or may not
        exist under the returned URI.

        :param source: The source of the file

        :param file_cls: The type of the file.

        :param file_json: the index representation of the file
        """
        # We have to call will_mirror() twice in order to avoid deserializing a
        # file from a source that was configured to not be mirrored because the
        # file metadata in that source is incomplete or broken.
        #
        # FIXME: Files from 1000G snapshot in anvildev can't be mirrored
        #        https://github.com/DataBiosphere/azul/issues/7634
        #
        if self.will_mirror(source.spec, file_size=0):
            file = file_cls.from_index(file_json, source=source)
            if self.will_mirror(source.spec, file.size):
                storage = self._storage_for_source(source.spec)
                return str(furl(scheme='s3',
                                netloc=storage.bucket_name,
                                path=self._file_object_key(file)))
            else:
                return None
        else:
            return None

    def mirror_url(self, file: File) -> str | None:
        if self._info_exists(file):
            storage = self._storage_for_file(file)
            return storage.get_presigned_url(object_key=self._file_object_key(file),
                                             file_name=file.name,
                                             content_type=file.content_type)
        else:
            return None

    def info(self, file: File) -> MutableJSON:
        storage = self._storage_for_file(file)
        return json.loads(storage.get_object(self._info_object_key(file)))

    def _info_exists(self, file: File) -> bool:
        storage = self._storage_for_file(file)
        return storage.object_exists(self._info_object_key(file))

    def _file_exists(self, file: File) -> bool:
        storage = self._storage_for_file(file)
        return storage.object_exists(self._file_object_key(file))

    info_prefix, file_prefix = 'info', 'file'

    def _info_object_key(self, file: File) -> str:
        return self._object_key(self.info_prefix, file.digest, extension='.json')

    def _file_object_key(self, file: File) -> str:
        return self._object_key(self.file_prefix, file.digest, extension='')

    def _object_key(self, prefix: str, digest: Digest, *, extension: str) -> str:
        digest_value = digest.value.lower()
        assert all(c in hex_digits for c in digest_value), R(
            'Expected a hexadecimal digest', digest)
        mirror_prefix = self._mirror_prefix
        return f'{mirror_prefix}{prefix}/{digest_value}.{digest.type}{extension}'

    def _parse_object_key(self, key: str) -> tuple[str, Digest, str]:
        assert key.startswith(self._mirror_prefix), R('Invalid mirror prefix', key)
        rest = key.removeprefix(self._mirror_prefix)
        prefix, sep, file_name = rest.partition('/')
        assert sep, R('Missing separator', key)
        assert prefix in (self.info_prefix, self.file_prefix), R('Invalid prefix', key)
        match file_name.split('.'):
            case [digest_value, digest_type]:
                extension = ''
            case [digest_value, digest_type, extension]:
                extension = '.' + extension
            case _:
                assert False, R('Invalid key', key)
        assert all(c in hex_digits for c in digest_value), R('Invalid digest', key)
        assert check_type(DigestType, digest_type), R('Invalid digest type', key)
        digest = Digest(type=cast(DigestType, digest_type), value=digest_value)
        return prefix, digest, extension

    def _info_key_to_file_key(self, info_key: str) -> str:
        prefix, digest, extension = self._parse_object_key(info_key)
        assert prefix == self.info_prefix and extension == '.json', R(
            'Unexpected info key', info_key)
        return self._object_key(self.file_prefix, digest, extension='')

    @cached_property
    def _mirror_prefix(self) -> str:
        return '_it/' if self.catalog in config.integration_test_catalogs else ''

    @cached_property
    def _marked_key(self) -> str:
        return f'{self._mirror_prefix}.marked'

    @cached_property
    def _swept_key(self) -> str:
        return f'{self._mirror_prefix}.swept'

    def _write_marked(self) -> None:
        """
        Write an empty ``.marked`` object to each mirror bucket at the
        catalog's mirror prefix. Only the object's ``LastModified`` time is
        significant: it records the start of the mark phase and serves as the
        threshold for the subsequent sweep phase.
        """
        key = self._marked_key
        for storage in (self._storage, self._ma_storage):
            log.info('Writing %r to bucket %r', key, storage.bucket_name)
            storage.put_object(object_key=key, data=b'', overwrite=True)

    @classmethod
    def sweep_catalogs(cls, *, dry_run: bool, it: bool) -> None:
        """
        Sweep garbage from mirror buckets for either all normal catalogs, or
        all integration test (IT) catalogs.

        :param dry_run: Whether to report garbage without deleting it.

        :param it: Whether to sweep IT or non-IT catalogs.
        """
        # The scope of garbage collection is everything underneath a mirror
        # prefix, which could be shared by multiple catalogs. We need to group
        # catalogs by that prefix and perform the sweeping using the service
        # instance for one of the catalogs, it doesn't matter which one.
        services: dict[str, MirrorService] = {}
        for catalog in config.catalogs.values():
            if catalog.is_integration_test_catalog == it:
                self = cls.for_catalog(catalog.name)
                if self.may_mirror():
                    services.setdefault(self._mirror_prefix, self)
        assert services, R('No catalogs are configured for mirroring')
        for self in services.values():
            self._sweep(dry_run=dry_run)

    def _sweep(self, *, dry_run: bool) -> None:
        summaries: list[Callable[[], None]] = []
        for storage in (self._storage, self._ma_storage):
            marked_key = self._marked_key
            try:
                response = storage.head_object(marked_key)
            except StorageObjectNotFound:
                assert False, R('No such object', marked_key, storage.bucket_name)
            else:
                threshold = response['LastModified']
                summary = self._sweep_storage(storage, threshold=threshold, dry_run=dry_run)
                summaries.append(summary)
        log.info('--- Summary ---')
        for summary in summaries:
            summary()

    def _sweep_storage(self,
                       storage: StorageService,
                       *,
                       threshold: datetime,
                       dry_run: bool
                       ) -> Callable[[], None]:
        log.info('Sweeping bucket %r with threshold %r',
                 storage.bucket_name, threshold)
        info_dir = self._mirror_prefix + self.info_prefix + '/'
        num_files, total_size = 0, 0
        for obj in storage.list_objects(info_dir):
            if obj['LastModified'] < threshold:
                info_key = obj['Key']
                file_key = self._info_key_to_file_key(info_key)
                try:
                    file_head = storage.head_object(file_key)
                except StorageObjectNotFound:
                    log.warning('Garbage file object not found: %r', file_key)
                else:
                    total_size += file_head['ContentLength']
                num_files += 1
                if dry_run:
                    log.info('Would delete %r and %r', info_key, file_key)
                else:
                    log.info('Deleting %r and %r', info_key, file_key)
                    storage.delete_objects([info_key, file_key])
        if dry_run:
            log.info('Would write %r to %r',
                     self._swept_key, storage.bucket_name)
        else:
            log.info('Writing %r to %r',
                     self._swept_key, storage.bucket_name)
            storage.put_object(object_key=self._swept_key,
                               data=b'',
                               overwrite=True)
        verb = 'Would delete' if dry_run else 'Deleted'
        return partial(log.info,
                       '%s %d file(s) (%s total) from %r',
                       verb, num_files, format_size(total_size), storage.bucket_name)

    def delete_it_files(self):
        """
        Delete all objects under the catalog's mirror prefix from both mirror
        buckets. Currently, the mirror prefix is only used to distinguish IT
        catalogs from non-IT catalogs, so if an IT catalog is specified,
        objects from *all* IT catalogs will be deleted, not just the specified
        catalog.
        """
        assert self.catalog in config.integration_test_catalogs, R(
            'Not an IT catalog', self.catalog)
        prefix = self._mirror_prefix
        assert len(prefix) > 1 and prefix.endswith('/'), prefix
        for storage in (self._storage, self._ma_storage):
            assert storage.bucket_name not in [config.mirror_bucket,
                                               config.ma_mirror_bucket]
            object_keys = storage.list_keys(prefix)
            assert len(object_keys) <= 300, R('Too many objects', len(object_keys))
            for object_key in object_keys:
                assert object_key.startswith(prefix), (object_key, prefix)
            storage.delete_objects(object_keys, batch_size=100)


@attrs.frozen(kw_only=True, slots=False)
class MirrorWorkerService(MirrorService, HasCachedHttpClient):
    """
    Service that carries out mirroring work. Requires a mechanism to compose
    schema URLs. This function is currently offered by the indexer app, so
    another way to view this service class is as an encapsulation of the
    mirroring work done by the indexer app.
    """

    _schema_url_func: SchemaUrlFunc

    # We don't store the mirrored files' actual content type(s) in S3's
    # `Content-Type` metadata because a single file object may store the
    # contents of multiple file metadata entities, which may declare different
    # content types for the same data. When file objects are downloaded from the
    # mirror bucket via Azul, this value will be overridden with the requested
    # file's actual content type via a query parameter in the signed URL.
    #
    # Files mirrored prior to this change may erroneously specify a different
    # value in the `Content-Type` metadata. We haven't found an efficient way to
    # update the content type of an existing object without copying its data.
    #
    _file_object_content_type = 'application/octet-stream'

    def mirror(self, action: MirrorAction):
        assert action.catalog == self.catalog, R(
            'Action references unexpected catalog', action, self.catalog)
        self._queue_actions(self._mirror(action))

    @singledispatchmethod
    def _mirror(self, a: MirrorAction):
        raise NotImplementedError

    @_mirror.register
    def _(self, a: MirrorSourceAction) -> Iterator[MirrorAction]:
        plugin = self.repository_plugin
        # The desired partition size depends on the maximum number of messages
        # we can send in one Lambda invocation, because queueing the individual
        # mirror_file messages turns out to dominate the running time of
        # handling a mirror_source message.
        partition_size = min(plugin.max_partition_size, int(
            aws.sqs_fifo_rate_limit  # max. # of SendMessage calls per second
            * Queues.batch_size  # number of messages per call
            * config.mirror_lambda_timeout  # max. duration of the invocation
            / config.mirroring_concurrency  # number of concurrent invocations
            / 2  # safety margin
        ))
        source = plugin.partition_source_for_mirroring(a.catalog,
                                                       a.source,
                                                       partition_size)
        prefix = source.prefix
        assert prefix is not None, source
        log.info('Queueing %d partitions of source %r in catalog %r',
                 prefix.num_partitions, str(source.spec), a.catalog)

        for partition in prefix.partition_prefixes():
            yield devolve(MirrorPartitionAction, a, source=source, prefix=partition)

    @_mirror.register
    def _(self, a: MirrorPartitionAction) -> Iterator[MirrorAction]:
        files = self.repository_plugin.list_files(a.source, a.prefix)
        for file in files:
            assert file.size <= self.max_file_size, R(
                'File too big', file, self.max_file_size)
            if self.will_mirror(file.source.spec, file.size):
                yield devolve(MirrorFileAction, a, file=file)
            else:
                log.info('Not mirroring file to save cost: %r', file)
        log.info('Queued %d files in partition %r of source %r in catalog %r',
                 len(files), a.prefix, str(a.source), a.catalog)

    @_mirror.register
    def _(self, a: MirrorFileAction) -> Iterator[MirrorAction]:
        if self._info_exists(a.file):
            # Note that this check is a best effort only and does not completely
            # prevent the creation of multiple uploads to the same file object.
            # In fact, such a race is very likely if the info object is absent
            # while the queue contains multiple MirrorFileActions for files of
            # the same digest but different uuids. The larger the file, the more
            # likely the race, but the race can occur for small files, too, if
            # the actions are close to each other in the queue, increasing the
            # probability that they are handled concurrently.
            log.info('File is already mirrored, skipping upload: %r', a.file)
            self._check_file_object(a.file)
            self._update_info(a.file, mark=a.mark)
        elif self._file_exists(a.file):
            assert False, R('File object is already present', a.file)
        else:
            part_size = FilePart.default_size
            if a.file.size <= part_size:
                log.info('Mirroring file via standard upload: %r', a.file)
                self._mirror_file(a.file)
                log.info('Successfully mirrored file via standard upload: %r', a.file)
            else:
                log.info('Mirroring file via multi-part upload: %r', a.file)
                upload = self._create_upload(a.file)
                next_part = self._mirror_first_part(a.file, upload)
                yield devolve(MirrorPartAction, a, upload=upload, part=next_part)

    def _mirror_file(self, file: File):
        """
        Upload the file in a single request. For larger files, use
        :meth:`begin_mirroring_file` instead.
        """
        hasher = get_resumable_hasher(file.digest.type)
        file_content = self._download(file)
        hasher.update(file_content)
        self._verify_digest(file, hasher)
        storage = self._storage_for_file(file)
        # We could pass the mutable bytearray in file_content directly, but
        # boto3 copies it as a whole. The BufferReader wrapper prevents that
        # copy and instead causes boto3 to copy it to the socket in chunks.
        storage.put_object(object_key=self._file_object_key(file),
                           data=BufferReader(file_content),
                           content_type=self._file_object_content_type,
                           overwrite=False)
        self._create_or_update_info(file)

    def _create_upload(self, file: File) -> FileUpload:
        object_key = self._file_object_key(file)
        content_type = self._file_object_content_type
        storage = self._storage_for_file(file)
        upload_id = storage.create_multipart_upload(object_key=object_key,
                                                    content_type=content_type)
        return FileUpload(upload_id=upload_id,
                          hasher=get_resumable_hasher(file.digest.type),
                          etags=[])

    def _mirror_first_part(self, file: File, upload: FileUpload) -> FilePart:
        first_part = FilePart.first(file)
        next_part = self._mirror_part(file, upload, first_part)
        # We shouldn't have started an MP upload for only one part
        assert next_part is not None
        return next_part

    def _mirror_part(self,
                     file: File,
                     upload: FileUpload,
                     part: FilePart
                     ) -> FilePart | None:
        log.info('Uploading part #%d of file %r', part.index, file)
        content = self._download(file, part)
        upload.hasher.update(content)
        storage = self._storage_for_file(file)
        # We could pass the mutable bytearray in content directly, but boto3
        # copies it as a whole. The BufferReader wrapper prevents that copy and
        # instead causes boto3 to copy it to the socket in chunks.
        etag = storage.upload_multipart_part(object_key=self._file_object_key(file),
                                             upload_id=upload.upload_id,
                                             part_number=part.index + 1,
                                             buffer=BufferReader(content))
        upload.etags.append(etag)
        next_part = part.next(file)
        return next_part

    @_mirror.register
    def _(self, a: MirrorPartAction) -> Iterator[MirrorAction]:
        if self._info_exists(a.file):
            # This short-circuit is not as effective as one might think.
            # Redundant MirrorFileActions for the same digest tend to be
            # clustered together in the queue, so the concurrent uploads
            # progress roughly in lockstep and all finish at about the same
            # time. The info object only appears after one of them completes,
            # by which point the others are nearly done, too. See #8162.
            log.info('File was already mirrored, aborting upload %r of %r',
                     a.upload.upload_id, a.file)
            object_key = self._file_object_key(a.file)
            storage = self._storage_for_file(a.file)
            storage.abort_multipart_upload(object_key=object_key,
                                           upload_id=a.upload.upload_id)
            self._check_file_object(a.file)
            self._update_info(a.file, mark=True)
        else:
            # Some upload field values are mutable so we should make a copy
            upload = a.upload.copy()
            next_part = self._mirror_part(a.file, upload, a.part)
            if next_part is None:
                log.info('Uploaded all %d parts for file %r', len(upload.etags), a.file)
                yield devolve(FinalizeFileAction, a, upload=upload)
            else:
                yield devolve(MirrorPartAction, a, upload=upload, part=next_part)

    @_mirror.register
    def _(self, a: FinalizeFileAction) -> Iterator[MirrorAction]:
        assert len(a.upload.etags) > 0
        self._verify_digest(a.file, a.upload.hasher)
        object_key = self._file_object_key(a.file)
        storage = self._storage_for_file(a.file)
        try:
            storage.complete_multipart_upload(object_key=object_key,
                                              upload_id=a.upload.upload_id,
                                              etags=a.upload.etags,
                                              overwrite=False)
        except StorageObjectExists:
            log.info('Discarding redundant upload %r of %r', a.upload.upload_id, a.file)
            storage.abort_multipart_upload(object_key=object_key,
                                           upload_id=a.upload.upload_id)
            self._check_file_object(a.file)
        self._create_or_update_info(a.file)
        log.info('Successfully mirrored file via multi-part upload: %r', a.file)
        return iter(())

    def _check_file_object(self, file: File):
        """
        Log a warning if the file object for the given file is absent, or if
        its size differs from that of the file according to the metadata. Use
        this method for file objects that weren't uploaded by the current
        action. The size of those that were is checked during the download.
        """
        # FIXME: Mirror should check the file size against the metadata
        #        https://github.com/DataBiosphere/azul/issues/7279
        object_key = self._file_object_key(file)
        storage = self._storage_for_file(file)
        try:
            object_size = storage.head_object(object_key)['ContentLength']
        except StorageObjectNotFound:
            log.warning('File object %r not found for %r', object_key, file)
        else:
            if object_size != file.size:
                log.warning('Size of file object %r (%d) differs from that in the metadata of %r',
                            object_key, object_size, file)

    def _check_source_size(self, file: File, response: urllib3.BaseHTTPResponse):
        """
        Log a warning if the size of the given file in the repository differs
        from that of the file according to the metadata. The size in the
        repository is taken from the given response to a request for the
        contents of the file, or a part thereof.
        """
        # FIXME: Mirror should check the file size against the metadata
        #        https://github.com/DataBiosphere/azul/issues/7279
        if response.status == 200:
            source_size = response.headers.get('Content-Length')
        else:
            # The total size follows the slash, and is `*` if unknown
            content_range = response.headers.get('Content-Range', '/*')
            source_size = content_range.rpartition('/')[2]
        if source_size not in (None, '*') and int(source_size) != file.size:
            log.warning('Size of file in repository (%s) differs from that in the metadata of %r',
                        source_size, file)

    def _info(self, file: File, old_info: JSON | None = None) -> JSON:
        content_types: set[str] = set()
        content_type = 'content-type'
        if old_info is not None:
            old_content_types = old_info[content_type]
            if old_content_types is None:
                # Info objects in AnVIL are invalid against their schema
                # https://github.com/DataBiosphere/azul/issues/7675
                pass
            elif isinstance(old_content_types, str):
                # Content type in mirror info objects inconsistent with index
                # https://github.com/DataBiosphere/azul/issues/7193
                pass
            elif isinstance(old_content_types, list):
                content_types.update(json_element_strings(old_content_types))
            else:
                assert False, type(old_content_types)
        if file.content_type is not None:
            content_types.add(file.content_type)
        return {
            content_type: sorted(content_types),
            '$schema': str(self._schema_url_func(name='info',
                                                 version=self.info_schema_version)),
        }

    def _update_info(self, file: File, *, mark: bool):
        """
        Update the info object for the given file.

        :param mark: Write the file even if it is already up-to-date, ensuring
                     that its LastModified attribute is set to the current time

        :raise StorageObjectNotFound: if the info object is absent
        """

        def update(data: bytes) -> bytes:
            return json.dumps(self._info(file, json.loads(data))).encode()

        key = self._info_object_key(file)
        storage = self._storage_for_file(file)
        storage.update_object(key, update, content_type='application/json', touch=mark)

    def _create_info(self, file: File):
        """
        Create the info object for the given file.

        :raise StorageObjectExists: if the info object already exists
        """
        object_key = self._info_object_key(file)
        info = self._info(file)
        storage = self._storage_for_file(file)
        storage.put_object(object_key=object_key,
                           data=json.dumps(info).encode(),
                           content_type='application/json',
                           overwrite=False)

    def _create_or_update_info(self, file: File):
        """
        Ensure that an up-to-date info object exists for the given file,
        creating it if necessary. Upon return, the info object's LastModified
        time will be current.

        Use this method in cases where multiple mirror threads may be uploading
        duplicates, i.e. files with the same digest but a different uuid.
        """
        try:
            self._create_info(file)
        except StorageObjectExists:
            self._update_info(file, mark=True)

    def _repository_url(self, file: File) -> str:
        plugin = self.repository_plugin
        assert isinstance(plugin, TDRPlugin), R(
            'Only TDR catalogs are supported', self.catalog)
        assert file.drs_uri is not None, R(
            'File cannot be downloaded', file)
        if self._is_public(file.source.spec):
            authentication = None
        else:
            authentication = indexer_authentication
        repository_url = plugin.file_download_url(file,
                                                  authentication,
                                                  requester_pays=True)
        assert repository_url is not None, file
        return repository_url

    def _download(self, file: File, part: FilePart | None = None) -> bytearray:
        url = self._repository_url(file)
        start = time.time()
        if part is None:
            headers = {}
            size = file.size
            expected_status = 200
        else:
            headers = {'Range': f'bytes={part.offset}-{part.offset + part.size - 1}'}
            size = part.size
            expected_status = 206
        # Ideally we would stream the response, but boto only supports uploading
        # from streams that are seekable.
        response = self._http_client.request('GET', url,
                                             headers=headers,
                                             preload_content=False)
        try:
            if response.status == expected_status:
                # Every part's response reports the size of the whole file, so
                # checking the first one suffices
                if part is None or part.index == 0:
                    self._check_source_size(file, response)
                content = read_large_http_response(response, size)
                log.info('Downloaded %d bytes in %.3fs from file %r',
                         len(content), time.time() - start, file)
                return content
            else:
                raise RuntimeError('Unexpected response from repository', response.status)
        finally:
            # The connection is only returned to the pool once the body has
            # been consumed. With `preload_content=False`, that's for us to do.
            response.release_conn()

    def _verify_digest(self, file: File, hasher: Hasher):
        expected_digest = file.digest
        actual_digest_value = hasher.hexdigest()
        assert expected_digest.value == actual_digest_value, R(
            'File digest value does not match its contents',
            actual_digest_value, file)
