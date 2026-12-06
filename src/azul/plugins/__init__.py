from abc import (
    ABCMeta,
    abstractmethod,
)
import importlib
from inspect import (
    isabstract,
)
import itertools
from typing import (
    Callable,
    ClassVar,
    Iterable,
    Mapping,
    Self,
    Sequence,
    TYPE_CHECKING,
    TypeVar,
    TypedDict,
    cast,
)

import attrs
from furl import (
    furl,
)
from more_itertools import (
    one,
)

from azul import (
    CatalogName,
    config,
)
from azul.auth import (
    Authentication,
)
from azul.drs import (
    CompactDRSURI,
    DRSObject,
    DRSURI,
    HostBasedDRSURI,
    IdentifiersDotOrgClient,
    UnauthenticatedDRSClient,
)
from azul.field_type import (
    FieldType,
    pass_thru_bool,
)
from azul.indexer import (
    Bundle,
    SourcedBundleFQID,
)
from azul.indexer.document import (
    Aggregate,
    DocumentType,
    EntityType,
    FieldPath,
    FieldPathElement,
    IndexName,
)
from azul.indexer.transform import (
    ReplicaTransformer,
    Transformer,
)
from azul.lib import (
    R,
    cached_property,
)
from azul.lib.attrs import (
    DiscriminatingPolymorphicSerializableAttrs,
)
from azul.lib.digests import (
    Digest,
)
from azul.lib.json import (
    DynamicPolymorphicSerializable,
    SerializableEnum,
)
from azul.lib.types import (
    AnyJSON,
    JSON,
    MutableJSON,
    MutableJSONs,
    check_type,
    derived_type_params,
    json_element_strings,
    json_sequence,
    json_str,
)
from azul.lib.uuids import (
    validate_uuid_prefix,
)
from azul.source import (
    Prefix,
    SourceConfig,
    SourceRef,
    SourceSpec,
)

if TYPE_CHECKING:
    # These are only needed for type hints and would otherwise introduce a
    # circular import since the service layer heavily depends on the plugin.
    from azul.service.index_service import (
        SearchResponseStage,
        SummaryResponseStage,
    )
    from azul.service.query_service import (
        SearchAggregationStage,
        SummaryAggregationStage,
    )

#: Field names are used to reference fields in requests to the service, e.g.,
#: when clients specify which fields to filter and sort documents by. They are
#: also used as keys in the termFacets part of a response but only for the
#: fields for which a facet is defined. Field names have to be unique, but
#: different plugins may use different conventions to disambiguate them, such as
#: prefixing the field name with the entity type, either separated by a dot or
#: using a case transition (camel case).
#:
FieldName = str

#: The bijective mapping between field names and field paths.
#:
FieldMapping = Mapping[FieldName, FieldPath]

#: The inverse of the field mapping. It is a less verbose representation in
#: which field paths manifest as the keys in nested dictionaries.
#:
type InverseFieldMapping = Mapping[
    FieldPathElement,
    FieldName | InverseFieldMapping
]

type ColumnMapping = Mapping[FieldPathElement, FieldName | None]
type ManifestConfig = Mapping[FieldPath, ColumnMapping]


def manifest_config_from_json(c: AnyJSON) -> ManifestConfig:
    def f(e: AnyJSON) -> tuple[FieldPath, ColumnMapping]:
        k, v = json_sequence(e)
        assert check_type(ColumnMapping, v)
        return tuple(json_element_strings(k)), cast(ColumnMapping, v)

    return dict(map(f, json_sequence(c)))


def manifest_config_to_json(c: ManifestConfig) -> AnyJSON:
    return [[list(k), v] for k, v in c.items()]


type MutableColumnMapping = dict[FieldPathElement, FieldName]
type MutableManifestConfig = dict[FieldPath, MutableColumnMapping]

type DottedFieldPath = str
type FieldGlobs = list[DottedFieldPath]


def dotted(path_or_element: FieldPathElement | FieldPath,
           *elements: FieldPathElement
           ) -> DottedFieldPath:
    dot = '.'
    if isinstance(path_or_element, FieldPathElement):
        assert dot not in path_or_element, path_or_element
        # The dotted('field') case is pointless, so we won't special-case it
        return dot.join((path_or_element, *elements))
    elif elements:
        return dot.join((*path_or_element, *elements))
    else:
        return dot.join(path_or_element)


def undotted(path: DottedFieldPath) -> FieldPath:
    return tuple(path.split('.'))


class DocumentSlice(TypedDict, total=False):
    """
    Also known in OpenSearch land as a *source filter*, but that phrase has
    a different meaning in Azul.

    https://www.elastic.co/guide/en/elasticsearch/reference/7.10/search-fields.html#source-filtering
    """
    includes: FieldGlobs
    excludes: FieldGlobs


@attrs.frozen(auto_attribs=True, kw_only=True)
class Sorting:
    field_name: FieldName
    descending: bool = attrs.field(default=False)
    max_page_size: int = 1000

    @property
    def order(self) -> str:
        return 'desc' if self.descending else 'asc'


@attrs.frozen(auto_attribs=True, kw_only=True)
class SpecialField:
    """
    See :py:class:`SpecialFields`.
    """

    #: The standalone name of this field, as it appears in filters, the `sort`
    #: request parameter and in the `termFacets` part of a service response.
    #:
    name: FieldName

    #: The name of this field in an inner entity, as it appears in the `hit`
    #: part of a service response.
    #:
    name_in_hit: str  # we currently have no alias for this type of occurrence

    #: The type of this field
    #:
    type: FieldType

    #: Whether this field is dynamically inserted into the service response.
    #: Synthetic fields are not stored in the index.
    #:
    is_synthetic: bool = False

    @classmethod
    def symmetric(cls, name: str, type: FieldType) -> Self:
        return cls(name=name, name_in_hit=name, type=type)

    @classmethod
    def synthetic(cls, name: str, type: FieldType) -> Self:
        return cls(name=name, name_in_hit=name, type=type, is_synthetic=True)


@attrs.frozen(auto_attribs=True, kw_only=True)
class SpecialFields(Iterable[SpecialField]):
    """
    Azul defines a number of fields in each /index/{entity_type} response that
    are synthetic (not directly taken from the metadata) and/or are used
    internally. Their naming is inconsistent between metadata plugin
    implementations. This class encapsulates the naming of these fields so that
    we don't need to litter the source with strings literals and conditionals.

    It is an incomplete abstraction in that it does not express the name of the
    inner entity the field is a property of in the /index/{entity_type}
    response.
    """
    accessible: SpecialField = SpecialField.synthetic('accessible', pass_thru_bool)
    source_id: SpecialField
    source_spec: SpecialField
    source_prefix: SpecialField
    bundle_uuid: SpecialField
    bundle_version: SpecialField
    file_uuid: SpecialField
    file_name: SpecialField
    file_size: SpecialField

    def __iter__(self):
        attr: attrs.Attribute
        for attr in attrs.fields(type(self)):
            yield getattr(self, attr.name)

    @property
    def synthetics(self) -> Iterable[SpecialField]:
        return (field for field in self if field.is_synthetic)


class ManifestFormat(SerializableEnum):
    """
    >>> ManifestFormat.verbatim_jsonl.to_json()
    'verbatim_jsonl'
    >>> ManifestFormat.from_json('verbatim_jsonl')
    <ManifestFormat.verbatim_jsonl: 'verbatim.jsonl'>
    """
    compact = 'compact'
    terra_pfb = 'terra.pfb'
    curl = 'curl'
    verbatim_jsonl = 'verbatim.jsonl'
    verbatim_pfb = 'verbatim.pfb'


class Plugin[BUNDLE: Bundle](metaclass=ABCMeta):
    """
    A base class for Azul plugins. Concrete plugins shouldn't inherit this
    class directly but one of the subclasses of this class. This class just
    defines the mechanism for loading concrete plugins classes and doesn't
    specify any interface to the concrete plugin itself.
    """

    @classmethod
    def load(cls, catalog: CatalogName) -> type[Self]:
        """
        Load and return one of the concrete subclasses of the class this method
        is called on. Which concrete class is returned depends on how the
        catalog is configured. Different catalogs can use different combinations
        of concrete plugin implementations.

        :param catalog: the name of the catalog for which to load the plugin
        """
        assert cls != Plugin, f'Must use a subclass of {cls.__name__}'
        assert isabstract(cls), f'Must use an abstract subclass of {cls.__name__}'
        plugin_type_name = cls._plugin_type_name()
        plugin_package_name = config.catalogs[catalog].plugins[plugin_type_name].name
        return cls._load(plugin_type_name, plugin_package_name)

    @classmethod
    def types(cls) -> Sequence[type[Self]]:
        return cls.__subclasses__()

    @classmethod
    def type_for_name(cls, plugin_type_name: str) -> type[Self]:
        """
        Return the plugin type for the given name.

        Note that the returned class is still abstract. To get a concrete
        implementation of a particular plugin type, call the :meth:`.load`
        method of the class returned by this method. The need to call this
        method is uncommon. Depending on the purpose, say, interacting with
        the repository, a client usually knows the abstract type of plugin
        they'd like to use i.e., :class:`RepositoryPlugin`. The only thing
        they don't know is which concrete implementation of that class to
        use, as that depends on the catalog.
        """
        for subclass in cls.types():
            if subclass.type_name() == plugin_type_name:
                return subclass
        raise ValueError('No such plugin type', plugin_type_name)

    @classmethod
    @abstractmethod
    def type_name(cls) -> str:
        raise NotImplementedError

    @classmethod
    def bundle_cls(cls,
                   plugin_package_name: str
                   ) -> type[BUNDLE]:
        plugin_type_name = cls._plugin_type_name()
        plugin_cls = cls._load(plugin_type_name, plugin_package_name)
        bundle_cls = derived_type_params(plugin_cls, root=Plugin)[BUNDLE]
        assert isinstance(bundle_cls, type)
        assert issubclass(bundle_cls, Bundle), bundle_cls
        return cast(type[BUNDLE], bundle_cls)

    @classmethod
    def _plugin_type_name(cls) -> str:
        assert cls != Plugin, f'Must use a subclass of {cls.__name__}'
        assert isabstract(cls) != Plugin, f'Must use an abstract subclass of {cls.__name__}'
        plugin_type_name = cls.type_name()
        return plugin_type_name

    @classmethod
    def _load(cls, plugin_type_name: str, plugin_package_name: str) -> type[Self]:
        plugin_package_path = f'{__name__}.{plugin_type_name}.{plugin_package_name}'
        plugin_module = importlib.import_module(plugin_package_path)
        plugin_cls = getattr(plugin_module, 'Plugin')
        assert issubclass(plugin_cls, cls), (plugin_cls, cls)
        return plugin_cls


class MetadataPlugin[BUNDLE: Bundle](Plugin[BUNDLE]):

    @classmethod
    def type_name(cls) -> str:
        return 'metadata'

    # If the need arises to parameterize instances of a concrete plugin class,
    # add the parameters to create() and make it abstract.

    @classmethod
    def create(cls) -> Self:
        return cls()

    @abstractmethod
    def transformer_types(self) -> Iterable[type[Transformer]]:
        raise NotImplementedError

    @abstractmethod
    def transformers(self,
                     bundle: BUNDLE,
                     *,
                     delete: bool
                     ) -> Iterable[Transformer]:
        """
        Instantiate all transformer classes.

        :param bundle: the bundle to initialize the transformers with

        :param delete: whether the bundle was deleted
        """
        raise NotImplementedError

    def aggregate_class(self) -> type[Aggregate]:
        """
        Returns the concrete class to use for representing aggregate documents
        in the indexer.
        """
        return Aggregate

    @property
    def string_mapping(self):
        return {
            'type': 'text',
            'fields': {
                'keyword': {
                    'type': 'keyword',
                    'ignore_above': 256
                }
            }
        }

    range_mapping: MutableJSON = {
        # A float (single precision IEEE-754) can represent all integers up to
        # 16,777,216. If we used float values for organism ages in seconds, we
        # would not be able to accurately represent an organism age of
        # 16,777,217 seconds. That is 194 days and 15617 seconds.
        # A double precision IEEE-754 representation loses accuracy at
        # 9,007,199,254,740,993 which is more than 285616415 years.

        # Note that Python's float uses double precision IEEE-754.
        # (https://docs.python.org/3/tutorial/floatingpoint.html#representation-error)
        'type': 'double_range'
    }

    def mapping(self, index_name: IndexName) -> MutableJSON:
        return {
            'numeric_detection': False,
            'properties': {
                # Declare the primary key since it's used as the tiebreaker when
                # sorting. We used to use _uid for that but that's gone in ES 7 and
                # _id can't be used for sorting:
                #
                # https://www.elastic.co/guide/en/elasticsearch/reference/current/breaking-changes-7.0.html#uid-meta-field-removed
                #
                # https://www.elastic.co/guide/en/elasticsearch/reference/current/mapping-id-field.html
                #
                # > The _id field is restricted from use in aggregations, sorting,
                # > and scripting. In case sorting or aggregating on the _id field
                # > is required, it is advised to duplicate the content of the _id
                # > field into another field that has doc_values enabled.
                #
                'entity_id': self.string_mapping,
                **(
                    {
                        'contents': {
                            # All replicas are stored in a single index per catalog,
                            # regardless of entity type, resulting in heterogeneous
                            # documents. Additionally, we don't want ES re-ordering
                            # arrays or dictionary items within replica documents.
                            # Therefore, we disable the mapping for their contents.
                            'type': 'object',
                            'enabled': False
                        }
                    }
                    if index_name.doc_type is DocumentType.replica else
                    {}
                )
            },
            'dynamic_templates': [
                {
                    'strings_as_text': {
                        'match_mapping_type': 'string',
                        'mapping': self.string_mapping
                    }
                },
                {
                    'other_types_with_keyword': {
                        'match_mapping_type': '*',
                        'mapping': {
                            'type': '{dynamic_type}',
                            'fields': {
                                'keyword': {
                                    'type': '{dynamic_type}'
                                }
                            }
                        }
                    }
                }
            ]
        }

    @property
    @abstractmethod
    def exposed_indices(self) -> dict[EntityType, Sorting]:
        """
        The indices for which the service provides an `/index/…` endpoint.
        The return value maps the outer entity type of each exposed index to the
        default values of the request parameters that control the paging and
        ordering of hits returned by the corresponding endpoint.
        """
        raise NotImplementedError

    @property
    @abstractmethod
    def manifest_formats(self) -> Sequence[ManifestFormat]:
        """
        The supported formats for generating a manifest. The first value will be
        used as a default if no format is explicitly specified.
        """
        raise NotImplementedError

    @cached_property
    def field_mapping(self) -> FieldMapping:
        """
        Maps a field's name, as used in service requests for filtering or
        sorting, to the field's path in index documents.
        """

        def invert(v: InverseFieldMapping | FieldName,
                   *path: FieldPathElement
                   ) -> Iterable[tuple[FieldName, FieldPath]]:
            if isinstance(v, dict):
                for k, v in v.items():
                    assert isinstance(k, FieldPathElement)
                    yield from invert(v, *path, k)
            elif isinstance(v, FieldName):
                yield v, path
            else:
                assert False, v

        inversion: dict[FieldName, FieldPath] = {}
        for v, path in invert(self._field_mapping):
            other_path = inversion.setdefault(v, path)
            assert other_path == path, (
                f'Field {v!r} has conflicting paths', path, other_path
            )
        return inversion

    @property
    @abstractmethod
    def _field_mapping(self) -> InverseFieldMapping:
        """
        An inverted and more compact representation of the field mapping. It is
        made up of nested dictionaries where each key is an element in a field's
        path whereas the corresponding value is either the field's name, if the
        key represents the element in the path, or a dictionary otherwise.
        """
        raise NotImplementedError

    def field_name_for_path(self, path: FieldPath) -> FieldName:
        """
        Given the path of a response field, return the name of the field as it
        would need to be referenced in requests, e.g. for filtering or sorting
        by that field.
        """
        value: InverseFieldMapping | FieldName = self._field_mapping
        for element in path:
            assert isinstance(value, Mapping), R('Path too long', path, element, value)
            value = value[element]
        assert isinstance(value, FieldName), R('Path too short', path, value)
        return value

    @property
    @abstractmethod
    def special_fields(self) -> SpecialFields:
        """
        See :py:class:`SpecialFields`.
        """
        raise NotImplementedError

    @abstractmethod
    def download_path(self, outer_entity: JSON, inner_file: JSON) -> str:
        """
        A catalog-unique path to store the given file at, on a user's disk.

        Every file in a catalog must yield a distinct path, or one download
        would overwrite another. How that is ensured is up to each plugin,
        because what distinguishes two files of the same name differs between
        catalogs.

        The returned path is sanitized by the caller, so an implementation need
        not concern itself with characters a file system takes exception to.

        :param outer_entity: A document from an aggregate index

        :param inner_file: One of the inner file entities contained in that
                           outer entity document
        """
        raise NotImplementedError

    @property
    def root_entity_type(self) -> EntityType:
        """
        The type of entity that sits at the root of the entity graph, and that
        all other entities are directly or indirectly associated with.
        Typically, entities of other types are thought of as *belonging to* the
        root entity and this relationship is implied rather than made explicit
        via a foreign key or some other manifestation of a graph connection. The
        mere presence of a `project` entity in a TDR snapshot for HCA, for
        example, implies that all other entities in that snapshot *belong* to
        that project.
        """
        raise NotImplementedError

    @property
    def hot_entity_types(self) -> Iterable[EntityType]:
        """
        The types of inner entities that do not explicitly track their hubs in
        replica documents in order to avoid a large list of hub references in
        the replica document, and to avoid contention when updating that list
        during indexing. This will always include the root type.
        """
        replica_transformer_type = one(
            t for t in self.transformer_types()
            if issubclass(t, ReplicaTransformer)
        )
        hot_entity_types = replica_transformer_type.hot_entity_types().values()
        assert self.root_entity_type in hot_entity_types
        return hot_entity_types

    @property
    def facets(self) -> Sequence[str]:
        return [self.special_fields.source_id.name]

    @property
    @abstractmethod
    def registered_access_contract(self) -> str | None:
        """
        The name of the contract a user accepts to obtain registered access to
        catalogs using this plugin, or None if those catalogs don't offer
        registered access.
        """
        raise NotImplementedError

    @property
    def registered_access_count_buckets(self) -> Iterable[int]:
        """
        The boundaries between the buckets into which a summary for registered
        access quantizes counts, in ascending order. Each count is reported as
        the exclusive upper bound of its bucket. The first bucket starts at 0.
        The boundaries must not end before exceeding every count. The default
        boundaries are 50, 100, 500, 1000, 5000, 10000 and so on, without end.
        """
        return itertools.chain.from_iterable(
            (5 * 10 ** exponent, 10 ** (exponent + 1))
            for exponent in itertools.count(1)
        )

    @property
    def registered_access_size_buckets(self) -> Iterable[int]:
        """
        Like :py:attr:`registered_access_count_buckets` but for sizes in bytes.
        The default boundaries are the powers of two from 64 KiB, without end.
        """
        return (2 ** exponent for exponent in itertools.count(16))

    @property
    @abstractmethod
    def manifest_config(self) -> ManifestConfig:
        raise NotImplementedError

    def verbatim_pfb_entity_id(self, replica: JSON) -> str:
        return json_str(replica['entity_id'])

    def verbatim_pfb_schema(self, replicas: Iterable[JSON]) -> MutableJSONs:
        """
        Generate the azul-specific parts of the PFB schema for the verbatim
        manifest. The default, metadata-agnostic implementation loads all
        replica documents into memory and dynamically generates a schema based
        on their observed shapes. This results in inconsistencies in the schema
        depending on the manifest contents, so subclasses should override this
        method if their metadata adheres to an authoritative schema that can be
        known in advance.

        :param replicas: The replica documents to be described by the PFB schema

        :return: the PFB entity schemas describing the replicas
        """
        from azul.service import (
            avro_pfb,
        )
        return avro_pfb.pfb_schema_from_replicas(replicas)

    def verbatim_pfb_relations(self, replica: JSON) -> list[tuple[str, str]]:
        """
        A list of the replicas that the given replica references/depends on,
        represented as (replica_type, entity_id) pairs.
        """
        return []

    def verbatim_pfb_links(self, replica_type: str) -> MutableJSONs:
        """
        Express the relationships of the given replica type as PFB links
        (https://uc-cdis.github.io/pypfb/#link).
        """
        return []

    @abstractmethod
    def document_slice(self, entity_type: str) -> DocumentSlice | None:
        raise NotImplementedError

    @property
    @abstractmethod
    def summary_response_stage(self) -> type[SummaryResponseStage]:
        raise NotImplementedError

    @property
    @abstractmethod
    def search_response_stage(self) -> type[SearchResponseStage]:
        raise NotImplementedError

    @property
    @abstractmethod
    def summary_aggregation_stage(self) -> type[SummaryAggregationStage]:
        raise NotImplementedError

    @property
    @abstractmethod
    def search_aggregation_stage(self) -> type[SearchAggregationStage]:
        raise NotImplementedError

    @property
    @abstractmethod
    def file_class(self) -> type[File]:
        raise NotImplementedError


class UnsupportedAuthenticationError(Exception):
    """
    The plugin doesn't support the given kind of authentication.
    """


class RepositoryUnauthorizedError(Exception):
    """
    The plugin supports the given authentication but the repository rejected it
    anyway.
    """


class RepositoryForbiddenError(Exception):
    """
    The repository accepted the given authentication but refused access.
    """


# Without slots=False, attrs creates a copy of the class as opposed to
# augmenting the original. A weak reference to the original remains present in
# the __subclasses__ attribute of the superclass until a GC run is performed.
# The attrs documentation explicitly mentions this caveat:
#
# > The type.__subclasses__ attribute needs a garbage collection run (which can
# > be manually triggered using gc.collect()), for the original class to be
# > removed.
#
# https://www.attrs.org/en/stable/glossary.html#term-slotted-classes
#
# In our case, __subclasses__ is used by Plugin.types(), so any caller of that
# may temporarily observe the left-over. This will cause problems like false
# negatives in subclass checks like the one in Plugin._load.
#
# FIXME: Maybe remove the defaults after enabling mypy's disallow_any_generics
#        https://github.com/DataBiosphere/azul/issues/7495
#
@attrs.frozen(auto_attribs=True, kw_only=True, slots=False)
class RepositoryPlugin[BUNDLE: Bundle = Bundle[SourcedBundleFQID],
                       SOURCE_SPEC: SourceSpec = SourceSpec,
                       SOURCE_REF: SourceRef = SourceRef[SourceSpec],
                       BUNDLE_FQID: SourcedBundleFQID = SourcedBundleFQID](
    Plugin[BUNDLE]
):
    catalog: CatalogName

    @classmethod
    def type_name(cls) -> str:
        return 'repository'

    @classmethod
    def create(cls, catalog: CatalogName) -> Self:
        """
        Return a plugin instance suitable for populating the given catalog.
        """
        return cls(catalog=catalog)

    @cached_property
    def sources(self) -> Mapping[SOURCE_SPEC, SourceConfig]:
        """
        The sources the plugin is configured to read metadata from.
        """
        return {
            self.parse_source(source_spec): SourceConfig.from_json(source_config)
            for source_spec, source_config in config.sources(self.catalog).items()
        }

    def _assert_source(self, source: SOURCE_REF):
        """
        Assert that the given source is present in the plugin configuration.
        """
        assert source.spec in self.sources, (source, self.sources)

    def _assert_partition(self, source: SOURCE_REF, prefix: str):
        """
        Assert that the given partition is a valid derivation of the given
        source's configured prefix.
        """
        validate_uuid_prefix(prefix)
        assert source.prefix is not None, source
        assert prefix in source.prefix, (source, prefix)

    @abstractmethod
    def list_sources(self,
                     authentication: Authentication | None
                     ) -> list[SOURCE_REF]:
        """
        List the sources in the underlying repository that are accessible using
        the provided authentication.

        Retrieving this information may require a round-trip to the underlying
        repository.

        The returned set may include sources that the plugin is not configured
        to read metadata from.

        :raise UnsupportedAuthenticationError: if the plugin doesn't support
                                               the kind of the provided
                                               authentication

        :raise RepositoryUnauthorizedError: if the repository rejects the
                                            provided authentication

        :raise RepositoryForbiddenError: if the repository accepts the
                                         provided authentication but refuses
                                         access
        """
        raise NotImplementedError

    def list_source_ids(self,
                        authentication: Authentication | None
                        ) -> set[str]:
        """
        List source IDs in the underlying repository that are accessible using
        the provided authentication. Subclasses should override this method
        if it can be implemented more efficiently than :py:meth:`list_sources`.

        Retrieving this information may require a round-trip to the underlying
        repository.

        The returned set may include the IDs of sources that the plugin is
        not configured to read metadata from.

        :raise UnsupportedAuthenticationError: if the plugin doesn't support
                                               the kind of the provided
                                               authentication

        :raise RepositoryUnauthorizedError: if the repository rejects the
                                            provided authentication

        :raise RepositoryForbiddenError: if the repository accepts the
                                         provided authentication but refuses
                                         access
        """
        return {source.id for source in self.list_sources(authentication)}

    @cached_property
    def _generic_params(self) -> dict[TypeVar, type]:
        params = derived_type_params(type(self), root=RepositoryPlugin)
        assert all(isinstance(p, type) for p in params.values()), params
        return cast(dict[TypeVar, type], params)

    @property
    def source_ref_cls(self) -> type[SOURCE_REF]:
        ref_cls = self._generic_params[SOURCE_REF]
        assert isinstance(ref_cls, type), ref_cls
        assert issubclass(ref_cls, SourceRef), ref_cls
        return cast(type[SOURCE_REF], ref_cls)

    @property
    def bundle_fqid_cls(self) -> type[BUNDLE_FQID]:
        fqid_cls = self._generic_params[BUNDLE_FQID]
        assert isinstance(fqid_cls, type), fqid_cls
        assert issubclass(fqid_cls, SourcedBundleFQID), fqid_cls
        return cast(type[BUNDLE_FQID], fqid_cls)

    def parse_source(self, spec: str) -> SOURCE_SPEC:
        return self.source_ref_cls.spec_cls().parse(spec)

    def resolve_source(self, spec: SOURCE_SPEC) -> SOURCE_REF:
        """
        Return an instance of :class:`SourceRef` for the repository source
        matching the given specification or raise an exception if no such source
        exists.
        """
        ref_cls = self.source_ref_cls
        spec_cls = ref_cls.spec_cls()
        assert isinstance(spec, spec_cls), spec
        id = self._lookup_source_id(spec)
        return ref_cls(id=id, spec=spec, prefix=None)

    @abstractmethod
    def _lookup_source_id(self, spec: SOURCE_SPEC) -> str:
        """
        Return the ID of the specified source or raise an exception if no such
        source exists.
        """
        raise NotImplementedError

    @abstractmethod
    def count_bundles(self, source: SOURCE_REF) -> int:
        """
        The total number of subgraphs in the given source. The source's prefix
        may be None, indicating that the source hasn't been partitioned yet and
        that this method should count all bundles in the source.
        """
        raise NotImplementedError

    @abstractmethod
    def count_files(self, source: SOURCE_REF) -> int:
        """
        The total number of files in the given source. The source's prefix
        may be None, indicating that the source hasn't been partitioned yet and
        that this method should count all files in the source.
        """
        raise NotImplementedError

    # Sanity-check the partition size. We know the upper bound
    # caused some mirror Lambda invocations to time out. The lower
    # bound is hypothetical. It'll likely still work for mirroring,
    # but we'd like to know if partitions get that small. For
    # indexing, the partition size is fixed at the upper bound.
    min_partition_size: ClassVar[int] = 512
    max_partition_size: ClassVar[int] = 8192

    def partition_source_for_indexing(self,
                                      catalog: CatalogName,
                                      source: SOURCE_REF
                                      ) -> SOURCE_REF:
        """
        If the source already has a prefix, return the source. Otherwise, return
        an updated copy of the source with a heuristically computed prefix that
        should be appropriate for indexing in the given catalog.
        """
        partition_size = self.max_partition_size
        return self._partition_source(catalog, source, self.count_bundles, partition_size)

    def partition_source_for_mirroring(self,
                                       catalog: CatalogName,
                                       source: SOURCE_REF,
                                       partition_size: int,
                                       ) -> SOURCE_REF:
        """
        If the source already has a prefix, return the source. Otherwise, return
        an updated copy of the source with a heuristically computed prefix that
        should be appropriate for mirroring in the given catalog.
        """
        return self._partition_source(catalog, source, self.count_files, partition_size)

    def _partition_source(self,
                          catalog: CatalogName,
                          source: SOURCE_REF,
                          counter: Callable[[SOURCE_REF], int],
                          partition_size: int
                          ) -> SOURCE_REF:
        if source.prefix is None:
            count = counter(source)
            is_main = config.deployment.is_main
            is_it = catalog in config.integration_test_catalogs
            # We use the "lesser" heuristic during IT to keep the cost and
            # performance of the tests within reasonable limits
            if is_main and not is_it:
                assert partition_size >= self.min_partition_size, partition_size
                assert partition_size <= self.max_partition_size, partition_size
                prefix = Prefix.for_main_deployment(count, partition_size)
            else:
                prefix = Prefix.for_lesser_deployment(count)
            return source.with_prefix(prefix)
        else:
            return source

    @abstractmethod
    def list_bundles(self,
                     source: SOURCE_REF,
                     prefix: str
                     ) -> list[BUNDLE_FQID]:
        """
        List the bundles in the given source whose UUID starts with the given
        prefix.

        :param source: a reference to the repository source that contains the
                       bundles to list

        :param prefix: a string that should be no more than eight lower-case
                       hexadecimal characters
        """

        raise NotImplementedError

    @abstractmethod
    def fetch_bundle(self, bundle_fqid: BUNDLE_FQID) -> BUNDLE:
        """
        Fetch the given bundle.

        :param bundle_fqid: The fully qualified ID of the bundle to fetch,
                            including its source.
        """
        raise NotImplementedError

    @abstractmethod
    def list_files(self, source: SOURCE_REF, prefix: str) -> list[File]:
        """
        List the files in the given source whose digest value starts with the
        given prefix.

        :param source: A reference to the repository source that contains the
                       files to list

        :param prefix: A string of lower-case hexadecimal characters
        """

        raise NotImplementedError

    def drs_object(self,
                   drs_uri: str,
                   authentication: Authentication | None = None
                   ) -> DRSObject:
        """
        Returns a DRS client that uses the given authentication with requests to
        the DRS server. If a concrete subclass doesn't support authentication,
        it should assert that the argument is ``None``.
        """
        assert authentication is None, type(authentication)
        drs_url = self._resolve_drs_uri(drs_uri)
        return self._unauthenticated_drs.drs_object(drs_url)

    def _resolve_drs_uri(self, drs_uri: str) -> furl:
        drs_uri = DRSURI.parse(drs_uri)
        if isinstance(drs_uri, CompactDRSURI):
            drs_url = drs_uri.to_url(self._identifiers_dot_org)
        elif isinstance(drs_uri, HostBasedDRSURI):
            drs_url = drs_uri.to_url()
        else:
            assert False
        return drs_url

    @cached_property
    def _unauthenticated_drs(self) -> UnauthenticatedDRSClient:
        return UnauthenticatedDRSClient()

    @cached_property
    def _identifiers_dot_org(self) -> IdentifiersDotOrgClient:
        return IdentifiersDotOrgClient()

    @abstractmethod
    def file_download_url(self,
                          file: File,
                          authentication: Authentication | None,
                          replica: str | None = None
                          ) -> str | None:
        """
        Obtain a URL from which the file can be downloaded.

        :param file: The file being downloaded.

        :param authentication: The authentication provided with the download
                               request.

        :param replica: The name of the replica to download the file from.
                        Defaults to the name of the default replica. The set of
                        valid replica names depends on the repository, but each
                        repository must support the default replica.

        :return: The final URL from which the file contents can be downloaded,
                 or None if the file currently cannot be downloaded.
        """
        raise NotImplementedError

    @abstractmethod
    def validate_version(self, version: str) -> None:
        """
        Raise ValueError if the given version string is invalid.
        """
        raise NotImplementedError


@attrs.frozen(auto_attribs=True, kw_only=True)
class File(DiscriminatingPolymorphicSerializableAttrs,
           DynamicPolymorphicSerializable,
           metaclass=ABCMeta):
    """
    A reference to a data file in the repository.
    """

    #: The UUID of the data file. Some plugins use the same UUID for the
    #: file's metadata document.
    uuid: str

    #: The name of the file on the user's disk.
    name: str

    #: Optional version of the file. Defaults to the most recent version.
    version: str | None

    #: The DRS URI of the file in the repository from which to download the
    #: file.
    #:
    #: https://ga4gh.github.io/data-repository-service-schemas/preview/release/drs-1.0.0/docs/#_drs_ids
    #:
    #: Repository plugins that populate the DRS URI (``azul.indexer.Bundle.
    #: drs_uri``) usually require this to be set. Plugins that don't will
    #: ignore this.
    drs_uri: str | None

    #: The file's size on disk in bytes
    size: int

    #: The file's MIME content type, if known
    content_type: str | None = None

    #: The file's source
    source: SourceRef

    @classmethod
    @abstractmethod
    def from_index(cls, hit: JSON, *, source: SourceRef) -> Self:
        """
        Instantiate this class from an entity aggregate document retrieved from
        OpenSearch.
        """
        raise NotImplementedError

    @property
    @abstractmethod
    def digest(self) -> Digest:
        raise NotImplementedError

    @classmethod
    def discriminator(cls) -> str:
        return 'type'
