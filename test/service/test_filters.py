from typing import (
    Optional,
)
from unittest.mock import (
    MagicMock,
)

from azul.field_type import (
    pass_thru_str,
)
from azul.filters import (
    FilterJSON,
    Filters,
    FiltersJSON,
    InaccessibleSourceError,
)
from azul.plugins import (
    SpecialField,
    SpecialFields,
)
from azul_test_case import (
    AzulUnitTestCase,
)


class TestFilterReification(AzulUnitTestCase):
    accessible_source = '123'
    accessible_sources = {accessible_source, '456', '789'}
    inaccessible_source = '321'

    assert inaccessible_source not in accessible_sources

    special_fields = SpecialFields(
        source_id=SpecialField.symmetric('sourceId', pass_thru_str),
        source_spec=MagicMock(),
        source_prefix=MagicMock(),
        bundle_uuid=MagicMock(),
        bundle_version=MagicMock(),
        file_uuid=MagicMock(),
        file_name=MagicMock(),
        file_size=MagicMock()
    )

    @property
    def plugin(self):
        return MagicMock(special_fields=self.special_fields)

    def _get_filters(self,
                     *,
                     enforce_access: bool,
                     explicit_sources: Optional[list[str]] = None,
                     explicit_access: Optional[list[Optional[bool]]] = None
                     ) -> FiltersJSON:
        explicit = {
            'cellCount': {
                'within': [[10000, 1000000000]]
            },
            **({} if explicit_sources is None else {
                self.special_fields.source_id.name: {
                    'is': explicit_sources
                }
            }),
            **({} if explicit_access is None else {
                self.special_fields.accessible.name: {
                    'is': explicit_access
                }
            })
        }
        filters = Filters(explicit=explicit, source_ids=self.accessible_sources)
        return filters.reify(plugin=self.plugin, enforce_access=enforce_access)

    def _test_filters(self,
                      expected_source_id_filter: Optional[FilterJSON],
                      *,
                      enforce_access: bool,
                      explicit_sources: Optional[list[str]] = None,
                      explicit_access: Optional[list[Optional[bool]]] = None
                      ):
        expected_filters = {
            'cellCount': {'within': [[10000, 1000000000]]},
            **({} if expected_source_id_filter is None else {
                self.special_fields.source_id.name: expected_source_id_filter
            })
        }
        with self.subTest(explicit_sources=explicit_sources,
                          explicit_access=explicit_access,
                          enforce_access=enforce_access):
            filters = self._get_filters(enforce_access=enforce_access,
                                        explicit_sources=explicit_sources,
                                        explicit_access=explicit_access)
            self.assertEqual(expected_filters, filters)

    def test_implicit(self):
        self._test_filters({'is': sorted(self.accessible_sources)},
                           enforce_access=True)
        self._test_filters(None,
                           enforce_access=False)

    def test_explicit_accessible_sources(self):
        for enforce_access in True, False:
            self._test_filters({'is': [self.accessible_source]},
                               enforce_access=enforce_access,
                               explicit_sources=[self.accessible_source])

    def test_explicit_inaccessible_sources(self):
        for sources in [
            [self.inaccessible_source],
            [self.accessible_source, self.inaccessible_source]
        ]:
            with self.assertRaises(InaccessibleSourceError):
                self._get_filters(enforce_access=True,
                                  explicit_sources=sources)

        self._test_filters({'is': [self.inaccessible_source]},
                           enforce_access=False,
                           explicit_sources=[self.inaccessible_source])

    def test_explicit_access(self):
        for enforce_access in True, False:
            self._test_filters({'is': sorted(self.accessible_sources)},
                               enforce_access=enforce_access,
                               explicit_access=[True])
            self._test_filters({'is': []},
                               explicit_access=[],
                               enforce_access=enforce_access)

        self._test_filters({'is_not': sorted(self.accessible_sources)},
                           explicit_access=[False],
                           enforce_access=False)
        self._test_filters({'is': []},
                           explicit_access=[False],
                           enforce_access=True)
        self._test_filters(None,
                           explicit_access=[True, False],
                           enforce_access=False)
        self._test_filters({'is': sorted(self.accessible_sources)},
                           explicit_access=[True, False],
                           enforce_access=True)

    def test_explicit_access_with_explicit_public_source(self):
        for enforce_access in True, False:
            for explicit_access in [[True], [False, True]]:
                self._test_filters({'is': [self.accessible_source]},
                                   explicit_sources=[self.accessible_source],
                                   explicit_access=explicit_access,
                                   enforce_access=enforce_access)
            for explicit_access in [[], [False]]:
                self._test_filters({'is': []},
                                   explicit_sources=[self.accessible_source],
                                   explicit_access=explicit_access,
                                   enforce_access=enforce_access)

    def test_explicit_access_with_explicit_protected_source(self):
        for explicit_access in [[], [True], [False], [True, False]]:
            with self.assertRaises(InaccessibleSourceError):
                self._get_filters(enforce_access=True,
                                  explicit_sources=[self.inaccessible_source],
                                  explicit_access=explicit_access)
            is_filter = [self.inaccessible_source] if False in explicit_access else []
            self._test_filters({'is': is_filter},
                               explicit_sources=[self.inaccessible_source],
                               enforce_access=False,
                               explicit_access=explicit_access)
