from unittest.mock import (
    patch,
)

from furl import (
    furl,
)

from azul import (
    config,
)
from azul.chalice import (
    AzulChaliceApp,
)
from azul.lib.json import (
    copy_json,
)
from azul.lib.types import (
    JSON,
)
from azul.logging import (
    configure_test_logging,
)
from azul.openapi import (
    params,
    schema,
)
from azul_test_case import (
    AzulUnitTestCase,
)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging()


@patch('azul.chalice.AzulChaliceApp.base_url', furl('https://fake.url'))
class TestAppSpecs(AzulUnitTestCase):
    title = 'Testing'

    def app(self, spec):
        return AzulChaliceApp(app_name=config.qualified_resource_name('testing'),
                              globals={'__file__': '/app.py'},
                              spec={'info': {'title': self.title}, **spec})

    def test_top_level_spec(self):
        spec = {'foo': 'bar'}
        app = self.app(spec)
        actual_spec = self._assert_info(app._specs, title=self.title)
        self.assertEqual({'foo': 'bar'}, actual_spec)
        self.assertEqual({}, app._paths)
        spec['new key'] = 'new value'
        self.assertNotIn('new key', app.spec(),
                         'Changing input object should not affect specs')

    def test_title(self):
        app = self.app({})
        instance, alias = config.deployment_stage, 'alias'
        canonical = config.lambda_endpoint('testing')
        for url, stage in [
            (canonical, instance),
            (furl('https://testing.alias.url'), alias)
        ]:
            with self.subTest(url=url):
                with (
                    patch('azul.chalice.AzulChaliceApp.base_url', url),
                    patch.object(type(config), 'effective_stage', alias)
                ):
                    title = app.spec()['info']['title']
                app_name = config.qualified_resource_name('testing', stage=stage)
                self.assertEqual(f'{self.title} ({app_name})', title)

    def test_already_annotated_top_level_spec(self):
        with self.assertRaises(AssertionError):
            self.app({'paths': {'/': {'already': 'annotated'}}})

    def test_unannotated(self):
        app = self.app({'foo': 'bar'})

        @app.route('/foo', methods=['GET', 'PUT'], spec={})
        def route():
            pass  # no coverage

        expected = {
            'foo': 'bar',
            'paths': {'/foo': {'get': {}, 'put': {}}},
            'tags': [],
            'servers': [{'url': 'https://fake.url/'}]
        }
        actual_spec = self._assert_default_spec(self._assert_info(app.spec(), title=self._expected_title))
        self.assertEqual(expected, actual_spec)

    def test_just_spec(self):
        app = self.app({'foo': 'bar'})

        @app.route('/foo', methods=['GET', 'PUT'], spec={'a': 'b'})
        def route():
            pass  # no coverage

        expected_spec = {
            'foo': 'bar',
            'paths': {
                '/foo': {
                    'get': {'a': 'b'},
                    'put': {'a': 'b'}
                }
            },
            'tags': [],
            'servers': [{'url': 'https://fake.url/'}]
        }

        actual_spec = self._assert_default_spec(self._assert_info(app.spec(), title=self._expected_title))
        self.assertEqual(expected_spec, actual_spec)

    def _assert_default_spec(self, actual_spec: JSON) -> JSON:
        actual_spec = copy_json(actual_spec)
        for path_spec in actual_spec['paths'].values():
            for method, spec in path_spec.items():
                methods = {'get', 'put'}  # only what's used in these tests
                if method in methods:
                    responses = spec.pop('responses')
                    for code, message in [
                        ('400', 'Bad request'),
                        ('429', 'Too many requests'),
                        ('500', 'Internal application error'),
                        ('502', 'Bad gateway'),
                        ('503', 'Service unavailable'),
                        ('504', 'Gateway timeout'),
                    ]:
                        response = responses.pop(code)
                        description = response.pop('description')
                        self.assertIn(message, description)
                    self.assertEqual(({}, {}), (response, responses))
        return actual_spec

    @property
    def _expected_title(self) -> str:
        # The patched `base_url` isn't the canonical host name of the app, so
        # the title names the app of the alias, if there is one
        app_name = config.qualified_resource_name('testing', stage=config.effective_stage)
        return f'{self.title} ({app_name})'

    def _assert_info(self, actual_spec: JSON, **expected_info: str) -> JSON:
        actual_spec = copy_json(actual_spec)
        info = actual_spec.pop('info')
        self.assertIn('Contact us', info.pop('description'))
        self.assertEqual(expected_info, info)
        return actual_spec

    def test_fully_annotated_override(self):
        app = self.app({'foo': 'bar'})
        path_spec = {
            'a': 'b',
            'get': {'c': 'd'}
        }

        with self.assertRaises(AssertionError) as cm:
            @app.route('/foo',
                       methods=['GET'],
                       path_spec=path_spec,
                       spec={'e': 'f'})
            def route():
                pass  # no coverage
        self.assertEqual(cm.exception.args[0].args[0],
                         "Only specify 'spec' once per route path and method")

    def test_multiple_routes(self):
        app = self.app({'foo': 'bar'})

        @app.route('/foo',
                   methods=['GET', 'PUT'],
                   path_spec={'a': 'b'},
                   spec={'c': 'd'})
        @app.route('/foo/too',
                   methods=['GET'],
                   path_spec={'e': 'f'},
                   spec={'g': 'h'})
        def route():
            pass  # no coverage

        expected_specs = {
            'foo': 'bar',
            'paths': {
                '/foo': {
                    'a': 'b',
                    'get': {'c': 'd'},
                    'put': {'c': 'd'}
                },
                '/foo/too': {
                    'e': 'f',
                    'get': {'g': 'h'}
                }
            },
            'tags': [],
            'servers': [{'url': 'https://fake.url/'}]
        }
        actual_spec = self._assert_default_spec(self._assert_info(app.spec(), title=self._expected_title))
        self.assertEqual(expected_specs, actual_spec)

    def test_duplicate_specs(self):
        app = self.app({'foo': 'bar'})

        with self.assertRaises(AssertionError) as cm:
            @app.route('/foo', methods=['GET'], spec={'a': 'b'})
            @app.route('/foo', methods=['GET'], spec={'a': 'XXX'})
            def route():
                pass
        self.assertEqual("Only specify 'spec' once per route path and method",
                         cm.exception.args[0].args[0])

    def test_duplicate_path_specs(self):
        app = self.app({'foo': 'bar'})

        @app.route('/foo', methods=['PUT'], path_spec={'a': 'XXX'}, spec={})
        def route1():
            pass

        with self.assertRaises(AssertionError) as cm:
            @app.route('/foo', methods=['GET'], path_spec={'a': 'b'}, spec={})
            def route2():
                pass
        self.assertEqual('Only specify path_spec once per route path',
                         cm.exception.args[0].args[0])

    def test_shared_path_spec(self):
        """
        Assert that, when sharing the path_spec, routes don't overwrite each
        other's properties.
        """
        app = self.app({'foo': 'bar'})
        shared_path_spec = {
            'parameters': [
                params.query('foo', schema.optional({'type': 'string'})),
            ]
        }
        for i in range(2):
            @app.route(f'/swagger-test-{i}',
                       methods=['GET'],
                       cors=True,
                       path_spec=shared_path_spec,
                       spec={'summary': f'Swagger test {i}'})
            def swagger_test():
                pass

        specs = app.spec()['paths'].values()
        self.assertNotEqual(*specs)

    def test_unused_tags(self):
        app = self.app({
            'tags': [{'name': name} for name in ('foo', 'bar', 'baz', 'qux')]
        })

        @app.route('/foo', methods=['PUT'], spec={'tags': ['foo', 'qux']})
        def route1():
            pass

        self.assertEqual(app.spec()['tags'], [{'name': 'foo'}, {'name': 'qux'}])


class TestSchemaHelpers(AzulUnitTestCase):

    def test_complex_object(self):
        self.assertEqual(
            schema.object(
                git=schema.object(
                    commit=str,
                    dirty=bool
                ),
                changes=schema.array(
                    schema.object(
                        title='string',
                        issues=schema.array(str),
                        upgrade=schema.array(str),
                        notes=schema.optional(str)
                    )
                )
            ),
            {
                'type': 'object',
                'properties': {
                    'git': {
                        'type': 'object',
                        'properties': {
                            'commit': {
                                'type': 'string'
                            },
                            'dirty': {
                                'type': 'boolean'
                            }
                        },
                        'required': ['commit', 'dirty'],
                        'additionalProperties': False
                    },
                    'changes': {
                        'type': 'array',
                        'items': {
                            'type': 'object',
                            'properties': {
                                'title': {
                                    'type': 'string'
                                },
                                'issues': {
                                    'type': 'array',
                                    'items': {
                                        'type': 'string'
                                    }
                                },
                                'upgrade': {
                                    'type': 'array',
                                    'items': {
                                        'type': 'string'
                                    }
                                },
                                'notes': {
                                    'type': 'string'
                                }
                            },
                            'required': [
                                'title',
                                'issues',
                                'upgrade'
                            ],
                            'additionalProperties': False
                        }
                    }
                },
                'required': ['git', 'changes'],
                'additionalProperties': False
            }
        )

    def test_misuse(self):
        # Only `object_with` handles required fields via the optional()
        # wrapper.
        try:
            # noinspection PyTypeChecker
            schema.make(schema.optional(str))
        except AssertionError as e:
            self.assertIn(schema.optional, e.args)
        else:
            self.fail()
