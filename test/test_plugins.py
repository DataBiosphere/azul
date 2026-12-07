import json
import subprocess
import sys
from textwrap import (
    dedent,
)

from azul.logging import (
    configure_test_logging,
)
from azul_test_case import (
    AzulUnitTestCase,
)


# noinspection PyPep8Naming
def setUpModule():
    configure_test_logging()


class TestPluginImports(AzulUnitTestCase):

    def test_no_chalice(self):
        """
        Plugins must not depend on Chalice, not even transitively. The modules
        are imported in a fresh interpreter since this one has likely imported
        Chalice already.
        """
        script = '''
            import importlib, json, pkgutil, sys
            import azul.plugins
            modules = [
                info.name
                for info in pkgutil.walk_packages(azul.plugins.__path__,
                                                  'azul.plugins.')
            ]
            for module in modules:
                importlib.import_module(module)
            chalice = [
                module
                for module in sys.modules
                if module.split('.')[0] == 'chalice' or module == 'azul.chalice'
            ]
            print(json.dumps({'modules': modules, 'chalice': sorted(chalice)}))
        '''
        process = subprocess.run([sys.executable, '-c', dedent(script)],
                                 check=True,
                                 capture_output=True,
                                 text=True)
        result = json.loads(process.stdout)
        # Guard against the walk silently finding nothing
        self.assertIn('azul.plugins.repository.tdr_hca', result['modules'])
        self.assertEqual([], result['chalice'])
