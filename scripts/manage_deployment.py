"""
Change the state of the currently selected instance of a deployment in
blue-green mode. See docs/blue-green-mode.md.

The `go_live` subcommand makes the instance live, by recording it as live and
pointing the floating custom domain names of the deployment at the instance's
API. The `rest` subcommand destroys the instance's OpenSearch domain. Each of
these subcommands checks its precondition before making any change.

The `detach` and `attach` subcommands are run by Terraform, before and after it
replaces a stage of the instance's API. If the instance is live, they remove
the floating base path mappings that point at the stage, and recreate them.

The `wait_ready` subcommand works for any deployment, in either mode. It
waits until the deployment answers requests at its own custom domain names.
Right after a base path mapping is created, or its stage replaced, such
requests fail for a while.
"""
import argparse
import logging
import sys

from azul import (
    config,
)
from azul.args import (
    AzulArgumentHelpFormatter,
)
from azul.deployment import (
    BlueGreenDeploymentService,
    DeploymentService,
)
from azul.logging import (
    configure_script_logging,
)

log = logging.getLogger(__name__)


def main(argv: list[str]):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=AzulArgumentHelpFormatter)
    subparsers = parser.add_subparsers(dest='command', required=True)
    go_live = subparsers.add_parser('go_live',
                                    help='Make the selected instance live')

    # When the switch was tested, it took up to about 80 seconds to propagate
    # (see docs/blue-green-mode.md). The default leaves ample margin for that.
    #
    go_live.add_argument('--timeout',
                         type=float,
                         default=5 * 60,
                         help='The number of seconds to wait for the floating '
                              'names to lead to the instance')
    subparsers.add_parser('rest',
                          help="Destroy the selected instance's OpenSearch domain")
    for command, description in [
        ('detach', 'Remove the floating mappings to a stage of the live instance'),
        ('attach', 'Create the missing floating mappings to a stage of the live instance')
    ]:
        subparser = subparsers.add_parser(command, help=description)
        subparser.add_argument('--app', required=True, choices=config.app_names())
        subparser.add_argument('--rest-api-id', required=True)
        subparser.add_argument('--stage', required=True)
    wait_ready = subparsers.add_parser('wait_ready',
                                       help='Wait until the selected '
                                            'deployment answers at its '
                                            'own custom domain names')
    wait_ready.add_argument('--timeout',
                            type=float,
                            default=5 * 60,
                            help='The number of seconds to wait for '
                                 'the deployment to answer')
    args = parser.parse_args(argv)
    if args.command == 'wait_ready':
        DeploymentService().wait_ready(args.timeout)
    else:
        blue_green = BlueGreenDeploymentService()
        if args.command == 'go_live':
            blue_green.go_live(args.timeout)
        elif args.command == 'rest':
            blue_green.rest()
        elif args.command == 'detach':
            blue_green.detach(args.app, args.rest_api_id, args.stage)
        elif args.command == 'attach':
            blue_green.attach(args.app, args.rest_api_id, args.stage)
        else:
            assert False, args.command


if __name__ == '__main__':
    configure_script_logging(log)
    main(sys.argv[1:])
