"""
Pause the automated snapshots of the current deployment's OpenSearch domain, or
resume them, and print the resulting snapshot options of the domain. AWS
documents a maximum pause of three days. Omit --end to find out whether a pause
without an end time is accepted, and if so, for how long it lasts.
"""
import argparse
from datetime import (
    datetime,
)
import json
import logging
import sys
from typing import (
    TYPE_CHECKING,
)

from azul import (
    config,
)
from azul.args import (
    AzulArgumentHelpFormatter,
)
from azul.deployment import (
    aws,
)
from azul.logging import (
    configure_script_logging,
)

if TYPE_CHECKING:
    from mypy_boto3_opensearch.type_defs import (
        AutomatedSnapshotPauseRequestOptionsTypeDef,
    )

log = logging.getLogger(__name__)


def main(argv: list[str]):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=AzulArgumentHelpFormatter)
    parser.add_argument('--end',
                        type=datetime.fromisoformat,
                        help='The time at which the pause should end, in ISO '
                             '8601 format, including the time zone. If '
                             'omitted, no end time is requested.')
    parser.add_argument('--resume',
                        action='store_true',
                        help='Resume the automated snapshots instead of '
                             'pausing them.')
    parser.add_argument('--dry-run',
                        action='store_true',
                        help='Only validate the request, without applying it.')
    args = parser.parse_args(argv)
    domain = config.opensearch_domain
    options: AutomatedSnapshotPauseRequestOptionsTypeDef
    options = {'Enabled': not args.resume}
    if args.end is not None:
        options['EndTime'] = args.end
    log.info('Updating the automated snapshot pause options of %r to %r',
             domain, options)
    response = aws.opensearch.update_domain_config(DomainName=domain,
                                                   AutomatedSnapshotPauseOptions=options,
                                                   DryRun=args.dry_run)
    if args.dry_run:
        log.info('Dry run results: %r', response.get('DryRunResults'))
    response = aws.opensearch.describe_domain_config(DomainName=domain)
    domain_config = response['DomainConfig']
    print(json.dumps({
        k: domain_config.get(k)
        for k in ['SnapshotOptions', 'AutomatedSnapshotPauseOptions']
    }, indent=4, default=str))


if __name__ == '__main__':
    configure_script_logging(log)
    main(sys.argv[1:])
