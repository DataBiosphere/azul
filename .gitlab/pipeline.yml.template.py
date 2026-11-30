"""
Render the GitLab CI/CD pipeline of deployments in stand-alone mode or that of
the instances of deployments in blue-green mode, depending on the name of the
output file. The output is JSON, which GitLab accepts as YAML. GitLab requires
the files it includes to have a `.yml` extension.
"""
from pathlib import (
    Path,
)
import sys

from azul.lib.functions import (
    iif,
)
from azul.lib.types import (
    JSON,
)
from azul.template import (
    emit,
)


def main():
    path = Path(sys.argv[1])
    blue_green = {'stand-alone.yml': False, 'blue-green.yml': True}[path.name]
    emit(pipeline(blue_green))


def schedule_rule(schedule: str) -> str:
    return (
        "$CI_PIPELINE_SOURCE == 'schedule'"
        f" && $azul_gitlab_schedule == '{schedule}'"
    )


def pipeline(blue_green: bool) -> JSON:
    # In blue-green mode, the deployment being built is an instance, such as
    # `anvilprod1`. Removing the numeric suffix yields the name of the alias,
    # `anvilprod`.
    #
    alias = '${deployment%[12]}'

    # In blue-green mode, the `browser` component belongs to the alias
    #
    browser = iif(blue_green, alias, '$deployment') + '.browser'

    # The jobs that change which instance is live, or what the users of the
    # Data Browser get, run one at a time, across the pipelines of both
    # instances. A GitLab instance builds the instances of at most one alias,
    # so the name of the resource group needn't contain that of the alias.
    #
    resource_group = 'blue_green'

    # While the alias isn't in blue-green mode, which is the case only during
    # the migration of a deployment into that mode, the jobs that deploy the
    # alias's `base` and main components exit early. Otherwise, the first
    # pipeline of an instance would apply alias mode to the legacy instance,
    # which still serves users.
    #
    short_circuit = 'if ! python -m azul -t config.blue_green_mode ; then exit 0 ; fi'

    return {
        'workflow': {
            'name': '$azul_gitlab_pipeline_name',
            'rules': [
                {
                    'if': "$CI_PIPELINE_SOURCE == 'push' && $CI_COMMIT_BRANCH",
                    'variables': {
                        'azul_gitlab_pipeline_name': '$CI_COMMIT_TITLE'
                    }
                },
                {
                    'if': "$CI_PIPELINE_SOURCE == 'schedule'",
                    'variables': {
                        'azul_gitlab_pipeline_name': 'Scheduled $azul_gitlab_schedule'
                    }
                }
            ]
        },
        'variables': {
            'azul_image': '$CI_REGISTRY_IMAGE',
            'azul_image_tag': '$CI_PIPELINE_ID'
        },
        'stages': [
            'build_image',
            'setup',
            'test',
            'deploy',
            'early_reindex',
            'integration_test',
            'teardown',
            'reindex',
            *iif(blue_green, [
                'state',
                'deploy_browser'
            ]),
            'schedule'
        ],
        '.on_push': {
            'rules': [
                {
                    'if': "$CI_PIPELINE_SOURCE == 'push' && $CI_COMMIT_BRANCH"
                }
            ]
        },
        # Build an image containing the build prerequisites (python, terraform,
        # etc). This lets us exploit Docker's layer caching to speed up the
        # build. The image will only be rebuilt after changes to the
        # Dockerfile, pyproject.toml, uv.lock, common.mk and the Makefile.
        #
        'build_image': {
            'extends': '.on_push',
            'stage': 'build_image',
            'timeout': '6m',
            'rules': [
                {
                    'if': '$CI_COMMIT_BRANCH'
                }
            ],
            'script': [
                'printenv CI_REGISTRY_PASSWORD'
                + ' | docker login --username $CI_REGISTRY_USER'
                + ' --password-stdin $CI_REGISTRY_IMAGE',
                'set -o allexport ; source environment.boot ; set +o allexport',
                'make docker_push'
            ]
        },
        '.base': {
            'dependencies': [
                'build_image'
            ],
            'image': '${azul_image}:${azul_image_tag}',
            'before_script': [
                # Copy files like environment.local into the build directory
                'cp -vR /etc/gitlab/azul/* .',
                # Load global defaults
                'source environment',
                'deployment=$(PYTHONPATH=src python scripts/check_branch.py --print)',
                '_set_deployment $deployment',
                '_refresh',
                'status_context="gitlab/${azul_gitlab_instance_name}/${AZUL_DEPLOYMENT_STAGE}"',
                'make clean'
            ]
        },
        '.base_on_push': {
            'extends': [
                '.on_push',
                '.base'
            ]
        },
        'setup': {
            'extends': '.base_on_push',
            'stage': 'setup',
            'timeout': '45s',
            'script': [
                'python scripts/github_status_check.py "${status_context}" pending'
            ]
        },
        'test': {
            'extends': '.base_on_push',
            'stage': 'test',
            'timeout': '1h 30m',
            'variables': {
                # Enough history for `scripts/check_transitive_requirements.py`
                # to find where this branch diverged from `develop`. Set here,
                # rather than per instance, so that the check behaves the same
                # everywhere.
                'GIT_DEPTH': '100'
            },
            'script': [
                'make check_requirements',
                'if python -m azul -t config.deployment.is_lower_sandbox ;'
                + ' then make check_transitive_requirements ; fi',
                'make format',
                'make isort',
                'make -C lambdas openapi',
                'make environment.boot',
                'make -C .github',
                'make -C .gitlab',
                'make anvil_schema',
                'make check_clean',
                'make pep8',
                'mypy',
                'AZUL_DEBUG=0 make test'
            ]
        },
        **iif(blue_green, {
            # The instance uses the user state that the alias's `base`
            # component owns, so the alias's components are deployed first.
            #
            'deploy_alias_base': {
                'extends': '.base_on_push',
                'stage': 'deploy',
                'timeout': '20m',
                'script': [
                    f'_set_deployment {alias}.base',
                    '_refresh',
                    short_circuit,
                    'cd terraform/base',
                    'make auto_apply'
                ],
                'artifacts': {
                    'paths': [
                        'terraform/base/plan.json'
                    ]
                }
            },
            'deploy_alias': {
                'extends': '.base_on_push',
                'stage': 'deploy',
                'timeout': '45m',
                'needs': [
                    'build_image',
                    'deploy_alias_base'
                ],
                'script': [
                    f'_set_deployment {alias}',
                    '_refresh',
                    short_circuit,
                    'cd terraform',
                    'make auto_apply'
                ],
                'artifacts': {
                    'paths': [
                        'terraform/plan.json'
                    ]
                }
            }
        }),
        'deploy_base': {
            'extends': '.base_on_push',
            'stage': 'deploy',
            'timeout': '20m',
            **iif(blue_green, {
                'needs': [
                    'build_image',
                    'deploy_alias'
                ]
            }),
            'script': [
                '_set_deployment $deployment.base',
                '_refresh',
                'cd terraform/base',
                'make auto_apply'
            ],
            'artifacts': {
                'paths': [
                    'terraform/base/plan.json'
                ]
            }
        },
        'deploy': {
            'extends': '.base_on_push',
            'stage': 'deploy',
            'timeout': '45m',
            'needs': [
                'build_image',
                'deploy_base'
            ],
            'script': [
                'make auto_deploy',
                'make create',
                'make wait_ready'
            ],
            'artifacts': {
                'paths': [
                    'terraform/plan.json'
                ]
            }
        },
        # In blue-green mode, the `browser` component determines what the users
        # of the Data Browser get, so it should only change along with the
        # instance serving them. The operator therefore runs this job manually,
        # in the pipeline of the live instance, or in that of the instance
        # about to become live, after the `go_live` job.
        #
        'deploy_browser': {
            'extends': '.base_on_push',
            'stage': iif(blue_green, 'deploy_browser', 'deploy'),
            **iif(blue_green, {
                'when': 'manual',
                'resource_group': resource_group
            }),
            # Initial deploys can take a while
            'timeout': '20m',
            **iif(not blue_green, {
                'needs': [
                    'build_image',
                    'deploy_base',
                    'deploy'
                ]
            }),
            'script': [
                f'if [[ ! -e deployments/{browser} ]] ; then exit 0 ; fi',
                f'_set_deployment {browser}',
                '_refresh',
                'cd terraform/browser',
                'make auto_apply'
            ],
            'artifacts': {
                'paths': [
                    'terraform/browser/plan.json'
                ]
            }
        },
        # FIXME: Use a dynamic GitLab job timeout based on deployment
        #        https://github.com/DataBiosphere/azul/issues/5404
        #
        'integration_test': {
            'extends': '.base_on_push',
            'stage': 'integration_test',
            'timeout': '2h',
            'script': [
                'export azul_it_flags="${azul_it_flags:+$azul_it_flags }unattended"',
                'make integration_test'
            ]
        },
        'on_success': {
            'extends': '.base_on_push',
            'stage': 'teardown',
            'when': 'on_success',
            'timeout': '30s',
            'script': [
                'python scripts/github_status_check.py "${status_context}" success'
            ]
        },
        'on_failure': {
            'extends': '.base_on_push',
            'stage': 'teardown',
            'when': 'on_failure',
            'timeout': '30s',
            'script': [
                'python scripts/github_status_check.py "${status_context}" failure'
            ]
        },
        # FIXME: Use a dynamic GitLab job timeout based on deployment
        #        https://github.com/DataBiosphere/azul/issues/5404
        #
        'early_reindex': {
            'extends': '.base_on_push',
            'stage': 'early_reindex',
            'when': 'manual',
            'timeout': '4d',
            'script': [
                'make reindex'
            ]
        },
        # FIXME: Use a dynamic GitLab job timeout based on deployment
        #        https://github.com/DataBiosphere/azul/issues/5404
        #
        'reindex': {
            'extends': '.base_on_push',
            'stage': 'reindex',
            'when': 'manual',
            'timeout': '4d',
            'script': [
                'make reindex'
            ]
        },
        **iif(blue_green, {
            # Make the instance live. The job becomes available as soon as the
            # integration test passed, without waiting for the manual jobs in
            # the stages in between. The script refuses unless the instance's
            # index is complete.
            #
            'go_live': {
                'extends': '.base_on_push',
                'stage': 'state',
                'when': 'manual',
                'resource_group': resource_group,
                'timeout': '10m',
                'needs': [
                    'build_image',
                    'integration_test'
                ],
                'script': [
                    'make go_live'
                ]
            },
            # Destroy the instance's OpenSearch domain. The script refuses if
            # the instance is live.
            #
            'rest': {
                'extends': '.base_on_push',
                'stage': 'state',
                'when': 'manual',
                'resource_group': resource_group,
                'timeout': '30m',
                'script': [
                    'make rest'
                ]
            }
        }),
        'sell_unused_slots': {
            'extends': '.base',
            'stage': 'schedule',
            'timeout': '1m',
            'rules': [
                {
                    'if': schedule_rule('sell_unused_slots')
                }
            ],
            'script': [
                'python scripts/sell_slots.py'
            ]
        },
        'fedramp_inventory': {
            'extends': '.base',
            'stage': 'schedule',
            'timeout': '5m',
            'rules': [
                {
                    'if': schedule_rule('fedramp_inventory')
                }
            ],
            'script': [
                'python scripts/compliance/fedramp_inventory.py fedramp_inventory.xlsx'
            ],
            'artifacts': {
                'paths': [
                    'fedramp_inventory.xlsx'
                ],
                'expire_in': '1 year'
            }
        },
        'github_schedule': {
            'extends': '.base',
            'stage': 'schedule',
            'timeout': '5m',
            'rules': [
                {
                    'if': schedule_rule('github_schedule')
                }
            ],
            'script': [
                'export GITHUB_TOKEN=$azul_github_access_token GITHUB_REPO=$azul_github_project',
                'python .github/workflows/schedule.py'
            ]
        }
    }


if __name__ == '__main__':
    main()
