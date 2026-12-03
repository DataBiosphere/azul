"""
Render the stub that the GitLab project setting *CI/CD configuration file*
refers to. The stub includes the pipeline for the branch being built: that of
the instances of deployments in blue-green mode for the branch of every such
instance, and that of deployments in stand-alone mode for all other branches.
"""
from azul import (
    Deployment,
)
from azul.lib.types import (
    JSON,
)
from azul.template import (
    emit,
)


def main():
    # During the migration of a deployment into blue-green mode, its instances
    # are in that mode before its alias is, so we look at the instances.
    #
    aliases = {
        alias.name
        for deployment in Deployment.all()
        if (alias := deployment.alias) is not None
    }
    emit(stub(sorted(aliases)))


def stub(aliases: list[str]) -> JSON:
    stand_alone = '.gitlab/stand-alone.yml'
    if aliases:
        # A generic pattern like `[12]$` would also match feature branches
        # that happen to end in a digit
        #
        pattern = '/^(' + '|'.join(aliases) + ')[12]$/'
        return {
            'include': [
                {
                    'local': '.gitlab/blue-green.yml',
                    'rules': [
                        {
                            'if': f'$CI_COMMIT_BRANCH =~ {pattern}'
                        }
                    ]
                },
                {
                    'local': stand_alone,
                    'rules': [
                        {
                            'if': f'$CI_COMMIT_BRANCH !~ {pattern}'
                        }
                    ]
                }
            ]
        }
    else:
        return {
            'include': [
                {
                    'local': stand_alone
                }
            ]
        }


if __name__ == '__main__':
    main()
