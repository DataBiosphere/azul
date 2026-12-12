from azul import (
    config,
)
from azul.infra.terraform import (
    emit_tf,
)

emit_tf(tag_resources=False, config={
    'terraform': {
        'required_version': config.terraform_version,
        # Note that a change to any of the providers below requires running
        # `make provider_update` and `make update_schema`.
        'required_providers': {
            'external': {
                'source': 'hashicorp/external',
                'version': '2.4.2'
            },
            'null': {
                'source': 'hashicorp/null',
                'version': '3.3.2'
            },
            'google': {
                'source': 'hashicorp/google',
                'version': '8.12.0'
            },
            'aws': {
                'source': 'hashicorp/aws',
                'version': '6.74.0'
            },
            'time': {
                'source': 'hashicorp/time',
                'version': '0.14.2'
            },
        },
    },
    'provider': [
        *(
            # Generate a default `aws` provider and one that pins the region for the certificates of the API Gateway
            # custom domain names. Certificates of edge-optimized custom domain names have to reside in us-east-1.
            {
                'aws': {
                    'region': region,
                    'alias': region
                } if region else {
                }
            }
            for region in (None, 'us-east-1', 'us-west-2')
        ),
        {
            'google': {
                'billing_project': config.google_project(),
                'user_project_override': True,
            }
        }
    ]
})
