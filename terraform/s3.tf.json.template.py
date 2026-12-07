from azul import (
    config,
)
from azul.deployment import (
    aws,
)
from azul.infra.terraform import (
    block_public_s3_bucket_access,
    emit_tf,
    enable_s3_bucket_inventory,
    set_empty_s3_bucket_lifecycle_config,
)
from azul.lib.functions import (
    iif,
)

mirror_terms = [config.mirror_term, config.ma_mirror_term]

tf_config = {
    'data': {
        'aws_s3_bucket': {
            config.logs_term: {
                'bucket': aws.logs_bucket,
            }
        },
    },
    'resource': {
        'aws_s3_bucket': {
            config.mirror_term: {
                'bucket': aws.mirror_bucket,
            },
            config.ma_mirror_term: {
                'bucket': aws.ma_mirror_bucket,
            }
        },
        'aws_s3_bucket_lifecycle_configuration': {
            term: {
                'bucket': '${aws_s3_bucket.%s.id}' % term,
                'rule': {
                    'id': 'mirror_cleanup',
                    'status': 'Enabled',
                    'abort_incomplete_multipart_upload': {
                        'days_after_initiation': 7
                    }
                }
            } for term in mirror_terms
        },
        'aws_s3_bucket_logging': {
            term: {
                'bucket': '${aws_s3_bucket.%s.id}' % term,
                'target_bucket': '${data.aws_s3_bucket.%s.id}' % config.logs_term,
                # Other S3 log deliveries, like ELB, implicitly put a slash
                # after the prefix. S3 doesn't, so we add one explicitly.
                'target_prefix': config.s3_access_log_path_prefix(term) + '/'
            }
            for term in mirror_terms
        }
    }
}
tf_config = enable_s3_bucket_inventory(tf_config)
tf_config = block_public_s3_bucket_access(tf_config)
tf_config = set_empty_s3_bucket_lifecycle_config(tf_config)

# The storage bucket moved to the `base` component, which imports it in a
# stand-alone deployment, and in the alias of a deployment in blue-green mode,
# which inherits it from its legacy instance. Forget it without destroying it.
# An instance in blue-green mode uses the storage bucket of its alias, and
# destroys the one it used to have.
#
# FIXME: Remove this section once every deployment has been upgraded
#        https://github.com/DataBiosphere/azul/issues/8518
#
removed_tf_config = {
    'removed': [
        {
            'from': f'{resource_type}.{config.storage_term}',
            'lifecycle': {
                'destroy': False
            }
        }
        for resource_type in [
            'aws_s3_bucket',
            'aws_s3_bucket_lifecycle_configuration',
            'aws_s3_bucket_logging',
            'aws_s3_bucket_inventory',
            'aws_s3_bucket_public_access_block'
        ]
    ]
}

# In blue-green mode, the alias has no buckets of its own in this component
#
tf_config = {
    **iif(config.enable_mirroring and not config.deployment.is_alias, tf_config),
    **iif(not config.deployment.is_instance, removed_tf_config)
}
emit_tf(tf_config or None)
