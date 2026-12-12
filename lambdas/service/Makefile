.PHONY: all
all: package

include ../lambdas.mk

.PHONY: apit_public_key
apit_public_key: check_aws vendor/resources/apit_public_key.json

package: apit_public_key

$(eval $(call docker_image_macro,service))
