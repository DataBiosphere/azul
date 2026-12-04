templates = \
	backport.md \
	upgrade.md \
	prod-hotfix.md \
	prod-promotion.md \
	anvilprod-hotfix.md \
	anvilprod-promotion.md \
	anvilprod1-hotfix.md \
	anvilprod1-promotion.md \
	anvilprod1-blue-green-hotfix.md \
	anvilprod1-blue-green-promotion.md \
	anvilprod2-hotfix.md \
	anvilprod2-promotion.md \
	anvilprod2-blue-green-hotfix.md \
	anvilprod2-blue-green-promotion.md

.PHONY: all
all: pull_request_template.md $(addprefix PULL_REQUEST_TEMPLATE/,$(templates))

%.md: pull_request_template.md.template.py FORCE
	python $< $@

FORCE:
