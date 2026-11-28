.PHONY: all
all: stand-alone.yml blue-green.yml stub.yml

stand-alone.yml blue-green.yml: pipeline.yml.template.py FORCE
	python $< $@

stub.yml: stub.yml.template.py FORCE
	python $< $@

FORCE:
