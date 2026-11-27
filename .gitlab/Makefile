.PHONY: all
all: stand-alone.yml stub.yml

stand-alone.yml: pipeline.yml.template.py FORCE
	python $< $@

stub.yml: stub.yml.template.py FORCE
	python $< $@

FORCE:
