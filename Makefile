.PHONY: install test demo serve

install:
	pip install -e ".[dev]"

test:
	pytest

demo:
	sap demo

serve:
	sap serve
