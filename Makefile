ACCOUNT     ?= c-loftus
PRODUCT     ?= iceberg-geo-test-fixtures
S3_URI      ?= s3://$(ACCOUNT)/$(PRODUCT)/
PUBLIC_URI  ?= https://data.source.coop/$(ACCOUNT)/$(PRODUCT)
AWS_PROFILE ?= source-coop
# Input GeoParquet, downloaded once into SRC by `make sources`.
SRC         ?= .cache/src
SRC_URL     ?= https://storage.googleapis.com/harvest-geoconnex-us/summoned/structured
SOURCES     := dams hu08 counties

.PHONY: help generate sources tables catalog thumbnails upload upload-dry-run login setup-profile check-profile check-data

# Rebuild everything from scratch: data/ is deleted and written again.
generate: sources
	rm -rf data
	$(MAKE) tables thumbnails catalog

# File names contain ':', which make cannot use as targets, hence the loop.
sources:
	@mkdir -p "$(SRC)"
	@for n in $(SOURCES); do \
	  f="$(SRC)/ref:$$n.parquet"; \
	  [ -s "$$f" ] || { echo "downloading $$f"; curl -fsSL -o "$$f.part" "$(SRC_URL)/ref:$$n.parquet" && mv "$$f.part" "$$f"; } || exit 1; \
	done

tables:
	cd src && go run . -src "$(abspath $(SRC))" -base-uri "$(PUBLIC_URI)"

catalog:
	BASE_URI="$(PUBLIC_URI)" uv run --with pyarrow --with fastavro python -I src/build_catalog.py

# Starts chiitiler for the run if none is listening (needs Node.js 24.12+).
thumbnails:
	bash src/thumbnails.sh

login:
	source-coop auth login

# One-time: append the AWS profile to ~/.aws/config. Safe to re-run; it never
# edits or duplicates an existing profile.
setup-profile:
	@if grep -qF '[profile $(AWS_PROFILE)]' "$$HOME/.aws/config" 2>/dev/null; then \
	  echo "Profile '$(AWS_PROFILE)' already in ~/.aws/config; left unchanged."; \
	else \
	  mkdir -p "$$HOME/.aws" && printf '\n[profile $(AWS_PROFILE)]\ncredential_process = source-coop creds\nendpoint_url = https://data.source.coop\n' >> "$$HOME/.aws/config" \
	  && echo "Added profile '$(AWS_PROFILE)' to ~/.aws/config"; \
	fi

# The AWS profile gets its credentials from the source-coop CLI. See
# https://github.com/source-cooperative/source-coop-cli#aws-credential_process
check-profile:
	@command -v source-coop >/dev/null || { echo "source-coop CLI not found: brew install source-cooperative/tap/source-coop"; exit 1; }
	@command -v aws >/dev/null || { echo "aws CLI not found"; exit 1; }
	@aws configure get credential_process --profile $(AWS_PROFILE) >/dev/null 2>&1 || { \
	  echo "AWS profile '$(AWS_PROFILE)' is missing. Run 'make setup-profile', or add this to ~/.aws/config:"; \
	  echo; echo "[profile $(AWS_PROFILE)]"; echo "credential_process = source-coop creds"; \
	  echo "endpoint_url = https://data.source.coop"; exit 1; }

upload-dry-run: check-profile check-data
	aws s3 sync data/ $(S3_URI) --profile $(AWS_PROFILE) --delete --exclude README.md --dryrun
	aws s3 cp README.md $(S3_URI)README.md --profile $(AWS_PROFILE) --dryrun

# Refuses to run unless data/ looks like a complete build, because the sync
# below deletes everything in the bucket that is not in data/.
check-data:
	@test -f data/catalog.json || { echo "data/catalog.json missing: run 'make generate' first"; exit 1; }
	@test -d data/warehouse/fixtures || { echo "data/warehouse/fixtures missing: run 'make generate' first"; exit 1; }

# Mirrors data/ to the bucket: new and changed files are copied and anything in
# the bucket that is not in data/ (old metadata versions, replaced data files)
# is deleted, so the latest build is the only thing published. README.md is
# excluded from the sync so it is not deleted, then copied separately.
upload: check-profile check-data
	aws s3 sync data/ $(S3_URI) --profile $(AWS_PROFILE) --delete --exclude README.md
	aws s3 cp README.md $(S3_URI)README.md --profile $(AWS_PROFILE) --content-type text/markdown
	@echo "Uploaded. Catalog: $(PUBLIC_URI)/catalog.json"
