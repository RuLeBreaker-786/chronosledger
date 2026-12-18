# ---- local (no AWS needed) ----
PY ?= python3
RAW ?= data/raw

setup:            ## install python deps
	$(PY) -m pip install -r requirements.txt

batches:          ## split the 4 Kaggle CSVs into batch_001 / batch_002 (+ poison files)
	$(PY) scripts/make_batches.py --raw $(RAW) --out data/batches

test:
	$(PY) -m pytest -q tests

local-demo: batches   ## full demo checklist on your laptop
	$(PY) scripts/local_lake.py reset
	$(PY) scripts/local_lake.py ingest --batch batch_001
	$(PY) scripts/local_lake.py ingest --batch batch_002
	$(PY) scripts/local_lake.py ingest --batch batch_002   # replay -> totals unchanged
	$(PY) scripts/local_lake.py poison
	$(PY) scripts/local_lake.py pruning

# ---- AWS ----
deploy:
	terraform -chdir=infra/terraform init
	terraform -chdir=infra/terraform apply

destroy:
	terraform -chdir=infra/terraform destroy
