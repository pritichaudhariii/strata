.PHONY: test package check minio e1 e2 e3 results clean

test:
	mvn -B test

package:
	mvn -B -DskipTests package

# every format against the reference table, from the command line (needs `make package`)
check: package
	scripts/check.sh

minio:
	scripts/minio.sh start

e1 e2 e3: package minio
	scripts/experiments.sh $@

results:
	python3 scripts/report.py results/*.jsonl --out docs

clean:
	mvn -B clean
